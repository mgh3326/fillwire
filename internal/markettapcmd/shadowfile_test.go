package markettapcmd

import (
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

type partialShadowFile struct {
	*os.File
	writes int
}

func (f *partialShadowFile) Write(data []byte) (int, error) {
	f.writes++
	if f.writes == 1 {
		n, err := f.File.Write(data[:3])
		return n, errors.Join(err, io.ErrShortWrite)
	}
	return f.File.Write(data)
}

func TestRotatingShadowRollsBackAPartialWrite(t *testing.T) {
	path := filepath.Join(t.TempDir(), "shadow.jsonl")
	file, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	const complete = "{\"x\":0}\n"
	if _, err := file.WriteString(complete); err != nil {
		file.Close()
		t.Fatal(err)
	}
	mtime := time.Date(2026, 12, 15, 23, 59, 0, 0, time.UTC)
	if err := os.Chtimes(path, mtime, mtime); err != nil {
		file.Close()
		t.Fatal(err)
	}
	raw := &partialShadowFile{File: file}
	writer := &rotatingShadowWriter{file: raw, path: path, now: time.Now, size: int64(len(complete))}
	t.Cleanup(func() { writer.Close() })
	if _, err := writer.Write([]byte("{\"x\":1}\n")); !errors.Is(err, io.ErrShortWrite) {
		t.Fatalf("write = %v, want short write", err)
	}
	if data, err := os.ReadFile(path); err != nil || string(data) != complete {
		t.Errorf("before close: data=%q, err=%v, want only the complete line", data, err)
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if !info.ModTime().Equal(mtime) {
		t.Errorf("mtime after rollback = %v, want %v", info.ModTime(), mtime)
	}
	if err := writer.Close(); !errors.Is(err, io.ErrShortWrite) {
		t.Errorf("close = %v, want the original write failure", err)
	}
	data, err := os.ReadFile(path)
	if err != nil || string(data) != complete || raw.writes != 1 {
		t.Fatalf("after close: writes=%d, data=%q, err=%v", raw.writes, data, err)
	}
}

func TestRotatingShadowArchivesPartialFileBeforeOpening(t *testing.T) {
	const complete = "{\"x\":0}\n"
	const fragment = "{\"x"
	const next = "{\"x\":2}\n"
	at := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	for _, test := range []struct {
		name string
		now  time.Time
	}{
		{name: "same day", now: at},
		{name: "next day", now: at.Add(24 * time.Hour)},
	} {
		t.Run(test.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "shadow.jsonl")
			archiveBase := path + ".20261215.partial"
			if err := os.WriteFile(archiveBase, []byte("earlier archive"), 0o644); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(path, []byte(complete+fragment), 0o644); err != nil {
				t.Fatal(err)
			}
			if err := os.Chtimes(path, at, at); err != nil {
				t.Fatal(err)
			}
			writer, err := openRotatingShadow(path, 128<<20, func() time.Time { return test.now })
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { writer.Close() })
			if err := writer.Close(); err != nil {
				t.Fatal(err)
			}
			if got, err := os.ReadFile(path); err != nil || len(got) != 0 {
				t.Errorf("new active after open and close = %q (%v), want empty", got, err)
			}
			archive := archiveBase + ".1"
			if got, err := os.ReadFile(archive); err != nil || string(got) != complete+fragment {
				t.Fatalf("archive = %q (%v), want original bytes", got, err)
			}
			info, err := os.Stat(archive)
			if err != nil {
				t.Fatal(err)
			}
			if !info.ModTime().Equal(at) {
				t.Errorf("archive mtime = %v, want %v", info.ModTime(), at)
			}
			if got, err := os.ReadFile(archiveBase); err != nil || string(got) != "earlier archive" {
				t.Errorf("previous archive = %q (%v), want unchanged archive", got, err)
			}
			reopened, err := openRotatingShadow(path, 128<<20, func() time.Time { return test.now })
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { reopened.Close() })
			if _, err := reopened.Write([]byte(next)); err != nil {
				t.Fatal(err)
			}
			if err := reopened.Close(); err != nil {
				t.Fatal(err)
			}
			if got, err := os.ReadFile(path); err != nil || string(got) != next {
				t.Errorf("active after reopening = %q (%v), want %q", got, err, next)
			}
		})
	}
}

func TestRotatingShadowDoesNotPersistAnUnterminatedBuffer(t *testing.T) {
	path := filepath.Join(t.TempDir(), "shadow.jsonl")
	writer, err := openRotatingShadow(path, 128<<20, time.Now)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { writer.Close() })
	const complete = "{\"x\":0}\n"
	if _, err := writer.Write([]byte(complete + "{\"x")); err != nil {
		t.Fatal(err)
	}
	if err := writer.Close(); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Errorf("close = %v, want incomplete line error", err)
	}
	if got, err := os.ReadFile(path); err != nil || string(got) != complete {
		t.Fatalf("file = %q (%v), want %q", got, err, complete)
	}
}

func TestRotatingShadowCapsTheActiveFileSize(t *testing.T) {
	path := filepath.Join(t.TempDir(), "shadow.jsonl")
	now := time.Date(2026, 12, 15, 1, 0, 0, 0, time.UTC)
	writer, err := openRotatingShadow(path, 25, func() time.Time { return now })
	if err != nil {
		t.Fatal(err)
	}
	for range 4 {
		if _, err := writer.Write([]byte("123456789\n")); err != nil {
			t.Fatal(err)
		}
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	rotated, err := filepath.Glob(path + ".*")
	if err != nil || len(rotated) == 0 {
		t.Fatalf("no rotated file: %v %v", rotated, err)
	}
	for _, name := range append(rotated, path) {
		info, err := os.Stat(name)
		if err != nil {
			t.Fatal(err)
		}
		if info.Size() > 25 {
			t.Fatalf("%s is %d bytes, above the 25 byte cap", name, info.Size())
		}
	}
	active, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if len(active) != 20 {
		t.Fatalf("active size %d, want the last two lines", len(active))
	}
}

func TestRotatingShadowRotatesAtTheUTCDayBoundary(t *testing.T) {
	path := filepath.Join(t.TempDir(), "shadow.jsonl")
	now := time.Date(2026, 12, 15, 23, 59, 59, 0, time.UTC)
	writer, err := openRotatingShadow(path, 1024, func() time.Time { return now })
	if err != nil {
		t.Fatal(err)
	}
	if _, err := writer.Write([]byte("first\n")); err != nil {
		t.Fatal(err)
	}
	now = now.Add(2 * time.Second)
	if _, err := writer.Write([]byte("second\n")); err != nil {
		t.Fatal(err)
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	old, err := os.ReadFile(path + ".20261215")
	if err != nil || string(old) != "first\n" {
		t.Fatalf("rotated content %q err %v", old, err)
	}
	active, err := os.ReadFile(path)
	if err != nil || string(active) != "second\n" || strings.Contains(string(active), "first") {
		t.Fatalf("active content %q err %v", active, err)
	}
}

func TestRotatingShadowReturnsAStatErrorInsteadOfLooping(t *testing.T) {
	component := strings.Repeat("a", 248) + ".jsonl" // valid itself; adding the date suffix exceeds the Linux filename limit
	path := filepath.Join(t.TempDir(), component)
	now := time.Date(2026, 12, 15, 1, 0, 0, 0, time.UTC)
	writer, err := openRotatingShadow(path, 1, func() time.Time { return now })
	if err != nil {
		t.Fatal(err)
	}
	if _, err := writer.Write([]byte("x\n")); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() {
		_, err := writer.Write([]byte("y\n"))
		done <- err
	}()
	select {
	case err := <-done:
		if err == nil || !strings.Contains(err.Error(), "archive lookup failed") {
			t.Fatalf("rotation error = %v, want the archive lookup failure", err)
		}
	case <-time.After(300 * time.Millisecond):
		t.Fatal("rotation did not return after the archive lookup failed; it is still scanning suffixes")
	}
}
