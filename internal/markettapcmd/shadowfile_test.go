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

func TestRotatingShadowDoesNotReplayAPartialWriteOnClose(t *testing.T) {
	path := filepath.Join(t.TempDir(), "shadow.jsonl")
	file, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	raw := &partialShadowFile{File: file}
	writer := &rotatingShadowWriter{file: raw, now: time.Now}
	t.Cleanup(func() { writer.Close() })
	if _, err := writer.Write([]byte("{\"x\":1}\n")); !errors.Is(err, io.ErrShortWrite) {
		t.Fatalf("write = %v, want short write", err)
	}
	if err := writer.Close(); !errors.Is(err, io.ErrShortWrite) {
		t.Errorf("close = %v, want the original write failure", err)
	}
	data, err := os.ReadFile(path)
	if err != nil || string(data) != "{\"x" || raw.writes != 1 {
		t.Fatalf("after close: writes=%d, data=%q, err=%v", raw.writes, data, err)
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
