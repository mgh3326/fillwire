package recording

import (
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"
)

type shortAppendFile struct {
	*os.File
	short          bool
	failedRollback bool
}

func (f *shortAppendFile) Write(data []byte) (int, error) {
	if f.short {
		f.short = false
		return f.File.Write(data[:len(data)/2])
	}
	return f.File.Write(data)
}

func (f *shortAppendFile) Truncate(n int64) error {
	if f.failedRollback {
		f.failedRollback = false
		return errors.New("fixture rollback failed")
	}
	return f.File.Truncate(n)
}

func TestJSONLAppendRepairsRestartAndRetriesShortWrite(t *testing.T) {
	path := filepath.Join(t.TempDir(), "bars.jsonl")
	if err := os.WriteFile(path, []byte("\"first\"\n\"unterminated"), 0o600); err != nil {
		t.Fatal(err)
	}
	w, err := OpenJSONL(path)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	w.file = &shortAppendFile{File: w.file.(*os.File), short: true, failedRollback: true}
	if err := w.Append("second"); !errors.Is(err, io.ErrShortWrite) {
		t.Fatalf("expected partial append error, got %v", err)
	}
	if err := w.Append("second"); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(path)
	if err != nil || string(raw) != "\"first\"\n\"second\"\n" {
		t.Fatalf("unexpected repaired content %q, error %v", raw, err)
	}
}
