package krdiscovery

import (
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"
)

// RecordSink appends one complete JSON line (with its newline). An Append
// that returns an error has left no part of the line behind.
type RecordSink interface {
	Append(line []byte) error
}

// appendFile is the part of *os.File the file sink uses.
type appendFile interface {
	io.Writer
	Truncate(size int64) error
	Stat() (os.FileInfo, error)
}

// FileSink appends records to a file only this process writes: the
// OpenRecordFile of this start. It remembers the end of the last complete
// line; a write that fails after a partial append (ENOSPC) is cut back to
// it, and if that cut fails the next Append makes it before writing, so a
// retried line never lands after a fragment.
type FileSink struct {
	file appendFile
	good int64
}

// NewFileSink starts at the file's current end (zero for a new record file).
func NewFileSink(file appendFile) (*FileSink, error) {
	info, err := file.Stat()
	if err != nil {
		return nil, err
	}
	return &FileSink{file: file, good: info.Size()}, nil
}

// Append writes line at the last complete line boundary.
func (s *FileSink) Append(line []byte) error {
	info, err := s.file.Stat()
	if err != nil {
		return err
	}
	if info.Size() != s.good {
		if err := s.file.Truncate(s.good); err != nil {
			return err
		}
	}
	n, err := s.file.Write(line)
	if err != nil {
		if n > 0 {
			_ = s.file.Truncate(s.good)
		}
		return err
	}
	s.good += int64(n)
	return nil
}

// OpenRecordFile creates this process's record file in dir:
// records-<UTC start>-<pid>.jsonl, opened O_CREATE|O_EXCL. A new file per
// start means one writer per file and no tail left by another run, and
// O_EXCL refuses any existing name (a symlink included), so the record can
// never alias another file. dir must be an existing directory.
func OpenRecordFile(dir string, start time.Time) (*os.File, error) {
	info, err := os.Stat(dir)
	if err != nil || !info.IsDir() {
		return nil, fmt.Errorf("krdiscovery: record directory %q is not an existing directory", dir)
	}
	name := fmt.Sprintf("records-%s-%d.jsonl", start.UTC().Format("20060102T150405Z"), os.Getpid())
	file, err := os.OpenFile(filepath.Join(dir, name), os.O_CREATE|os.O_EXCL|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return nil, fmt.Errorf("krdiscovery: record file not created: %w", err)
	}
	return file, nil
}
