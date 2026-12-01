package krdiscovery

import (
	"io"
	"os"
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

// FileSink appends records to a file it alone writes (opened O_APPEND). It
// remembers the end of the last complete line; a write that fails after a
// partial append (ENOSPC) is cut back to it, and if that cut fails the next
// Append makes it before writing, so a retried line never lands after a
// fragment.
type FileSink struct {
	file appendFile
	good int64
}

// NewFileSink starts at the file's current end.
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
