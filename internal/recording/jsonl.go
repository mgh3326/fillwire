package recording

import (
	"encoding/json"
	"errors"
	"io"
	"os"
)

type jsonlFile interface {
	io.WriteCloser
	io.Seeker
	Truncate(int64) error
}

// JSONLFile appends complete lines to one file. The caller serializes access
// and holds any process-wide file lock for the lifetime of the writer.
type JSONLFile struct {
	file           jsonlFile
	rollbackOffset *int64
}

// OpenJSONL repairs a fragment left by a previous writer before appending.
func OpenJSONL(path string) (*JSONLFile, error) {
	if err := repairTrailingLine(path); err != nil {
		return nil, err
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		return nil, err
	}
	return &JSONLFile{file: f}, nil
}

func (w *JSONLFile) Append(row any) error {
	if w.rollbackOffset != nil {
		if err := w.file.Truncate(*w.rollbackOffset); err != nil {
			return err
		}
		w.rollbackOffset = nil
	}
	payload, err := json.Marshal(row)
	if err != nil {
		return err
	}
	line := append(payload, '\n')
	offset, err := w.file.Seek(0, io.SeekEnd)
	if err != nil {
		return err
	}
	n, err := w.file.Write(line)
	if err == nil && n == len(line) {
		return nil
	}
	if err == nil {
		err = io.ErrShortWrite
	}
	if rollbackErr := w.file.Truncate(offset); rollbackErr != nil {
		w.rollbackOffset = &offset
		return errors.Join(err, rollbackErr)
	}
	return err
}

func (w *JSONLFile) Close() error { return w.file.Close() }
