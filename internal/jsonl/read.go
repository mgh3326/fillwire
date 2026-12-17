// Package jsonl reads line-delimited JSON, including unterminated final rows.
package jsonl

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
)

// Read decodes nonblank lines. It counts an incomplete final JSON value only
// when that line has no delimiter. maxLine sets the scanner buffer limit.
func Read[T any](reader io.Reader, maxLine int, source string, decode func([]byte, *T) error) ([]T, int, error) {
	scanner := bufio.NewScanner(reader)
	scanner.Buffer(make([]byte, 64*1024), maxLine)
	scanner.Split(scanLine)
	var rows []T
	for number := 1; scanner.Scan(); number++ {
		raw := scanner.Bytes()
		line := bytes.TrimSpace(raw)
		if len(line) == 0 {
			continue
		}
		var row T
		if err := decode(line, &row); err != nil {
			if raw[len(raw)-1] != '\n' && scanner.Err() == nil {
				var value json.RawMessage
				if errors.Is(json.NewDecoder(bytes.NewReader(line)).Decode(&value), io.ErrUnexpectedEOF) {
					return rows, 1, nil
				}
			}
			return nil, 0, fmt.Errorf("%s: line %d: %w", source, number, err)
		}
		rows = append(rows, row)
	}
	return rows, 0, scanner.Err()
}

// Like ScanLines, but keeps the delimiter so a malformed terminated line
// cannot be mistaken for an interrupted append.
func scanLine(data []byte, atEOF bool) (int, []byte, error) {
	if i := bytes.IndexByte(data, '\n'); i >= 0 {
		return i + 1, data[:i+1], nil
	}
	if atEOF && len(data) > 0 {
		return len(data), data, nil
	}
	return 0, nil, nil
}

// Snapshot bounds regular files at their current size. Streams such as FIFOs
// have no meaningful file size and are read until their producer closes.
func Snapshot(file *os.File) (io.Reader, error) {
	info, err := file.Stat()
	if err != nil {
		return nil, err
	}
	if info.Mode().IsRegular() {
		return io.NewSectionReader(file, 0, info.Size()), nil
	}
	return file, nil
}
