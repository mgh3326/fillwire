package markettapcmd

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"sync"
	"time"
)

// shadowMaxBytes caps one active writer shadow file. Rotation keeps the
// operator-facing path stable; closed parts are <path>.<UTC date>[.<n>].
const shadowMaxBytes = 128 << 20

type shadowFile interface {
	io.WriteCloser
	Sync() error
	Truncate(int64) error
}

// rotatingShadowWriter is the file behind a writer shadow JSONL. It rotates
// at the UTC day boundary and before a line would carry a non-empty file past
// maxBytes. Lines are never split: an oversize line may fill an empty file,
// but a minute row is orders of magnitude below the configured cap.
type rotatingShadowWriter struct {
	mu       sync.Mutex
	path     string
	maxBytes int64
	now      func() time.Time
	file     shadowFile
	size     int64
	day      string
	pending  []byte
	closed   bool
	writeErr error
}

func openRotatingShadow(path string, maxBytes int64, now func() time.Time) (*rotatingShadowWriter, error) {
	if now == nil {
		now = time.Now
	}
	file, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_RDWR, 0o644)
	if err != nil {
		return nil, fmt.Errorf("shadow file open failed: %w", err)
	}
	info, err := file.Stat()
	if err != nil {
		file.Close()
		return nil, fmt.Errorf("shadow file stat failed: %w", err)
	}
	size, err := truncateShadowTail(file, info.Size())
	if err != nil {
		file.Close()
		return nil, fmt.Errorf("shadow file tail repair failed: %w", err)
	}
	day := utcDay(now())
	if size > 0 {
		day = min(day, utcDay(info.ModTime()))
	}
	return &rotatingShadowWriter{path: path, maxBytes: maxBytes, now: now, file: file, size: size, day: day}, nil
}

// truncateShadowTail finds the last complete JSONL line without reading the
// whole file into memory. A process can stop between writing bytes of a line.
func truncateShadowTail(file *os.File, size int64) (int64, error) {
	var block [4096]byte
	end := size
	for end > 0 {
		start := max(0, end-int64(len(block)))
		data := block[:end-start]
		if _, err := file.ReadAt(data, start); err != nil {
			return 0, err
		}
		if index := bytes.LastIndexByte(data, '\n'); index >= 0 {
			end = start + int64(index) + 1
			break
		}
		end = start
	}
	if end != size {
		return end, file.Truncate(end)
	}
	return size, nil
}

func utcDay(at time.Time) string { return at.UTC().Format("20060102") }

// Write accepts bufio chunks but rotates only at line boundaries. A partial
// line is buffered until its newline arrives.
func (w *rotatingShadowWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return 0, errors.New("shadow file is closed")
	}
	if w.writeErr != nil {
		return 0, w.writeErr
	}
	w.pending = append(w.pending, p...)
	for {
		index := bytes.IndexByte(w.pending, '\n')
		if index < 0 {
			break
		}
		line := w.pending[:index+1]
		if err := w.writeLine(line); err != nil {
			w.writeErr = err
			w.pending = nil
			return 0, err
		}
		rest := append([]byte(nil), w.pending[index+1:]...)
		w.pending = rest
	}
	return len(p), nil
}

func (w *rotatingShadowWriter) writeLine(line []byte) error {
	day := utcDay(w.now())
	if w.day != "" && day != w.day {
		if err := w.rotate(day); err != nil {
			return err
		}
	}
	if w.maxBytes > 0 && w.size > 0 && w.size+int64(len(line)) > w.maxBytes {
		if err := w.rotate(day); err != nil {
			return err
		}
	}
	n, err := w.file.Write(line)
	if n == len(line) {
		w.size += int64(n)
	} else {
		if err == nil {
			err = io.ErrShortWrite
		}
		if n > 0 {
			if rollbackErr := w.file.Truncate(w.size); rollbackErr != nil {
				err = errors.Join(err, fmt.Errorf("shadow file rollback failed: %w", rollbackErr))
			}
		}
	}
	if err != nil {
		return fmt.Errorf("shadow file write failed: %w", err)
	}
	return nil
}

func (w *rotatingShadowWriter) rotate(day string) error {
	rotated, err := w.rotatedPath(w.day)
	if err != nil {
		return err
	}
	if err := w.file.Sync(); err != nil {
		return fmt.Errorf("shadow file sync failed: %w", err)
	}
	if err := w.file.Close(); err != nil {
		return fmt.Errorf("shadow file close failed: %w", err)
	}
	if err := os.Rename(w.path, rotated); err != nil {
		return fmt.Errorf("shadow file rotation failed: %w", err)
	}
	file, err := os.OpenFile(w.path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		return fmt.Errorf("shadow file reopen failed: %w", err)
	}
	w.file = file
	w.size = 0
	w.day = day
	return nil
}

// rotatedPath chooses a collision-free closed-part name. Multiple size
// rotations in one day get .1, .2, ... suffixes. Only ErrNotExist advances the
// suffix: a lookup failure such as ENAMETOOLONG would otherwise loop forever
// while holding the writer mutex.
func (w *rotatingShadowWriter) rotatedPath(day string) (string, error) {
	candidate := w.path + "." + day
	for index := 1; ; index++ {
		_, err := os.Stat(candidate)
		switch {
		case errors.Is(err, os.ErrNotExist):
			return candidate, nil
		case err != nil:
			return "", fmt.Errorf("shadow file archive lookup failed: %w", err)
		}
		candidate = fmt.Sprintf("%s.%s.%d", w.path, day, index)
	}
}

func (w *rotatingShadowWriter) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return nil
	}
	w.closed = true
	err := w.writeErr
	if err == nil && len(w.pending) > 0 {
		err = io.ErrUnexpectedEOF
	}
	w.pending = nil
	if syncErr := w.file.Sync(); err == nil {
		err = syncErr
	}
	if closeErr := w.file.Close(); err == nil {
		err = closeErr
	}
	w.file = nil
	return err
}
