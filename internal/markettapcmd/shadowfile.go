package markettapcmd

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"time"
)

// shadowMaxBytes caps one active writer shadow file. Rotation keeps the
// operator-facing path stable; closed parts are <path>.<UTC date>[.<n>].
const shadowMaxBytes = 128 << 20

type shadowFile interface {
	io.WriteCloser
	Stat() (os.FileInfo, error)
	Sync() error
	Truncate(int64) error
}

type configuredFile struct{ flag, path string }

func (opts *options) inputFiles() []configuredFile {
	return []configuredFile{{"-targets", opts.targets}, {"-calendar", opts.calendar}, {"-us-venues", opts.usVenues}}
}

func (opts *options) shadowFiles() []configuredFile {
	return []configuredFile{{"-out", opts.out}, {"-kr-writer-out", opts.krWriterOut}, {"-db-shadow-out", opts.dbShadowOut}}
}

// checkShadowPaths checks every configured output before opening any of
// them. Stat follows symlinks and SameFile also catches hard links.
func checkShadowPaths(opts *options) error {
	type identity struct {
		flag string
		info os.FileInfo
	}
	var existing []identity
	for _, input := range opts.inputFiles() {
		if input.path == "" {
			continue
		}
		info, err := os.Stat(input.path)
		if err == nil {
			existing = append(existing, identity{input.flag, info})
		} else if !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("cannot check the file for %s: %w", input.flag, err)
		}
	}
	missing := make(map[string]string)
	for _, output := range opts.shadowFiles() {
		if output.path == "" {
			continue
		}
		info, err := os.Stat(output.path)
		switch {
		case err == nil:
			for _, other := range existing {
				if os.SameFile(info, other.info) {
					return fmt.Errorf("shadow output must be different files: %s aliases %s", output.flag, other.flag)
				}
			}
			existing = append(existing, identity{output.flag, info})
		case errors.Is(err, os.ErrNotExist):
			path, err := missingShadowPath(output.path)
			if err != nil {
				return fmt.Errorf("cannot check the file for %s: %w", output.flag, err)
			}
			if other, seen := missing[path]; seen {
				return fmt.Errorf("shadow output must be different files: %s aliases %s", output.flag, other)
			}
			missing[path] = output.flag
		default:
			return fmt.Errorf("cannot check the file for %s: %w", output.flag, err)
		}
	}
	return nil
}

// missingShadowPath resolves the parent before comparing paths that do not
// have an inode yet. A dangling final symlink cannot be created exclusively.
func missingShadowPath(path string) (string, error) {
	if _, err := os.Lstat(path); err == nil {
		return "", errors.New("output path exists without a reachable file")
	} else if !errors.Is(err, os.ErrNotExist) {
		return "", err
	}
	dir, name := filepath.Split(path)
	if dir == "" {
		dir = "."
	}
	realDir, err := filepath.EvalSymlinks(dir)
	if err != nil {
		return "", err
	}
	return filepath.Abs(filepath.Join(realDir, name))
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
	writer := &rotatingShadowWriter{path: path, maxBytes: maxBytes, now: now, day: utcDay(now())}
	flags := os.O_APPEND | os.O_WRONLY
	info, partial, err := inspectShadowTail(path)
	switch {
	case errors.Is(err, os.ErrNotExist):
		flags |= os.O_CREATE | os.O_EXCL
	case err != nil:
		return nil, fmt.Errorf("shadow file inspection failed: %w", err)
	case partial:
		archive, err := writer.archivePath(utcDay(info.ModTime()) + ".partial")
		if err != nil {
			return nil, err
		}
		if err := os.Rename(path, archive); err != nil {
			return nil, fmt.Errorf("shadow file archive failed: %w", err)
		}
		flags |= os.O_CREATE | os.O_EXCL
	default:
		writer.size = info.Size()
		if writer.size > 0 {
			writer.day = min(writer.day, utcDay(info.ModTime()))
		}
	}
	file, err := os.OpenFile(path, flags, 0o644)
	if err != nil {
		return nil, fmt.Errorf("shadow file open failed: %w", err)
	}
	writer.file = file
	return writer, nil
}

// inspectShadowTail reads the existing file without modifying its bytes or
// mtime. A file without a final newline is archived intact before opening.
func inspectShadowTail(path string) (os.FileInfo, bool, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, false, err
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil || info.Size() == 0 {
		return info, false, err
	}
	var last [1]byte
	_, err = file.ReadAt(last[:], info.Size()-1)
	return info, last[0] != '\n', err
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
	info, err := w.file.Stat()
	if err != nil {
		return fmt.Errorf("shadow file stat before write failed: %w", err)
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
			} else if mtimeErr := os.Chtimes(w.path, time.Time{}, info.ModTime()); mtimeErr != nil {
				err = errors.Join(err, fmt.Errorf("shadow file mtime restore failed: %w", mtimeErr))
			}
		}
	}
	if err != nil {
		return fmt.Errorf("shadow file write failed: %w", err)
	}
	return nil
}

func (w *rotatingShadowWriter) rotate(day string) error {
	archive, err := w.archivePath(w.day)
	if err != nil {
		return err
	}
	if err := w.file.Sync(); err != nil {
		return fmt.Errorf("shadow file sync failed: %w", err)
	}
	if err := w.file.Close(); err != nil {
		return fmt.Errorf("shadow file close failed: %w", err)
	}
	if err := os.Rename(w.path, archive); err != nil {
		return fmt.Errorf("shadow file rotation failed: %w", err)
	}
	file, err := os.OpenFile(w.path, os.O_CREATE|os.O_EXCL|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		return fmt.Errorf("shadow file reopen failed: %w", err)
	}
	w.file = file
	w.size = 0
	w.day = day
	return nil
}

// archivePath keeps previous parts intact, including a dangling archive symlink.
func (w *rotatingShadowWriter) archivePath(suffix string) (string, error) {
	base := w.path + "." + suffix
	candidate := base
	for index := 1; ; index++ {
		_, err := os.Lstat(candidate)
		switch {
		case errors.Is(err, os.ErrNotExist):
			return candidate, nil
		case err != nil:
			return "", fmt.Errorf("shadow file archive lookup failed: %w", err)
		}
		candidate = fmt.Sprintf("%s.%d", base, index)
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
