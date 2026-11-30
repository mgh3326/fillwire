package binancebars

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"sync"
	"sync/atomic"
)

// Sink receives batches of closed, validated bars. Written is how many rows
// were new: a database sink counts only rows its INSERT actually created.
type Sink interface {
	Write(ctx context.Context, bars []Bar) (written int, err error)
}

// DrySink writes nothing. It only counts, so dry mode can show what a run
// would have produced without opening a file or a database.
type DrySink struct{ n atomic.Int64 }

// Write implements Sink.
func (s *DrySink) Write(_ context.Context, bars []Bar) (int, error) {
	s.n.Add(int64(len(bars)))
	return len(bars), nil
}

// Count is the number of bars seen.
func (s *DrySink) Count() int64 { return s.n.Load() }

// ErrSinkFatal marks a sink that cannot take more rows. The runner stops on
// it instead of retrying, so a supervisor restarts the process (and the
// shadow file's tail is repaired at open, see RepairShadowTail).
var ErrSinkFatal = errors.New("binancebars: sink failed")

// JSONLSink is shadow mode: one ShadowRow per line. Each batch goes to the
// file in one Write; after any write error the sink refuses further rows, so
// it never appends after a torn record.
type JSONLSink struct {
	mu     sync.Mutex
	w      io.Writer
	broken error
}

// NewJSONLSink wraps w, which should be an O_APPEND file.
func NewJSONLSink(w io.Writer) *JSONLSink {
	return &JSONLSink{w: w}
}

// Write implements Sink.
func (s *JSONLSink) Write(_ context.Context, bars []Bar) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.broken != nil {
		return 0, s.broken
	}
	var buf bytes.Buffer
	for _, b := range bars {
		line, err := json.Marshal(b.Shadow())
		if err != nil {
			return 0, err
		}
		buf.Write(line)
		buf.WriteByte('\n')
	}
	if _, err := s.w.Write(buf.Bytes()); err != nil {
		s.broken = fmt.Errorf("%w: shadow append: %v", ErrSinkFatal, err)
		return 0, s.broken
	}
	return len(bars), nil
}

// ErrNotShadowLog marks an existing -out file that is not a shadow log this
// writer produced; it is left untouched.
var ErrNotShadowLog = errors.New("binancebars: existing file is not a shadow log")

// CheckShadowOwned reports whether f is empty or starts with a valid shadow
// row (complete first line, or the whole file when it has no newline). Only
// such a file may be repaired and appended to; anything else is refused
// before a byte is changed.
func CheckShadowOwned(f *os.File) error {
	info, err := f.Stat()
	if err != nil {
		return err
	}
	if info.Size() == 0 {
		return nil
	}
	buf := make([]byte, min(info.Size(), 1<<20))
	n, err := f.ReadAt(buf, 0)
	if err != nil && n < len(buf) {
		return err
	}
	first := buf[:n]
	if i := bytes.IndexByte(first, '\n'); i >= 0 {
		first = first[:i]
	} else if int64(n) < info.Size() {
		return ErrNotShadowLog // first line longer than any shadow row
	}
	var row ShadowRow
	if json.Unmarshal(first, &row) != nil {
		return ErrNotShadowLog
	}
	if _, err := row.Bar(); err != nil {
		return ErrNotShadowLog
	}
	return nil
}

// RepairShadowTail makes the file end at a record boundary. A last record
// that is complete but lacks its newline (a short write that stopped after
// the closing brace) is kept and terminated; only an incomplete suffix is
// truncated. It returns how many bytes were cut.
func RepairShadowTail(f *os.File) (int64, error) {
	info, err := f.Stat()
	if err != nil {
		return 0, err
	}
	size := info.Size()
	end := size
	chunk := make([]byte, 64*1024)
	for end > 0 {
		n := int64(len(chunk))
		if n > end {
			n = end
		}
		if _, err := f.ReadAt(chunk[:n], end-n); err != nil {
			return 0, err
		}
		if i := bytes.LastIndexByte(chunk[:n], '\n'); i >= 0 {
			end = end - n + int64(i) + 1
			break
		}
		end -= n
	}
	if end == size {
		return 0, nil
	}
	suffix := make([]byte, size-end)
	if _, err := f.ReadAt(suffix, end); err != nil {
		return 0, err
	}
	var row ShadowRow
	if json.Unmarshal(suffix, &row) == nil {
		if _, err := row.Bar(); err == nil {
			_, err := f.Write([]byte{'\n'})
			return 0, err
		}
	}
	return size - end, f.Truncate(end)
}

// ReadShadow parses a shadow JSONL stream.
func ReadShadow(r io.Reader) ([]Bar, error) {
	var bars []Bar
	scanner := bufio.NewScanner(r)
	scanner.Buffer(make([]byte, 64*1024), 1<<20)
	for scanner.Scan() {
		if len(scanner.Bytes()) == 0 {
			continue
		}
		var row ShadowRow
		if err := json.Unmarshal(scanner.Bytes(), &row); err != nil {
			return nil, err
		}
		bar, err := row.Bar()
		if err != nil {
			return nil, err
		}
		bars = append(bars, bar)
	}
	return bars, scanner.Err()
}
