package binancebars

import (
	"bufio"
	"context"
	"encoding/json"
	"io"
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

// JSONLSink is shadow mode: one ShadowRow per line, flushed after each batch
// so a crash loses at most the batch in flight.
type JSONLSink struct {
	mu  sync.Mutex
	buf *bufio.Writer
}

// NewJSONLSink wraps w.
func NewJSONLSink(w io.Writer) *JSONLSink {
	return &JSONLSink{buf: bufio.NewWriterSize(w, 64*1024)}
}

// Write implements Sink.
func (s *JSONLSink) Write(_ context.Context, bars []Bar) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, b := range bars {
		line, err := json.Marshal(b.Shadow())
		if err != nil {
			return 0, err
		}
		if _, err := s.buf.Write(append(line, '\n')); err != nil {
			return 0, err
		}
	}
	return len(bars), s.buf.Flush()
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
