package dailycandle

import (
	"bufio"
	"encoding/json"
	"errors"
	"io"
	"time"
)

// ShadowRow is one JSONL line: the bar plus its stored time, so a reader
// needs no date arithmetic.
type ShadowRow struct {
	Bar
	Time time.Time `json:"time"`
}

// JSONLSink appends one ShadowRow per line. Flush before exit.
type JSONLSink struct {
	buffer *bufio.Writer
}

// NewJSONLSink wraps w.
func NewJSONLSink(w io.Writer) *JSONLSink {
	return &JSONLSink{buffer: bufio.NewWriterSize(w, 64*1024)}
}

// WriteBars implements Sink. The runner serialises calls.
func (s *JSONLSink) WriteBars(bars []Bar) error {
	for _, bar := range bars {
		data, err := json.Marshal(ShadowRow{Bar: bar, Time: bar.Time()})
		if err != nil {
			return err
		}
		if _, err := s.buffer.Write(append(data, '\n')); err != nil {
			return err
		}
	}
	return nil
}

// Flush writes buffered rows.
func (s *JSONLSink) Flush() error { return s.buffer.Flush() }

// ReadShadow reads ShadowRow lines. Blank lines are skipped; any other
// unreadable line is an error, so a truncated file is not compared silently.
func ReadShadow(r io.Reader) ([]Bar, error) {
	scanner := bufio.NewScanner(r)
	scanner.Buffer(make([]byte, 0, 64*1024), 1<<20)
	var bars []Bar
	line := 0
	for scanner.Scan() {
		line++
		raw := scanner.Bytes()
		if len(raw) == 0 {
			continue
		}
		var row ShadowRow
		if err := json.Unmarshal(raw, &row); err != nil {
			return nil, errors.New("dailycandle: shadow line is not a daily bar")
		}
		if _, err := ParseMarket(string(row.Market)); err != nil || row.Symbol == "" || row.Date == "" {
			return nil, errors.New("dailycandle: shadow line is not a daily bar")
		}
		bars = append(bars, row.Bar)
	}
	return bars, scanner.Err()
}
