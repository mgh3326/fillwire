package chartstore

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"sync"
	"time"

	"github.com/mgh3326/fillwire/internal/chartapi"
)

// KindAttempt marks a shadow line that lists the slots one fill answered for
// certain (see chartapi.AttemptRecorder). Bar lines have no kind.
const KindAttempt = "attempt"

// ShadowRow is one line of the shadow JSONL: the row write mode would insert,
// or (Kind "attempt") the slots a fill answered for certain.
type ShadowRow struct {
	Kind            string   `json:"kind,omitempty"`
	Slots           []string `json:"slots,omitempty"`
	Market          string   `json:"market"`
	Venue           string   `json:"venue"`
	Symbol          string   `json:"symbol"`
	Interval        string   `json:"interval"`
	Session         string   `json:"session,omitempty"`
	Time            string   `json:"time"`
	Open            string   `json:"open"`
	High            string   `json:"high"`
	Low             string   `json:"low"`
	Close           string   `json:"close"`
	Volume          string   `json:"volume"`
	Value           *string  `json:"value"`
	Source          string   `json:"source"`
	FirstReceivedAt string   `json:"first_received_at"`
	RecordedAt      string   `json:"recorded_at"`
}

// ShadowWriter appends the rows it would insert to a JSONL file (shadow
// mode). It inserts nothing and reports zero inserted.
type ShadowWriter struct {
	mu  sync.Mutex
	f   *os.File
	now func() time.Time
}

// OpenShadow opens path for appending.
func OpenShadow(path string, now func() time.Time) (*ShadowWriter, error) {
	f, err := os.OpenFile(path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o640)
	if err != nil {
		return nil, fmt.Errorf("chartstore: open shadow file: %w", err)
	}
	if now == nil {
		now = time.Now
	}
	return &ShadowWriter{f: f, now: now}, nil
}

// Mode is shadow.
func (w *ShadowWriter) Mode() chartapi.WriteMode { return chartapi.WriteShadow }

// Write appends one line per bar.
func (w *ShadowWriter) Write(_ context.Context, s chartapi.Series, bars []chartapi.Bar) (int, error) {
	recorded := w.now().UTC().Format(time.RFC3339Nano)
	var buf []byte
	for _, b := range bars {
		if s.Market == "us" {
			if err := checkUSDecimals(s, b, false); err != nil {
				return 0, err
			}
		} else if err := CheckBar(b); err != nil {
			return 0, err
		}
		// A US bar can come without page evidence (see chartstore/us.go); the
		// shadow then records when it saw the bar, which bounds the receipt.
		received := b.FirstReceivedAt
		if received.IsZero() {
			received = w.now()
		}
		row := ShadowRow{
			Market: s.Market, Venue: s.Venue, Symbol: s.Symbol, Interval: string(s.Interval), Session: s.Session,
			Time: b.Time.UTC().Format(time.RFC3339),
			Open: b.Open, High: b.High, Low: b.Low, Close: b.Close, Volume: b.Volume,
			Source:          b.Source,
			FirstReceivedAt: received.UTC().Format(time.RFC3339Nano),
			RecordedAt:      recorded,
		}
		if b.Value != "" {
			v := b.Value
			row.Value = &v
		}
		line, err := json.Marshal(row)
		if err != nil {
			return 0, err
		}
		buf = append(append(buf, line...), '\n')
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if _, err := w.f.Write(buf); err != nil {
		return 0, fmt.Errorf("chartstore: append shadow rows: %w", err)
	}
	return 0, nil
}

type attemptLine struct {
	Kind       string   `json:"kind"`
	Market     string   `json:"market"`
	Venue      string   `json:"venue"`
	Symbol     string   `json:"symbol"`
	Interval   string   `json:"interval"`
	Session    string   `json:"session,omitempty"`
	Slots      []string `json:"slots"`
	RecordedAt string   `json:"recorded_at"`
}

// RecordAttempt appends one attempt line: the final slots the fill answered
// for certain, with or without a bar. compare reads reference rows only at
// these slots as gaps of the shadow run.
func (w *ShadowWriter) RecordAttempt(_ context.Context, s chartapi.Series, slots []time.Time) error {
	line := attemptLine{
		Kind: KindAttempt, Market: s.Market, Venue: s.Venue, Symbol: s.Symbol, Interval: string(s.Interval), Session: s.Session,
		RecordedAt: w.now().UTC().Format(time.RFC3339Nano),
	}
	for _, t := range slots {
		line.Slots = append(line.Slots, t.UTC().Format(time.RFC3339))
	}
	raw, err := json.Marshal(line)
	if err != nil {
		return err
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if _, err := w.f.Write(append(raw, '\n')); err != nil {
		return fmt.Errorf("chartstore: append shadow attempt: %w", err)
	}
	return nil
}

// Close closes the file.
func (w *ShadowWriter) Close() error { return w.f.Close() }

// ReadShadow parses a shadow JSONL stream.
func ReadShadow(r io.Reader) ([]ShadowRow, error) {
	var out []ShadowRow
	scanner := bufio.NewScanner(r)
	scanner.Buffer(make([]byte, 0, 64*1024), 1<<20)
	line := 0
	for scanner.Scan() {
		line++
		if len(scanner.Bytes()) == 0 {
			continue
		}
		var row ShadowRow
		if err := json.Unmarshal(scanner.Bytes(), &row); err != nil {
			return nil, fmt.Errorf("chartstore: shadow line %d: %w", line, err)
		}
		out = append(out, row)
	}
	if err := scanner.Err(); err != nil {
		return nil, err
	}
	if len(out) == 0 {
		return nil, errors.New("chartstore: shadow file holds no rows")
	}
	return out, nil
}
