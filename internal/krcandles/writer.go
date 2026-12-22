package krcandles

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"sync"
	"time"

	"github.com/mgh3326/fillwire/internal/marketminute"
	"github.com/mgh3326/fillwire/internal/minutepg"
)

// Mode selects what the writer does with closed bars.
type Mode string

// The writer modes. Off is the default: nothing is built, nothing is read.
const (
	ModeOff    Mode = "off"
	ModeDry    Mode = "dry"
	ModeShadow Mode = "shadow"
	ModeWrite  Mode = "write"
)

// ParseMode accepts the four mode words.
func ParseMode(raw string) (Mode, error) {
	switch mode := Mode(raw); mode {
	case ModeOff, ModeDry, ModeShadow, ModeWrite:
		return mode, nil
	case "":
		return ModeOff, nil
	default:
		return "", fmt.Errorf("krcandles: mode %q must be off, dry, shadow or write", raw)
	}
}

// Read is one symbol x venue read: the closed bars of one REST page (or one
// websocket flush) and the instant observed BEFORE the request went out. The
// auction revision rule compares stored receipts with ObservedBefore.
type Read struct {
	Backfill       bool
	ObservedBefore time.Time
	Bars           []marketminute.Bar
	// Revise enables the auction revision for this read. The REST minute
	// chart sets it (auto_trader passes auction_observed_before for every KRX
	// read); the websocket aggregator never does, because it does not emit
	// auction minutes.
	Revise bool
}

// Result counts what one read did.
type Result struct {
	// Inserted rows were new keys. AlreadyPresent rows hit ON CONFLICT DO
	// NOTHING. WouldWrite counts rows in dry and shadow mode, where nothing
	// reaches the table.
	Inserted       int `json:"inserted"`
	AlreadyPresent int `json:"already_present"`
	WouldWrite     int `json:"would_write"`
	// RevisionsOffered counts auction revision statements run;
	// RevisionsInserted the ones that added a row.
	RevisionsOffered  int `json:"revisions_offered"`
	RevisionsInserted int `json:"revisions_inserted"`
	// Refused counts bars dropped alone by the guard or the table. No other
	// counter includes them. Refusals names at most minutepg.MaxRefusals.
	Refused  int                `json:"refused"`
	Refusals []minutepg.Refusal `json:"refusals,omitempty"`
	// Unstored holds the start of every refused bar of one WriteRead, so the
	// sink does not mark it written. Add does not fold it.
	Unstored []time.Time `json:"-"`
}

func (r *Result) refuse(refused ...minutepg.Refusal) {
	for _, one := range refused {
		r.Refused++
		r.Refusals = minutepg.Append(r.Refusals, one)
		r.Unstored = append(r.Unstored, one.Minute)
	}
}

// Add folds other into r.
func (r *Result) Add(other Result) {
	r.Inserted += other.Inserted
	r.AlreadyPresent += other.AlreadyPresent
	r.WouldWrite += other.WouldWrite
	r.RevisionsOffered += other.RevisionsOffered
	r.RevisionsInserted += other.RevisionsInserted
	r.Refused += other.Refused
	r.Refusals = minutepg.Append(r.Refusals, other.Refusals...)
}

// Writer stores one read. Implementations are safe for concurrent use.
type Writer interface {
	WriteRead(ctx context.Context, read Read, batchID string) (Result, error)
}

// DryWriter validates and counts; it writes nothing.
type DryWriter struct{}

// WriteRead implements Writer.
func (DryWriter) WriteRead(_ context.Context, read Read, _ string) (Result, error) {
	bars, refused, err := screenRead(read.Bars)
	if err != nil {
		return Result{}, err
	}
	result := Result{WouldWrite: len(bars)}
	result.refuse(refused...)
	return result, nil
}

// ShadowWriter appends the exact rows write mode would insert, one JSON line
// each, with the retrieved_at it would store. Whether a row would hit ON
// CONFLICT, and so whether an auction revision would be offered, needs the
// table and is not known here.
type ShadowWriter struct {
	mu     sync.Mutex
	writer io.Writer
	err    error
	clock  func() time.Time
}

// NewShadowWriter wraps w. clock nil takes time.Now.
func NewShadowWriter(w io.Writer, clock func() time.Time) *ShadowWriter {
	if clock == nil {
		clock = time.Now
	}
	return &ShadowWriter{writer: w, clock: clock}
}

// WriteRead implements Writer.
func (s *ShadowWriter) WriteRead(_ context.Context, read Read, batchID string) (Result, error) {
	bars, refused, err := screenRead(read.Bars)
	if err != nil {
		return Result{}, err
	}
	retrieved := s.clock().UTC()
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.err != nil {
		return Result{}, s.err
	}
	for _, bar := range bars {
		receipt := retrieved
		if read.Backfill && !bar.ReceivedAt.IsZero() {
			receipt = bar.ReceivedAt.UTC()
		}
		line, err := json.Marshal(Row{Bar: bar, RetrievedAt: receipt, BatchID: batchID})
		if err != nil {
			return Result{}, err
		}
		line = append(line, '\n')
		n, err := s.writer.Write(line)
		if err == nil && n != len(line) {
			err = io.ErrShortWrite
		}
		if err != nil {
			s.err = err
			return Result{}, err
		}
	}
	result := Result{WouldWrite: len(bars)}
	result.refuse(refused...)
	return result, nil
}

// Flush reports a terminal write error, including one the poller recorded
// as an individual failed read.
func (s *ShadowWriter) Flush() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.err
}
