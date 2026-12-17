package marketminute

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
)

// RowJSON is the one-line shadow row. Its field order is the serialisation
// contract the Python golden fixtures pin: time_utc, session_date, symbol,
// venue, session_segment, source, open, high, low, close, volume, value.
type RowJSON struct {
	TimeUTC        string  `json:"time_utc"`
	SessionDate    string  `json:"session_date"`
	Symbol         string  `json:"symbol"`
	Venue          string  `json:"venue"`
	SessionSegment string  `json:"session_segment"`
	Source         string  `json:"source"`
	Open           string  `json:"open"`
	High           string  `json:"high"`
	Low            string  `json:"low"`
	Close          string  `json:"close"`
	Volume         string  `json:"volume"`
	Value          *string `json:"value"`
}

// Row converts a bar to the serialised shape. The time is RFC3339 UTC with a
// Z suffix and the session date is the bare date.
func (b Bar) Row() RowJSON {
	return RowJSON{
		TimeUTC:        b.TimeUTC.UTC().Format("2006-01-02T15:04:05Z"),
		SessionDate:    b.SessionDate.Format("2006-01-02"),
		Symbol:         b.Symbol,
		Venue:          b.Venue,
		SessionSegment: b.SessionSegment,
		Source:         b.Source,
		Open:           b.Open,
		High:           b.High,
		Low:            b.Low,
		Close:          b.Close,
		Volume:         b.Volume,
		Value:          b.Value,
	}
}

// MarshalRow encodes one row as compact JSON bytes without a trailing newline.
func MarshalRow(bar Bar) ([]byte, error) {
	return json.Marshal(bar.Row())
}

// Sink receives closed bars. Write must be safe for concurrent use.
type Sink interface {
	Write(context.Context, Bar) error
}

// MultiSink writes each bar to every sink in order and returns the first error.
type MultiSink []Sink

// Write implements Sink.
func (s MultiSink) Write(ctx context.Context, bar Bar) error {
	for _, sink := range s {
		if err := sink.Write(ctx, bar); err != nil {
			return err
		}
	}
	return nil
}

// Flush flushes every member that buffers rows, in order. Without it the
// poller's flush would see no buffer behind the production sink.
func (s MultiSink) Flush() error {
	var errs []error
	for _, sink := range s {
		if f, ok := sink.(flusher); ok {
			if err := f.Flush(); err != nil {
				errs = append(errs, err)
			}
		}
	}
	return errors.Join(errs...)
}

// ErrNoSink reports a poller with nowhere to write.
var ErrNoSink = errors.New("marketminute: no sink configured")

// lockedSink serialises writes so a JSON encoder is never shared unsafely.
type lockedSink struct {
	mu   sync.Mutex
	sink Sink
}

func (s *lockedSink) Write(ctx context.Context, bar Bar) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.sink.Write(ctx, bar)
}

type backfillSink interface {
	WriteBackfill(context.Context, []Bar, []Bar) error
}

// writeBackfillSink offers the full frame to sinks that acknowledge recovery
// explicitly. Append-only outputs receive the same fingerprint-filtered rows
// as the live path and are flushed before the walk can complete.
func writeBackfillSink(ctx context.Context, sink Sink, bars, fresh []Bar) error {
	if sink == nil {
		return nil
	}
	if writer, ok := sink.(backfillSink); ok {
		return writer.WriteBackfill(ctx, bars, fresh)
	}
	for _, bar := range fresh {
		if err := sink.Write(ctx, bar); err != nil {
			return err
		}
	}
	if f, ok := sink.(flusher); ok {
		return f.Flush()
	}
	return nil
}

// WriteBackfill waits for each member's acknowledgement of a recovery.
func (s MultiSink) WriteBackfill(ctx context.Context, bars, fresh []Bar) error {
	// Get the durable writer's acknowledgement before appending to the
	// general outputs. A failed insert can be re-walked without replaying
	// the recovered range to JSONL or Redis.
	for _, sink := range s {
		if writer, ok := sink.(backfillSink); ok {
			if err := writer.WriteBackfill(ctx, bars, fresh); err != nil {
				return err
			}
		}
	}
	for _, sink := range s {
		if _, ok := sink.(backfillSink); !ok {
			if err := writeBackfillSink(ctx, sink, bars, fresh); err != nil {
				return err
			}
		}
	}
	return nil
}
