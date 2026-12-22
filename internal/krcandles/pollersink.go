package krcandles

import (
	"context"
	"errors"
	"slices"
	"sync"
	"time"

	"github.com/mgh3326/fillwire/internal/marketminute"
)

// classedError gives the poller a closed reason word for a failed read
// write; the wrapped message is never reported.
type classedError struct {
	class string
	err   error
}

func (e classedError) Error() string { return e.err.Error() }
func (e classedError) Unwrap() error { return e.err }
func (e classedError) Class() string { return e.class }

// Error classes a failed write reports.
const (
	ClassRefused     = "refused"
	ClassWriteFailed = "write_failed"
)

func classify(err error) error {
	if errors.Is(err, ErrRefused) {
		return classedError{class: ClassRefused, err: err}
	}
	return classedError{class: ClassWriteFailed, err: err}
}

// PollerSink binds a Writer to marketminute.Poller as its ReadSink. Every
// REST read of one poll shares one batch id (auto_trader uses one batch per
// collector run), and KRX reads carry the auction revision.
type PollerSink struct {
	writer   Writer
	calendar *marketminute.Calendar

	mu     sync.Mutex
	batch  string
	result Result
	failed int
	// written is the successful-write evidence behind the hk 9131 dedupe.
	// REST re-reads the same trailing page every poll; without this the writer
	// would repeat the same insert/conflict work for every overlapping minute.
	// State is updated only after a successful WriteRead, so a failed write is
	// retried from the next re-read instead of being silently dropped.
	written map[writtenMinuteKey]marketminute.BarFingerprint
}

// A provisional live write has its own fingerprint so it cannot suppress
// the first genuine live receipt or the recovery that proves its turnover.
type writtenMinuteKey struct {
	Provisional bool
	Symbol      string
	Venue       string
	Minute      time.Time
}

// writtenRetention bounds dedupe memory in a long-lived process. Minute keys
// of different sessions never share one UTC timestamp, and both KR sessions
// are far shorter than two days.
const writtenRetention = 48 * time.Hour

// NewPollerSink wraps writer with an empty holiday calendar (weekdays are
// trading days). Production uses NewPollerSinkWithCalendar with the process
// calendar so holidays stay closed.
func NewPollerSink(writer Writer) *PollerSink {
	calendar, _ := marketminute.LoadCalendar([]byte(`{}`)) // the static empty calendar cannot be malformed
	return NewPollerSinkWithCalendar(writer, calendar)
}

// NewPollerSinkWithCalendar wraps writer with the calendar the auction window
// needs.
func NewPollerSinkWithCalendar(writer Writer, calendar *marketminute.Calendar) *PollerSink {
	return &PollerSink{writer: writer, calendar: calendar, written: make(map[writtenMinuteKey]marketminute.BarFingerprint)}
}

// StartBatch opens a new batch for the next poll and clears the counters.
func (s *PollerSink) StartBatch(now time.Time) string {
	s.mu.Lock()
	defer s.mu.Unlock()
	var newest time.Time
	for minute := range s.written {
		if minute.Minute.After(newest) {
			newest = minute.Minute
		}
	}
	if !newest.IsZero() {
		cutoff := newest.Add(-writtenRetention)
		for minute := range s.written {
			if minute.Minute.Before(cutoff) {
				delete(s.written, minute)
			}
		}
	}
	s.batch = NewBatchID(BatchPrefixREST, now)
	s.result = Result{}
	s.failed = 0
	return s.batch
}

// Result returns the counters since StartBatch.
func (s *PollerSink) Result() Result {
	s.mu.Lock()
	defer s.mu.Unlock()
	result := s.result
	result.Refusals = slices.Clone(result.Refusals)
	return result
}

// Failures counts reads since StartBatch whose write failed or was refused.
func (s *PollerSink) Failures() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.failed
}

// WriteRead implements marketminute.ReadSink. A non-KR target is refused:
// this sink feeds public.kr_candles_1m only.
func (s *PollerSink) WriteRead(ctx context.Context, target marketminute.Target, observedBefore time.Time, bars []marketminute.Bar) error {
	_, err := s.writeRead(ctx, target, observedBefore, bars, "")
	return err
}

// WriteClosingRead reports refusal of this bar while preserving WriteRead's
// public error behavior for the live path.
func (s *PollerSink) WriteClosingRead(ctx context.Context, target marketminute.Target, observedBefore time.Time, bar marketminute.Bar) (bool, error) {
	refused, err := s.writeRead(ctx, target, observedBefore, []marketminute.Bar{bar}, "")
	return len(refused) > 0, err
}

// WriteHeldRead implements marketminute.HeldReadSink: WriteRead, naming the
// refused minutes.
func (s *PollerSink) WriteHeldRead(ctx context.Context, target marketminute.Target, observedBefore time.Time, bars []marketminute.Bar) ([]time.Time, error) {
	return s.writeRead(ctx, target, observedBefore, bars, "")
}

// WriteBackfillRead acknowledges recovery only after the shadow buffer, if
// present, is flushed. Historical pages do not produce auction revisions.
func (s *PollerSink) WriteBackfillRead(ctx context.Context, target marketminute.Target, observedBefore time.Time, bars []marketminute.Bar) error {
	_, err := s.writeRead(ctx, target, observedBefore, bars, "backfill-")
	return err
}

const provisionalBatchPrefix = "backfill-seed-"

// WriteBackfillSeed persists the unproven live page edge, including on an
// incomplete walk. The recovery can finalize just its turnover and batch.
func (s *PollerSink) WriteBackfillSeed(ctx context.Context, target marketminute.Target, observedBefore time.Time, bar marketminute.Bar) error {
	_, err := s.writeRead(ctx, target, observedBefore, []marketminute.Bar{bar}, provisionalBatchPrefix)
	return err
}

func (s *PollerSink) writeRead(ctx context.Context, target marketminute.Target, observedBefore time.Time, bars []marketminute.Bar, batchPrefix string) ([]time.Time, error) {
	if target.Market != "kr" {
		s.mu.Lock()
		s.failed++
		s.mu.Unlock()
		return nil, classify(ErrRefused)
	}
	s.mu.Lock()
	if s.batch == "" {
		// No StartBatch yet: open one without clearing counters.
		s.batch = NewBatchID(BatchPrefixREST, time.Now())
	}
	batch := batchPrefix + s.batch
	backfill := batchPrefix != ""
	s.mu.Unlock()
	dedupeAt := observedBefore
	if backfill {
		dedupeAt = time.Time{}
	}
	provisional := batchPrefix == provisionalBatchPrefix
	fresh := s.unwrittenBars(bars, dedupeAt, provisional)

	var result Result
	var err error
	if len(fresh) != 0 {
		result, err = s.writer.WriteRead(ctx, Read{ObservedBefore: observedBefore, Bars: fresh, Revise: !backfill && target.Venue == VenueKRX, Backfill: backfill}, batch)
	}
	if err == nil && backfill {
		if f, ok := s.writer.(interface{ Flush() error }); ok {
			err = f.Flush()
		}
	}
	if err != nil {
		s.mu.Lock()
		s.failed++
		s.mu.Unlock()
		return nil, classify(err)
	}
	if !backfill || provisional {
		// A refused bar is not marked: it is offered again while it stays
		// on the page.
		s.markWritten(stored(fresh, result.Unstored), provisional)
	}
	s.mu.Lock()
	s.result.Add(result)
	s.mu.Unlock()
	return result.Unstored, nil
}

// stored is bars without the refused ones.
func stored(bars []marketminute.Bar, unstored []time.Time) []marketminute.Bar {
	if len(unstored) == 0 {
		return bars
	}
	return slices.DeleteFunc(slices.Clone(bars), func(bar marketminute.Bar) bool {
		return slices.ContainsFunc(unstored, bar.TimeUTC.Equal)
	})
}

// unwrittenBars suppresses unchanged values after a successful write.
// Every eligible auction reread reaches the writer so its stored receipt
// and revision rules can decide what needs to change.
func (s *PollerSink) unwrittenBars(bars []marketminute.Bar, observedBefore time.Time, provisional bool) []marketminute.Bar {
	window, inWindow := AuctionWindowAt(observedBefore, s.calendar)
	s.mu.Lock()
	defer s.mu.Unlock()
	fresh := make([]marketminute.Bar, 0, len(bars))
	for _, bar := range bars {
		minute := writtenMinuteKey{Symbol: bar.Symbol, Venue: bar.Venue, Minute: bar.TimeUTC}
		previous, seen := s.written[minute]
		if seen && bar.Fingerprint().IsRepeat(previous) && !(inWindow && revisionCandidate(bar, observedBefore, window)) {
			continue
		}
		if provisional {
			minute.Provisional = true
			if previous, seen := s.written[minute]; seen && bar.Fingerprint().IsRepeat(previous) {
				continue
			}
		}
		fresh = append(fresh, bar)
	}
	return fresh
}

func (s *PollerSink) markWritten(bars []marketminute.Bar, provisional bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, bar := range bars {
		minute := writtenMinuteKey{Symbol: bar.Symbol, Venue: bar.Venue, Minute: bar.TimeUTC, Provisional: provisional}
		s.written[minute] = bar.Fingerprint()
	}
}
