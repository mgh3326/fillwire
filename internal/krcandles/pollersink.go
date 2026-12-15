package krcandles

import (
	"context"
	"errors"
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
	written map[writtenMinuteKey]writtenMinuteState
}

type writtenMinuteKey struct {
	Symbol string
	Venue  string
	Minute time.Time
}

type writtenBarFingerprint struct {
	Open, High, Low, Close string
	Volume, Value          string
	ValueNull              bool
	Source, Segment        string
}

type writtenMinuteState struct {
	hasLive             bool
	liveFingerprint     writtenBarFingerprint
	hasBackfill         bool
	backfillFingerprint writtenBarFingerprint
	// revisionDone means one successful writer call already gave this minute's
	// auction-revision path its chance. Ordinary dedupe may not suppress an
	// eligible reread before that point: an unchanged corrected value first
	// seen before the revision window still has to reach revisionSQL inside it.
	revisionDone bool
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
	return &PollerSink{writer: writer, calendar: calendar, written: make(map[writtenMinuteKey]writtenMinuteState)}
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
	return s.result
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
	if target.Market != "kr" {
		s.mu.Lock()
		s.failed++
		s.mu.Unlock()
		return classify(ErrRefused)
	}
	s.mu.Lock()
	if s.batch == "" {
		// No StartBatch yet: open one without clearing counters.
		s.batch = NewBatchID(BatchPrefixREST, time.Now())
	}
	batch := s.batch
	s.mu.Unlock()
	backfill := false
	for _, bar := range bars {
		backfill = backfill || bar.Backfill
	}
	if backfill {
		// A recovered minute is evidence of a late backfill, not of the live
		// first receipt. Keep it in the non-receipt batch class the hk 8715
		// conflict rule can replace once. A mixed read uses the weaker class
		// rather than letting one recovered row look like genuine live evidence.
		batch += "-backfill"
	}
	fresh := s.unwrittenBars(bars, observedBefore)
	if len(fresh) == 0 {
		return nil
	}
	result, err := s.writer.WriteRead(ctx, Read{ObservedBefore: observedBefore, Bars: fresh, Revise: target.Venue == VenueKRX}, batch)
	if err != nil {
		s.mu.Lock()
		s.failed++
		s.mu.Unlock()
		return classify(err)
	}
	s.markWritten(fresh, observedBefore)
	s.mu.Lock()
	s.result.Add(result)
	s.mu.Unlock()
	return nil
}

// unwrittenBars drops a minute whose latest value this process has already
// written with the same provenance. A live row may follow the same values
// first written by a promotion backfill once: its batch id is stronger receipt
// evidence. The reverse order is not written, because live evidence already
// covers the minute. A changed value is written once even when it returns to a
// value written before the current one. An unchanged live reread is still
// forwarded when it is the first eligible auction-revision read.
func (s *PollerSink) unwrittenBars(bars []marketminute.Bar, observedBefore time.Time) []marketminute.Bar {
	s.mu.Lock()
	defer s.mu.Unlock()
	fresh := make([]marketminute.Bar, 0, len(bars))
	for _, bar := range bars {
		minute := writtenMinuteKey{Symbol: bar.Symbol, Venue: bar.Venue, Minute: bar.TimeUTC}
		fingerprint := fingerprintWrittenBar(bar)
		state := s.written[minute]
		if bar.Backfill {
			liveSame := state.hasLive && state.liveFingerprint == fingerprint
			backfillSame := state.hasBackfill && state.backfillFingerprint == fingerprint
			if liveSame || backfillSame {
				continue
			}
		} else if state.hasLive && state.liveFingerprint == fingerprint && !s.revisionDue(bar, observedBefore, state) {
			continue
		}
		fresh = append(fresh, bar)
	}
	return fresh
}

// revisionDue reports whether a successful write of this live bar has not yet
// had a chance to run the KRX auction revision path inside its window.
func (s *PollerSink) revisionDue(bar marketminute.Bar, observedBefore time.Time, state writtenMinuteState) bool {
	if state.revisionDone || bar.Backfill || s.calendar == nil {
		return false
	}
	window, ok := AuctionWindowAt(observedBefore, s.calendar)
	return ok && revisionCandidate(bar, observedBefore, window)
}

func (s *PollerSink) markWritten(bars []marketminute.Bar, observedBefore time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, bar := range bars {
		minute := writtenMinuteKey{Symbol: bar.Symbol, Venue: bar.Venue, Minute: bar.TimeUTC}
		fingerprint := fingerprintWrittenBar(bar)
		state := s.written[minute]
		if !bar.Backfill && s.calendar != nil {
			if window, ok := AuctionWindowAt(observedBefore, s.calendar); ok && revisionCandidate(bar, observedBefore, window) {
				// The write committed, so every already-present candidate in this
				// read either ran revisionSQL or proved no revision was needed.
				state.revisionDone = true
			}
		}
		if bar.Backfill {
			state.hasBackfill = true
			state.backfillFingerprint = fingerprint
		} else {
			state.hasLive = true
			state.liveFingerprint = fingerprint
		}
		s.written[minute] = state
	}
}

func fingerprintWrittenBar(bar marketminute.Bar) writtenBarFingerprint {
	var value string
	if bar.Value != nil {
		value = *bar.Value
	}
	return writtenBarFingerprint{
		Open: bar.Open, High: bar.High, Low: bar.Low, Close: bar.Close,
		Volume: bar.Volume, Value: value, ValueNull: bar.Value == nil,
		Source: bar.Source, Segment: bar.SessionSegment,
	}
}
