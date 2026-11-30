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
	writer Writer

	mu     sync.Mutex
	batch  string
	result Result
	failed int
}

// NewPollerSink wraps writer.
func NewPollerSink(writer Writer) *PollerSink {
	return &PollerSink{writer: writer}
}

// StartBatch opens a new batch for the next poll and clears the counters.
func (s *PollerSink) StartBatch(now time.Time) string {
	s.mu.Lock()
	defer s.mu.Unlock()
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
// this sink feeds research.kr_candles_1m only.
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
	result, err := s.writer.WriteRead(ctx, Read{ObservedBefore: observedBefore, Bars: bars, Revise: target.Venue == VenueKRX}, batch)
	if err != nil {
		s.mu.Lock()
		s.failed++
		s.mu.Unlock()
		return classify(err)
	}
	s.mu.Lock()
	s.result.Add(result)
	s.mu.Unlock()
	return nil
}
