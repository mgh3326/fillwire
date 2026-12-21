package fnguide

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
)

type fakeWriter struct {
	outcomes []WriteOutcome
	errs     []error
	calls    int
}

func (w *fakeWriter) WritePage(context.Context, ParsedPage) (WriteOutcome, error) {
	index := w.calls
	w.calls++
	var outcome WriteOutcome
	if index < len(w.outcomes) {
		outcome = w.outcomes[index]
	}
	if index < len(w.errs) {
		return outcome, w.errs[index]
	}
	return outcome, nil
}

func TestRetryingSinkRetriesTransientWriteOncePerTransaction(t *testing.T) {
	writer := &fakeWriter{
		outcomes: []WriteOutcome{{}, {}, {Inserted: true, EstimateRows: 15}},
		errs: []error{
			&pgconn.PgError{Code: "40001"},
			&pgconn.PgError{Code: "40P01"},
			nil,
		},
	}
	sink := NewRetryingSink(writer)
	sink.Sleep = func(context.Context, time.Duration) error { return nil }
	parsed := ParsedPage{Symbol: "724900", Page: "Consensus"}
	if err := sink.Sink(context.Background(), parsed); err != nil {
		t.Fatal(err)
	}
	if writer.calls != 3 || len(sink.Written) != 1 || sink.Written[0].Attempts != 3 || !sink.Written[0].Inserted {
		t.Fatalf("calls=%d written=%#v errors=%#v", writer.calls, sink.Written, sink.WriteErrors)
	}
	if len(sink.WriteErrors) != 0 {
		t.Fatalf("transient retries recorded as final errors: %#v", sink.WriteErrors)
	}
}

func TestRetryingSinkDoesNotRetryIntegrityFailure(t *testing.T) {
	writer := &fakeWriter{errs: []error{&pgconn.PgError{Code: "23505"}}}
	sink := NewRetryingSink(writer)
	sink.Sleep = func(context.Context, time.Duration) error { return nil }
	if err := sink.Sink(context.Background(), ParsedPage{Symbol: "724900", Page: "Consensus"}); err != nil {
		t.Fatal(err)
	}
	if writer.calls != 1 || len(sink.WriteErrors) != 1 || sink.WriteErrors[0].Attempts != 1 {
		t.Fatalf("calls=%d errors=%#v", writer.calls, sink.WriteErrors)
	}
}

func TestRetryingSinkAbortsAfterFiveConsecutiveFailures(t *testing.T) {
	writer := &fakeWriter{errs: []error{
		errors.New("constraint"), errors.New("constraint"), errors.New("constraint"), errors.New("constraint"), errors.New("constraint"),
	}}
	sink := NewRetryingSink(writer)
	parsed := ParsedPage{Symbol: "724900", Page: "Consensus"}
	for index := 0; index < 4; index++ {
		if err := sink.Sink(context.Background(), parsed); err != nil {
			t.Fatalf("failure %d aborted early: %v", index+1, err)
		}
	}
	err := sink.Sink(context.Background(), parsed)
	if err == nil || err.Error() != "consecutive_write_failures" {
		t.Fatalf("abort err=%v", err)
	}
	if len(sink.WriteErrors) != 5 {
		t.Fatalf("errors=%#v", sink.WriteErrors)
	}
}

func (*fakeWriter) LoadCompletedPages(context.Context, time.Time) (map[PageKey]struct{}, error) {
	return nil, nil
}
