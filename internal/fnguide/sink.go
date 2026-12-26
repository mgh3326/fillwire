package fnguide

import (
	"context"
	"fmt"
	"time"

	"github.com/mgh3326/fillwire/internal/ctxwait"
)

const (
	WriteRetries                 = 2
	ConsecutiveWriteFailureLimit = 5
	DefaultWriteBackoff          = 500 * time.Millisecond
)

type PageWriter interface {
	WritePage(context.Context, ParsedPage) (WriteOutcome, error)
}

type WriteRecord struct {
	Symbol              string `json:"symbol"`
	Page                string `json:"page"`
	Inserted            bool   `json:"inserted"`
	StatementRows       int    `json:"statement_rows_written"`
	StatementsUnchanged int    `json:"statements_unchanged"`
	EstimateRows        int    `json:"estimate_rows_written"`
	ReportRows          int    `json:"report_rows_written"`
	Attempts            int    `json:"attempts"`
}

type WriteErrorRecord struct {
	Symbol   string `json:"symbol"`
	Page     string `json:"page"`
	Kind     string `json:"kind"`
	Attempts int    `json:"attempts"`
}

type RetryingSink struct {
	Writer       PageWriter
	Written      []WriteRecord
	WriteErrors  []WriteErrorRecord
	Retries      int
	FailureLimit int
	Backoff      time.Duration
	Sleep        func(context.Context, time.Duration) error

	consecutiveFailures int
}

func NewRetryingSink(writer PageWriter) *RetryingSink {
	return &RetryingSink{Writer: writer, Retries: WriteRetries, FailureLimit: ConsecutiveWriteFailureLimit, Backoff: DefaultWriteBackoff, Sleep: ctxwait.Sleep}
}

func (s *RetryingSink) Sink(ctx context.Context, parsed ParsedPage) error {
	if s.Writer == nil {
		s.recordError(parsed, "writer_unavailable", 0)
		return &SinkAborted{Reason: "consecutive_write_failures"}
	}
	if s.FailureLimit == 0 {
		s.FailureLimit = ConsecutiveWriteFailureLimit
	}
	if s.Backoff == 0 {
		s.Backoff = DefaultWriteBackoff
	}
	if s.Sleep == nil {
		s.Sleep = ctxwait.Sleep
	}
	for attempt := 1; ; attempt++ {
		outcome, err := s.Writer.WritePage(ctx, parsed)
		if err == nil {
			s.consecutiveFailures = 0
			s.Written = append(s.Written, WriteRecord{
				Symbol: parsed.Symbol, Page: parsed.Page, Inserted: outcome.Inserted,
				StatementRows: outcome.StatementRows, StatementsUnchanged: outcome.StatementsUnchanged,
				EstimateRows: outcome.EstimateRows, ReportRows: outcome.ReportRows, Attempts: attempt,
			})
			return nil
		}
		if IsTransientWriteError(err) && attempt <= s.Retries {
			if sleepErr := s.Sleep(ctx, time.Duration(attempt)*s.Backoff); sleepErr != nil {
				s.recordError(parsed, errorClass(sleepErr), attempt)
				return s.afterFailure()
			}
			continue
		}
		s.recordError(parsed, errorClass(err), attempt)
		return s.afterFailure()
	}
}

func (s *RetryingSink) recordError(parsed ParsedPage, kind string, attempts int) {
	s.WriteErrors = append(s.WriteErrors, WriteErrorRecord{Symbol: parsed.Symbol, Page: parsed.Page, Kind: kind, Attempts: attempts})
	s.consecutiveFailures++
}

func (s *RetryingSink) afterFailure() error {
	if s.consecutiveFailures >= s.FailureLimit {
		return &SinkAborted{Reason: "consecutive_write_failures"}
	}
	return nil
}

func errorClass(err error) string {
	if err == nil {
		return ""
	}
	return fmt.Sprintf("%T", err)
}
