package fnguide

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/mgh3326/fillwire/internal/eventscheduler"
	"github.com/mgh3326/fillwire/internal/kst"
)

const (
	maxFailureSamples = 20
	// RecoveryWindow leaves the weekday slot recoverable for the same duration
	// as the adjacent paced-universe investor-flow collector.
	RecoveryWindow = 6 * time.Hour
)

func CheckpointName(write bool) string {
	if write {
		return SourceName + "_write"
	}
	return SourceName + "_dry_run"
}

type UniverseLoader interface {
	LoadUniverse(context.Context, int) ([]string, int, error)
}

type ScheduledPageWriter interface {
	PageWriter
	LoadCompletedPages(context.Context, time.Time) (map[PageKey]struct{}, error)
}

type Source struct {
	Store       UniverseLoader
	Fetcher     Fetcher
	Writer      ScheduledPageWriter
	Write       bool
	Pages       []string
	Limit       int
	PageTimeout time.Duration
	Now         func() time.Time
}

func (*Source) RecoveryWindow() time.Duration { return RecoveryWindow }

func (*Source) NextPoll(after time.Time) time.Time {
	local := after.In(kst.Zone)
	for offset := 0; offset < 10; offset++ {
		day := time.Date(local.Year(), local.Month(), local.Day()+offset, 0, 0, 0, 0, kst.Zone)
		if day.Weekday() == time.Saturday || day.Weekday() == time.Sunday {
			continue
		}
		slot := time.Date(day.Year(), day.Month(), day.Day(), 16, 40, 0, 0, kst.Zone)
		if slot.After(after) {
			return slot
		}
	}
	return after.Add(24 * time.Hour)
}

type Summary struct {
	Slot                       time.Time          `json:"slot"`
	ObservedDate               string             `json:"observed_date"`
	Mode                       string             `json:"mode"`
	Universe                   string             `json:"universe"`
	UniverseExcludedNonNumeric int                `json:"universe_excluded_non_numeric"`
	Symbols                    int                `json:"symbols"`
	PagesRequested             []string           `json:"pages_requested"`
	ParsedPages                int                `json:"parsed_pages"`
	ParsedStatus               map[string]int     `json:"parsed_status"`
	FailureCount               int                `json:"failure_count"`
	Failures                   []PageFailure      `json:"failures,omitempty"`
	Aborted                    string             `json:"aborted,omitempty"`
	WrittenPages               int                `json:"written_pages"`
	ExistingDailyKeys          int                `json:"existing_daily_keys"`
	StatementRows              int                `json:"statement_rows_written"`
	StatementsUnchanged        int                `json:"statements_unchanged"`
	EstimateRows               int                `json:"estimate_rows_written"`
	ReportRows                 int                `json:"report_rows_written"`
	WriteErrors                []WriteErrorRecord `json:"write_errors,omitempty"`
}

type sourceError struct {
	code string
}

func (e sourceError) Error() string { return "fnguide: " + e.code }
func (e sourceError) Code() string  { return e.code }

func (s *Source) Poll(ctx context.Context, _ json.RawMessage) (json.RawMessage, any, error) {
	slot, ok := eventscheduler.ScheduledSlot(ctx)
	if !ok {
		return nil, nil, errors.New("fnguide: scheduled slot missing")
	}
	if s.Store == nil || s.Fetcher == nil {
		return nil, nil, errors.New("fnguide: source unavailable")
	}
	pages := s.Pages
	if len(pages) == 0 {
		pages = append([]string(nil), Pages...)
	}
	validated, err := ValidatePages(pages)
	if err != nil {
		return nil, nil, err
	}
	if s.Write && s.Writer == nil {
		return nil, nil, errors.New("fnguide: writer unavailable")
	}
	symbols, excluded, err := s.Store.LoadUniverse(ctx, s.Limit)
	if err != nil {
		return nil, nil, errors.New("fnguide: universe read failed")
	}
	now := time.Now
	if s.Now != nil {
		now = s.Now
	}
	kstNow := now().In(kst.Zone)
	observed := CivilDate(kstNow.Year(), kstNow.Month(), kstNow.Day())
	pageTimeout := s.PageTimeout
	if pageTimeout == 0 {
		pageTimeout = DefaultPageTimeout
	}
	var sink *RetryingSink
	var pageSink PageSink
	mode := "dry-run"
	var completed map[PageKey]struct{}
	if s.Write {
		mode = "write"
		completed, err = s.Writer.LoadCompletedPages(ctx, observed)
		if err != nil {
			return nil, nil, sourceError{code: "completed_pages_read_failed"}
		}
		sink = NewRetryingSink(s.Writer)
		pageSink = sink.Sink
	}
	collected, err := collectPages(ctx, s.Fetcher, symbols, validated, observed, pageSink, pageTimeout, MaxConcurrency, completed)
	if err != nil {
		return nil, nil, err
	}
	summary := summarizeCollection(slot, observed, mode, len(symbols), excluded, validated, collected, sink)
	if collected.Aborted != "" || (sink != nil && len(sink.WriteErrors) > 0) {
		return nil, summary, sourceError{code: "collection_write_failed"}
	}
	if len(collected.Summaries) == 0 && collected.existingDailyKeys == 0 {
		return nil, summary, sourceError{code: "nothing_parsed"}
	}
	if s.Write && len(collected.Failures) > 0 {
		return nil, summary, sourceError{code: "collection_incomplete"}
	}
	return nil, summary, nil
}

func summarizeCollection(slot, observed time.Time, mode string, symbols, excluded int, pages []string, collected CollectResult, sink *RetryingSink) Summary {
	summary := Summary{
		Slot: slot.UTC(), ObservedDate: observed.Format(time.DateOnly), Mode: mode, Universe: "kr_symbol_universe",
		UniverseExcludedNonNumeric: excluded, Symbols: symbols, PagesRequested: append([]string(nil), pages...),
		ParsedPages: len(collected.Summaries), ParsedStatus: map[string]int{}, FailureCount: len(collected.Failures), Aborted: collected.Aborted,
		ExistingDailyKeys: collected.existingDailyKeys,
	}
	for _, parsed := range collected.Summaries {
		summary.ParsedStatus[parsed.Status]++
	}
	for index, failure := range collected.Failures {
		if index >= maxFailureSamples {
			break
		}
		summary.Failures = append(summary.Failures, failure)
	}
	if sink != nil {
		summary.WrittenPages = len(sink.Written)
		summary.WriteErrors = append([]WriteErrorRecord(nil), sink.WriteErrors...)
		for _, written := range sink.Written {
			if !written.Inserted {
				summary.ExistingDailyKeys++
			}
			summary.StatementRows += written.StatementRows
			summary.StatementsUnchanged += written.StatementsUnchanged
			summary.EstimateRows += written.EstimateRows
			summary.ReportRows += written.ReportRows
		}
	}
	return summary
}
