package fnguide

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"
)

const (
	MaxConsecutiveNetworkFailures = 5
	DefaultPageTimeout            = 60 * time.Second
)

type PageKey struct {
	Symbol string
	Page   string
}

type Fetcher interface {
	FetchPage(context.Context, string, string) (FetchResult, error)
}

type PageSink func(context.Context, ParsedPage) error

type SinkAborted struct{ Reason string }

func (e *SinkAborted) Error() string { return e.Reason }

type PageFailure struct {
	Symbol     string `json:"symbol"`
	Page       string `json:"page"`
	Kind       string `json:"kind"`
	HTTPStatus int    `json:"http_status,omitempty"`
	ErrorClass string `json:"error_class,omitempty"`
}

type PageSummary struct {
	Symbol           string         `json:"symbol"`
	Page             string         `json:"page"`
	CompanyName      *string        `json:"company_name"`
	Status           string         `json:"status"`
	Reason           *string        `json:"reason"`
	StatementFacts   int            `json:"statement_facts"`
	EstimateFacts    int            `json:"estimate_facts"`
	ReportRows       int            `json:"report_rows"`
	SkippedItems     int            `json:"skipped_items"`
	UnparsedBlocks   int            `json:"unparsed_blocks"`
	DuplicateKeys    int            `json:"duplicate_keys"`
	DerivedSkipped   int            `json:"derived_skipped"`
	UnplacedSkipped  int            `json:"unplaced_skipped"`
	UnmappedSections map[string]int `json:"unmapped_sections"`
}

type CollectResult struct {
	Summaries         []PageSummary `json:"parsed"`
	Failures          []PageFailure `json:"failures"`
	Aborted           string        `json:"aborted,omitempty"`
	existingDailyKeys int
}

func SummarizePage(parsed ParsedPage) PageSummary {
	return PageSummary{
		Symbol: parsed.Symbol, Page: parsed.Page, CompanyName: parsed.CompanyName,
		Status: parsed.Status, Reason: parsed.Reason, StatementFacts: len(parsed.Statements),
		EstimateFacts: len(parsed.Estimates), ReportRows: parsed.ReportCount(), SkippedItems: parsed.SkippedItems,
		UnparsedBlocks: parsed.UnparsedBlocks, DuplicateKeys: parsed.DuplicateKeys, DerivedSkipped: parsed.DerivedSkipped,
		UnplacedSkipped: parsed.UnplacedSkipped, UnmappedSections: parsed.UnmappedSections,
	}
}

func ValidatePages(pages []string) ([]string, error) {
	seen := map[string]bool{}
	var chosen []string
	for _, raw := range pages {
		page := stringsTrimSpace(raw)
		if page == "" || seen[page] {
			continue
		}
		seen[page] = true
		chosen = append(chosen, page)
	}
	if len(chosen) == 0 {
		return nil, errors.New("at least one page is required")
	}
	for _, page := range chosen {
		if !validPage(page) {
			return nil, fmt.Errorf("unsupported page: %s", page)
		}
	}
	return chosen, nil
}

func stringsTrimSpace(text string) string { return strings.TrimSpace(text) }

func collectOne(ctx context.Context, client Fetcher, symbol, page string, observedDate time.Time, pageTimeout time.Duration) (ParsedPage, *PageFailure) {
	pageCtx, cancel := context.WithTimeout(ctx, pageTimeout)
	fetched, err := client.FetchPage(pageCtx, page, symbol)
	cancel()
	if err != nil {
		failure := &PageFailure{Symbol: symbol, Page: page, Kind: "unexpected", ErrorClass: fmt.Sprintf("%T", err)}
		var fetchErr *FetchError
		if errors.As(err, &fetchErr) {
			failure.Kind = fetchErr.Kind
			failure.HTTPStatus = fetchErr.Status
			failure.ErrorClass = "FetchError"
		} else if errors.Is(err, context.DeadlineExceeded) {
			failure.Kind = "timeout"
			failure.ErrorClass = "DeadlineExceeded"
		}
		return ParsedPage{}, failure
	}
	parsed, err := ParsePage(fetched.Text, symbol, page, observedDate, fetched.FetchedAt, fetched.URL)
	if err == nil {
		return parsed, nil
	}
	failure := &PageFailure{Symbol: symbol, Page: page, Kind: "parse_error", ErrorClass: fmt.Sprintf("%T", err)}
	var rejected *PageRejected
	if errors.As(err, &rejected) {
		failure.Kind = rejected.Kind
		failure.ErrorClass = "PageRejected"
	}
	return ParsedPage{}, failure
}

type collectCompletion struct {
	worker  int
	parsed  ParsedPage
	failure *PageFailure
	done    bool
}

func CollectPages(ctx context.Context, client Fetcher, symbols []string, pages []string, observedDate time.Time, onParsed PageSink, pageTimeout time.Duration, maxInFlight int) (CollectResult, error) {
	return collectPages(ctx, client, symbols, pages, observedDate, onParsed, pageTimeout, maxInFlight, nil)
}

func collectPages(ctx context.Context, client Fetcher, symbols, pages []string, observedDate time.Time, onParsed PageSink, pageTimeout time.Duration, maxInFlight int, completed map[PageKey]struct{}) (CollectResult, error) {
	if pageTimeout <= 0 {
		return CollectResult{}, errors.New("page_timeout must be finite and > 0")
	}
	if maxInFlight < 1 || maxInFlight > MaxConcurrency {
		return CollectResult{}, fmt.Errorf("max_in_flight must be between 1 and %d", MaxConcurrency)
	}
	validated, err := ValidatePages(pages)
	if err != nil {
		return CollectResult{}, err
	}
	var result CollectResult
	pending := make([]PageKey, 0, len(symbols)*len(validated))
	for _, symbol := range symbols {
		for _, page := range validated {
			key := PageKey{Symbol: symbol, Page: page}
			if _, ok := completed[key]; ok {
				result.existingDailyKeys++
				continue
			}
			pending = append(pending, key)
		}
	}
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	completions := make(chan collectCompletion, maxInFlight)
	acknowledgements := make([]chan struct{}, maxInFlight)
	for index := range acknowledgements {
		acknowledgements[index] = make(chan struct{}, 1)
	}
	var workMu sync.Mutex
	workIndex := 0
	nextWork := func() (PageKey, bool) {
		workMu.Lock()
		defer workMu.Unlock()
		if workIndex >= len(pending) {
			return PageKey{}, false
		}
		key := pending[workIndex]
		workIndex++
		return key, true
	}
	var workers sync.WaitGroup
	for workerID := 0; workerID < maxInFlight; workerID++ {
		workers.Add(1)
		go func(workerID int) {
			defer workers.Done()
			for {
				key, ok := nextWork()
				if !ok {
					select {
					case completions <- collectCompletion{worker: workerID, done: true}:
					case <-runCtx.Done():
					}
					return
				}
				parsed, failure := collectOne(runCtx, client, key.Symbol, key.Page, observedDate, pageTimeout)
				select {
				case completions <- collectCompletion{worker: workerID, parsed: parsed, failure: failure}:
				case <-runCtx.Done():
					return
				}
				select {
				case <-acknowledgements[workerID]:
				case <-runCtx.Done():
					return
				}
			}
		}(workerID)
	}
	consecutiveNetworkFailures := 0
	workersDone := 0
	for workersDone < maxInFlight && result.Aborted == "" {
		var completion collectCompletion
		select {
		case completion = <-completions:
		case <-ctx.Done():
			cancel()
			workers.Wait()
			close(completions)
			return result, ctx.Err()
		}
		if completion.done {
			workersDone++
			continue
		}
		if completion.failure != nil {
			result.Failures = append(result.Failures, *completion.failure)
			if completion.failure.Kind == "transport" || completion.failure.Kind == "timeout" {
				consecutiveNetworkFailures++
				if consecutiveNetworkFailures >= MaxConsecutiveNetworkFailures {
					result.Aborted = "consecutive_network_failures"
				}
			} else {
				consecutiveNetworkFailures = 0
			}
		} else {
			consecutiveNetworkFailures = 0
			result.Summaries = append(result.Summaries, SummarizePage(completion.parsed))
			if onParsed != nil {
				if err := onParsed(ctx, completion.parsed); err != nil {
					var aborted *SinkAborted
					if errors.As(err, &aborted) {
						result.Aborted = aborted.Reason
					} else {
						result.Aborted = "sink_error"
					}
				}
			}
		}
		if result.Aborted == "" {
			acknowledgements[completion.worker] <- struct{}{}
		}
	}
	cancel()
	workers.Wait()
	close(completions)
	if err := ctx.Err(); err != nil {
		return result, err
	}
	return result, nil
}
