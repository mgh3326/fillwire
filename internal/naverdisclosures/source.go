package naverdisclosures

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/mgh3326/fillwire/internal/eventscheduler"
	"github.com/mgh3326/fillwire/internal/krcandles"
	"github.com/mgh3326/fillwire/internal/kst"
)

const (
	SourceName  = "naver_disclosures"
	Provider    = "naver_disclosure"
	pageSize    = 20
	normalPages = 5
	gapPages    = 25
	pageBudget  = 400
	gapRetry    = time.Hour
	retention   = 30 * 24 * time.Hour
)

type TargetAPI struct {
	URL, Header, Token string
}

func (t TargetAPI) Symbols(ctx context.Context) ([]string, error) {
	set, err := krcandles.FetchTargets(ctx, nil, t.URL, t.Header, t.Token)
	return set.Symbols, err
}

type Event struct {
	Disclosure
	ReceivedAt time.Time
	Raw        map[string]any
}

type Store interface {
	Newest(context.Context, string) (*time.Time, error)
	InsertBatch(context.Context, []Event) (int, error)
}

type Source struct {
	Client  Client
	Targets TargetSource
	Store   Store
	// SaveBaseline journals the old DB watermark before the first insert can change it.
	SaveBaseline func(context.Context, json.RawMessage) error
	Now          func() time.Time
	Interval     time.Duration
}

type gap struct {
	From      time.Time `json:"from"`
	OpenedAt  time.Time `json:"opened_at"`
	LastTryAt time.Time `json:"last_try_at"`
}

type bootstrapReplay struct {
	From             time.Time `json:"from"`
	HistoryTruncated bool      `json:"history_truncated"`
}

type symbolState struct {
	Bootstrap      *bootstrapReplay `json:"bootstrap,omitempty"`
	LastGapErrorAt *time.Time       `json:"last_gap_error_at,omitempty"`
	Head           time.Time        `json:"head"`
	Gap            *gap             `json:"gap"`
	AbsentSince    *time.Time       `json:"absent_since,omitempty"`
}

func (state symbolState) gapDue(now time.Time) bool {
	return state.Gap != nil && now.Sub(state.Gap.LastTryAt) > gapRetry &&
		(state.LastGapErrorAt == nil || now.Sub(*state.LastGapErrorAt) > gapRetry)
}

type cursor struct {
	Symbols  map[string]symbolState `json:"symbols"`
	Deferred []string               `json:"deferred,omitempty"`
	LastPoll Summary                `json:"last_poll"`
}

type Summary struct {
	Pages            int      `json:"pages"`
	Inserted         int      `json:"inserted"`
	OpenGaps         int      `json:"open_gaps"`
	UnresolvedGaps   int      `json:"unresolved_gaps"`
	Deferred         int      `json:"symbols_deferred_by_budget"`
	Errors           int      `json:"symbol_errors"`
	FailedSymbols    []string `json:"failed_symbols,omitempty"`
	HistoryTruncated []string `json:"history_truncated,omitempty"`
	GapUnresolved    []string `json:"gap_unresolved,omitempty"`
}

type outsideWindow struct{ Summary }

func (outsideWindow) SkipReason() string { return "outside_window" }

// IntervalAfterPoll keeps the polling cadence aligned even when a scan takes minutes.
func (s *Source) IntervalAfterPoll() time.Duration {
	interval := s.Interval
	if interval <= 0 {
		interval = 5 * time.Minute
	}
	now := s.now().In(kst.Zone)
	midnight := time.Date(now.Year(), now.Month(), now.Day(), 0, 0, 0, 0, kst.Zone)
	return interval - now.Sub(midnight)%interval
}

func inWindow(now time.Time) bool {
	local := now.In(kst.Zone)
	minute := local.Hour()*60 + local.Minute()
	return local.Weekday() >= time.Monday && local.Weekday() <= time.Friday && minute >= 450 && minute <= 1200
}

func (s *Source) now() time.Time {
	if s.Now != nil {
		return s.Now().UTC()
	}
	return time.Now().UTC()
}

func (s *Source) Poll(ctx context.Context, previous json.RawMessage) (json.RawMessage, any, error) {
	now := s.now()
	cp := cursor{}
	if len(previous) > 0 && json.Unmarshal(previous, &cp) != nil {
		return nil, nil, errors.New("naver_disclosures: invalid cursor")
	}
	if !inWindow(now) {
		return nil, outsideWindow{cp.LastPoll}, nil
	}
	if s.Client == nil || s.Targets == nil || s.Store == nil || s.SaveBaseline == nil {
		return nil, nil, errors.New("naver_disclosures: dependency unavailable")
	}
	symbols, err := s.Targets.Symbols(ctx)
	if err != nil {
		return nil, nil, err
	}
	if cp.Symbols == nil {
		cp.Symbols = make(map[string]symbolState)
	}
	order, returned := cp.orderTargets(symbols, now)
	summary := Summary{}
	var deferred []string
	for i, symbol := range order {
		if ctx.Err() != nil {
			return nil, nil, ctx.Err()
		}
		if summary.Pages == pageBudget {
			deferred = order[i:]
			break
		}
		state, known := cp.Symbols[symbol]
		if !known {
			head, err := s.Store.Newest(ctx, symbol)
			if err != nil {
				summary.FailedSymbols = append(summary.FailedSymbols, symbol)
				continue
			}
			if head != nil {
				state.Head = *head
			}
		}
		result, err := s.scan(ctx, symbol, state, now, &summary.Pages)
		if errors.Is(err, errBudget) {
			deferred = order[i:]
			break
		}
		if err == nil && len(result.events) > 0 {
			if !known || returned[symbol] || (state.Head.IsZero() && state.Gap == nil) {
				bootstrap := state
				if bootstrap.Head.IsZero() && bootstrap.Gap == nil {
					// On replay, recover through the oldest row of the unacknowledged
					// first scan, even if newer pages have arrived since it committed.
					bootstrap.Gap = &gap{From: result.oldest, OpenedAt: now}
					bootstrap.Bootstrap = &bootstrapReplay{From: result.oldest, HistoryTruncated: result.truncated}
				}
				err = s.journalBaseline(ctx, &cp, symbol, bootstrap)
			}
			if err == nil {
				var added int
				added, err = s.Store.InsertBatch(ctx, result.events)
				if err == nil {
					summary.Inserted += added
				}
			}
		}
		if err != nil {
			if state.gapDue(now) {
				// Preserve the event frontier; allow normal scans until the next retry.
				state.LastGapErrorAt = new(s.now())
				cp.Symbols[symbol] = state
			}
			summary.FailedSymbols = append(summary.FailedSymbols, symbol)
			continue
		}
		cp.Symbols[symbol] = result.state
		if result.truncated {
			summary.HistoryTruncated = append(summary.HistoryTruncated, symbol)
		}
		if result.unresolved {
			summary.GapUnresolved = append(summary.GapUnresolved, symbol)
		}
	}
	for _, state := range cp.Symbols {
		if state.Gap != nil {
			summary.OpenGaps++
			if state.Gap.LastTryAt.After(state.Gap.OpenedAt) {
				summary.UnresolvedGaps++
			}
		}
	}
	cp.Deferred = deferred
	summary.Deferred = len(deferred)
	summary.Errors = len(summary.FailedSymbols)
	cp.LastPoll = summary
	next, err := json.Marshal(cp)
	if err == nil && summary.Errors > 0 {
		err = errors.New("naver_disclosures: partial scan failed")
	}
	return next, summary, err
}

func (cp *cursor) orderTargets(symbols []string, now time.Time) ([]string, map[string]bool) {
	targets := make(map[string]bool, len(symbols))
	for _, symbol := range symbols {
		targets[symbol] = true
	}
	returned := make(map[string]bool)
	for symbol, state := range cp.Symbols {
		switch {
		case state.Gap == nil && state.AbsentSince != nil && now.Sub(*state.AbsentSince) >= retention:
			delete(cp.Symbols, symbol)
			continue
		case targets[symbol] && state.AbsentSince != nil:
			// Before inserting for a returning symbol, clear its absence
			// durably so a restart cannot expire the old watermark.
			returned[symbol] = true
			state.AbsentSince = nil
		case targets[symbol]:
			continue
		case state.AbsentSince == nil:
			state.AbsentSince = &now
		}
		cp.Symbols[symbol] = state
	}
	order := make([]string, 0, len(targets))
	for _, list := range [][]string{cp.Deferred, symbols} {
		for _, symbol := range list {
			if targets[symbol] {
				order = append(order, symbol)
				delete(targets, symbol)
			}
		}
	}
	return order, returned
}

func (s *Source) journalBaseline(ctx context.Context, cp *cursor, symbol string, state symbolState) error {
	previous, known := cp.Symbols[symbol]
	cp.Symbols[symbol] = state
	encoded, err := json.Marshal(cp)
	if err == nil {
		err = s.SaveBaseline(ctx, encoded)
	}
	if err != nil {
		if known {
			cp.Symbols[symbol] = previous
		} else {
			delete(cp.Symbols, symbol)
		}
	}
	return err
}

var errBudget = errors.New("naver_disclosures: page budget exhausted")

type scanResult struct {
	state                 symbolState
	oldest                time.Time
	events                []Event
	truncated, unresolved bool
}

func (s *Source) scan(ctx context.Context, symbol string, state symbolState, now time.Time, pages *int) (scanResult, error) {
	frontier, limit := state.Head, normalPages
	retry := state.gapDue(now)
	if retry {
		frontier, limit = state.Gap.From, gapPages
	}
	result := scanResult{state: state}
	stopped := false
	for page := 1; page <= limit && !stopped; page++ {
		if *pages == pageBudget {
			return scanResult{}, errBudget
		}
		(*pages)++
		rows, err := s.Client.Page(ctx, symbol, page)
		if err != nil {
			return scanResult{}, err
		}
		received := s.now()
		stopped = len(rows) < pageSize
		for _, row := range rows {
			d, err := Parse(symbol, row)
			if err != nil {
				return scanResult{}, err
			}
			stopped = stopped || d.ProviderAt.Before(frontier)
			if state.Bootstrap != nil && d.ProviderAt.Before(state.Bootstrap.From) {
				continue
			}
			if d.ProviderAt.After(result.state.Head) {
				result.state.Head = d.ProviderAt
			}
			if result.oldest.IsZero() || d.ProviderAt.Before(result.oldest) {
				result.oldest = d.ProviderAt
			}
			result.events = append(result.events, Event{Disclosure: d, ReceivedAt: received, Raw: row})
		}
	}
	if retry {
		result.state.LastGapErrorAt = nil
	}
	switch {
	case retry && stopped:
		result.state.Gap = nil
		result.state.Bootstrap = nil
		if state.Bootstrap != nil {
			result.truncated = state.Bootstrap.HistoryTruncated
		}
	case retry:
		updated := *state.Gap
		updated.LastTryAt = s.now()
		result.state.Gap, result.unresolved = &updated, true
	case !stopped && frontier.IsZero() && state.Gap == nil:
		result.truncated = true
	case !stopped && state.Gap == nil:
		result.state.Gap = &gap{From: frontier, OpenedAt: now, LastTryAt: now}
	}
	return result, nil
}

// AcquireCycle fences market event writes for the scheduler's entire cycle.
func (s *Source) AcquireCycle(ctx context.Context, source string) (context.Context, func(), error) {
	store, ok := s.Store.(interface {
		AcquireCycle(context.Context, string) (context.Context, func(), error)
	})
	if !ok {
		return ctx, nil, errors.New("naver_disclosures: writer lease unavailable")
	}
	return store.AcquireCycle(ctx, source)
}

var _ eventscheduler.Source = (*Source)(nil)
