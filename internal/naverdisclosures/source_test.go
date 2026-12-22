package naverdisclosures

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"testing"
	"time"
)

type targetList []string

func (t targetList) Symbols(context.Context) ([]string, error) { return t, nil }

type pageFunc func(string, int) ([]map[string]any, error)

func (f pageFunc) Page(_ context.Context, symbol string, page int) ([]map[string]any, error) {
	return f(symbol, page)
}

type memoryStore struct {
	head  *time.Time
	reads int
	rows  map[string]Event
	fault string
}

func (s *memoryStore) Newest(_ context.Context, symbol string) (*time.Time, error) {
	s.reads++
	head := s.head
	for _, row := range s.rows {
		if row.Symbol == symbol && (head == nil || row.ProviderAt.After(*head)) {
			head = &row.ProviderAt
		}
	}
	return head, nil
}

func (s *memoryStore) InsertBatch(_ context.Context, events []Event) (int, error) {
	if events[0].Symbol == s.fault {
		return 0, errors.New("store failed")
	}
	added := 0
	for _, event := range events {
		if _, exists := s.rows[event.ID]; !exists {
			s.rows[event.ID] = event
			added++
		}
	}
	return added, nil
}

var monday = time.Date(2026, 12, 21, 0, 0, 0, 0, time.UTC)

func fixtureSource() (*Source, *memoryStore, *time.Time, *json.RawMessage) {
	now := monday
	store := &memoryStore{rows: make(map[string]Event)}
	var durable json.RawMessage
	source := &Source{
		Targets: targetList{"005930"}, Store: store, Now: func() time.Time { return now },
		SaveBaseline: func(_ context.Context, next json.RawMessage) error {
			durable = next
			return nil
		},
	}
	return source, store, &now, &durable
}

func disclosurePage(symbol string, page, count int, first time.Time) []map[string]any {
	rows := make([]map[string]any, 0, pageSize)
	for i := (page - 1) * pageSize; i < min(page*pageSize, count); i++ {
		rows = append(rows, map[string]any{
			"disclosureId": fmt.Sprintf("%s/%d", symbol, i),
			"title":        "공시",
			"datetime":     first.Add(-time.Duration(i) * time.Second).Format(time.RFC3339),
		})
	}
	return rows
}

func poll(t *testing.T, s *Source, previous json.RawMessage) (json.RawMessage, cursor, Summary) {
	t.Helper()
	next, status, err := s.Poll(t.Context(), previous)
	if err != nil {
		t.Fatal(err)
	}
	return next, decodeCursor(t, next), status.(Summary)
}

func decodeCursor(t *testing.T, raw json.RawMessage) cursor {
	t.Helper()
	var cp cursor
	if err := json.Unmarshal(raw, &cp); err != nil {
		t.Fatal(err)
	}
	return cp
}

func TestBootstrapWithoutStoredRowsReportsTruncation(t *testing.T) {
	source, store, _, _ := fixtureSource()
	source.Client = pageFunc(func(symbol string, page int) ([]map[string]any, error) {
		return disclosurePage(symbol, page, 140, monday), nil
	})
	next, cp, summary := poll(t, source, nil)
	state := cp.Symbols["005930"]
	if store.reads != 1 || len(store.rows) != 100 || summary.Pages != 5 ||
		!state.Head.Equal(monday) || state.Gap != nil || !reflect.DeepEqual(summary.HistoryTruncated, []string{"005930"}) {
		t.Fatalf("bootstrap state=%+v summary=%+v DB reads=%d rows=%d", state, summary, store.reads, len(store.rows))
	}
	source.Client = pageFunc(func(symbol string, page int) ([]map[string]any, error) {
		return disclosurePage(symbol, page, 1, monday), nil
	})
	_, _, summary = poll(t, source, next)
	if store.reads != 1 || summary.Pages != 1 || len(summary.HistoryTruncated) != 0 {
		t.Fatalf("second poll summary=%+v DB reads=%d", summary, store.reads)
	}
}

func TestNormalPollStopsOnlyStrictlyOlderOrShort(t *testing.T) {
	for _, tc := range []struct {
		name  string
		count int
		head  time.Time
		pages int
	}{
		{"equal boundary on full page", 80, monday.Add(-19 * time.Second), 2},
		{"older row on full page", 80, monday.Add(-18 * time.Second), 1},
		{"short page without older row", 19, monday.Add(-time.Minute), 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			source, store, _, _ := fixtureSource()
			source.Client = pageFunc(func(symbol string, page int) ([]map[string]any, error) {
				return disclosurePage(symbol, page, tc.count, monday), nil
			})
			previous, err := json.Marshal(cursor{Symbols: map[string]symbolState{"005930": {Head: tc.head}}})
			if err != nil {
				t.Fatal(err)
			}
			_, cp, summary := poll(t, source, previous)
			state := cp.Symbols["005930"]
			if state.Gap != nil || !state.Head.Equal(monday) || summary.Pages != tc.pages ||
				len(store.rows) != min(tc.count, tc.pages*pageSize) || store.reads != 0 {
				t.Fatalf("state=%+v summary=%+v rows=%d DB reads=%d", state, summary, len(store.rows), store.reads)
			}
		})
	}
}

func TestSevenPageBacklogAndCrashBeforeCursorSave(t *testing.T) {
	source, store, now, durable := fixtureSource()
	store.head = new(monday.Add(-140 * time.Second))
	source.Client = pageFunc(func(symbol string, page int) ([]map[string]any, error) {
		return disclosurePage(symbol, page, 142, monday), nil
	})
	_, cp, summary := poll(t, source, nil)
	g := cp.Symbols["005930"].Gap
	if summary.Pages != 5 || summary.Inserted != 100 || g == nil || !g.From.Equal(*store.head) {
		t.Fatalf("initial gap=%+v summary=%+v", g, summary)
	}
	first := store.rows["005930/0"]
	// Simulate a new process loading the last saved baseline, not the lost Poll return.
	*now = now.Add(5 * time.Minute)
	restarted := *source
	next, cp, summary := poll(t, &restarted, *durable)
	g = cp.Symbols["005930"].Gap
	if store.reads != 1 || g == nil || !g.From.Equal(*store.head) || summary.Inserted != 0 {
		t.Fatalf("replay gap=%+v summary=%+v DB reads=%d", g, summary, store.reads)
	}

	*now = now.Add(time.Hour)
	next, cp, summary = poll(t, &restarted, next)
	if summary.Pages != 1 || cp.Symbols["005930"].Gap == nil {
		t.Fatalf("gap retried at exactly 60m: summary=%+v", summary)
	}
	*now = now.Add(time.Minute)
	_, cp, summary = poll(t, &restarted, next)
	if summary.Pages != 8 || summary.Inserted != 42 || len(store.rows) != 142 || summary.OpenGaps != 0 || cp.Symbols["005930"].Gap != nil {
		t.Fatalf("recovery state=%+v summary=%+v rows=%d", cp.Symbols["005930"], summary, len(store.rows))
	}
	if !reflect.DeepEqual(first, store.rows["005930/0"]) {
		t.Fatal("replay changed first stored row")
	}
	// Also discard the recovery checkpoint after its rows committed.
	_, cp, summary = poll(t, &restarted, next)
	if summary.Inserted != 0 || cp.Symbols["005930"].Gap != nil || len(store.rows) != 142 {
		t.Fatalf("recovery replay summary=%+v rows=%d", summary, len(store.rows))
	}
}

func TestUnresolvedGapKeepsOldBoundary(t *testing.T) {
	source, _, now, _ := fixtureSource()
	g := &gap{From: monday.Add(-24 * time.Hour), OpenedAt: monday.Add(-2 * time.Hour), LastTryAt: monday.Add(-2 * time.Hour)}
	original := cursor{Symbols: map[string]symbolState{"005930": {Head: monday.Add(-time.Hour), Gap: g}}}
	previous, err := json.Marshal(original)
	if err != nil {
		t.Fatal(err)
	}
	source.Client = pageFunc(func(symbol string, page int) ([]map[string]any, error) {
		return disclosurePage(symbol, page, 520, monday), nil
	})
	next, cp, summary := poll(t, source, previous)
	updated := cp.Symbols["005930"].Gap
	if updated == nil || !updated.From.Equal(g.From) || !updated.OpenedAt.Equal(g.OpenedAt) ||
		!updated.LastTryAt.Equal(*now) || summary.OpenGaps != 1 || summary.UnresolvedGaps != 1 ||
		summary.Pages != 25 || !reflect.DeepEqual(summary.GapUnresolved, []string{"005930"}) {
		t.Fatalf("gap=%+v summary=%+v", updated, summary)
	}
	_, cp, summary = poll(t, source, next)
	if summary.Pages != 1 || summary.UnresolvedGaps != 1 || !reflect.DeepEqual(cp.Symbols["005930"].Gap, updated) {
		t.Fatalf("normal pass replaced open gap: state=%+v summary=%+v", cp.Symbols["005930"], summary)
	}
}

func TestSymbolErrorsRollbackAndKeepPolling(t *testing.T) {
	for _, mode := range []string{"fetch", "parse", "store"} {
		t.Run(mode, func(t *testing.T) {
			source, store, _, _ := fixtureSource()
			bad, good := "005930", "000660"
			source.Targets = targetList{bad, good}
			initial := symbolState{
				Head: monday.Add(-time.Hour),
				Gap:  &gap{From: monday.Add(-24 * time.Hour), OpenedAt: monday.Add(-2 * time.Hour), LastTryAt: monday.Add(-2 * time.Hour)},
			}
			previous, err := json.Marshal(cursor{Symbols: map[string]symbolState{bad: initial}})
			if err != nil {
				t.Fatal(err)
			}
			source.Client = pageFunc(func(symbol string, page int) ([]map[string]any, error) {
				rows := disclosurePage(symbol, page, 21, monday)
				if symbol == bad && page == 2 {
					switch mode {
					case "fetch":
						return nil, errors.New("fetch failed")
					case "parse":
						rows[0]["datetime"] = "bad"
					}
				}
				return rows, nil
			})
			if mode == "store" {
				store.fault = bad
			}
			next, status, err := source.Poll(t.Context(), previous)
			cp := decodeCursor(t, next)
			summary := status.(Summary)
			initial.LastGapErrorAt = new(monday)
			if err == nil || summary.Errors != 1 || !reflect.DeepEqual(summary.FailedSymbols, []string{bad}) ||
				!reflect.DeepEqual(cp.Symbols[bad], initial) || !cp.Symbols[good].Head.Equal(monday) || len(store.rows) != 21 {
				t.Fatalf("state=%+v summary=%+v rows=%d err=%v", cp.Symbols, summary, len(store.rows), err)
			}
		})
	}
}

func TestAbsentSymbolsExpireExceptOpenGaps(t *testing.T) {
	source, _, now, _ := fixtureSource()
	source.Targets = targetList{}
	source.Client = pageFunc(func(string, int) ([]map[string]any, error) {
		t.Fatal("fetched an absent symbol")
		return nil, nil
	})
	previous, err := json.Marshal(cursor{Symbols: map[string]symbolState{
		"no_gap": {Head: monday},
		"gap":    {Head: monday, Gap: &gap{From: monday.Add(-time.Hour), OpenedAt: monday, LastTryAt: monday}},
	}})
	if err != nil {
		t.Fatal(err)
	}
	next, cp, _ := poll(t, source, previous)
	if len(cp.Symbols) != 2 || !cp.Symbols["no_gap"].AbsentSince.Equal(monday) {
		t.Fatalf("initial absence state=%+v", cp.Symbols)
	}
	*now = monday.AddDate(0, 0, 29)
	next, cp, _ = poll(t, source, next)
	if len(cp.Symbols) != 2 {
		t.Fatalf("premature expiry: state=%+v", cp.Symbols)
	}
	*now = monday.AddDate(0, 0, 30)
	_, cp, summary := poll(t, source, next)
	if len(cp.Symbols) != 1 || cp.Symbols["gap"].Gap == nil || summary.OpenGaps != 1 {
		t.Fatalf("expired state=%+v summary=%+v", cp.Symbols, summary)
	}
}

func TestBudgetDefersPartialSymbolAndRotates(t *testing.T) {
	source, store, _, _ := fixtureSource()
	symbols := make(targetList, 401)
	for i := range symbols {
		symbols[i] = fmt.Sprintf("%06d", i)
	}
	source.Targets = symbols
	var calls []string
	source.Client = pageFunc(func(symbol string, page int) ([]map[string]any, error) {
		calls = append(calls, fmt.Sprintf("%s/%d", symbol, page))
		if symbol == symbols[399] {
			return disclosurePage(symbol, page, 21, monday), nil
		}
		return nil, nil
	})
	next, cp, summary := poll(t, source, nil)
	if summary.Pages != 400 || summary.Deferred != 2 || !reflect.DeepEqual(cp.Deferred, []string(symbols[399:])) || len(store.rows) != 0 {
		t.Fatalf("summary=%+v deferred=%v rows=%d", summary, cp.Deferred, len(store.rows))
	}
	calls = nil
	_, cp, summary = poll(t, source, next)
	if !reflect.DeepEqual(calls[:3], []string{"000399/1", "000399/2", "000400/1"}) ||
		summary.Pages != 400 || summary.Inserted != 21 || summary.Deferred != 2 || cp.Deferred[0] != symbols[397] {
		t.Fatalf("first calls=%v summary=%+v deferred=%v", calls[:3], summary, cp.Deferred)
	}
}

func TestKSTWindowAndCadence(t *testing.T) {
	for _, tc := range []struct {
		offset time.Duration
		want   bool
	}{
		{-91 * time.Minute, false}, {-90 * time.Minute, true}, {11 * time.Hour, true},
		{11*time.Hour + time.Minute, false}, {5 * 24 * time.Hour, false},
	} {
		if got := inWindow(monday.Add(tc.offset)); got != tc.want {
			t.Fatalf("window offset %v = %v, want %v", tc.offset, got, tc.want)
		}
	}
	source, _, now, _ := fixtureSource()
	*now = monday.Add(3*time.Minute + 20*time.Second)
	if source.IntervalAfterPoll() != 100*time.Second {
		t.Fatalf("next delay %v", source.IntervalAfterPoll())
	}
}

func TestBootstrapCheckpointFailurePreventsWrite(t *testing.T) {
	source, store, _, _ := fixtureSource()
	source.Client = pageFunc(func(symbol string, page int) ([]map[string]any, error) {
		return disclosurePage(symbol, page, 1, monday), nil
	})
	source.SaveBaseline = func(context.Context, json.RawMessage) error {
		return errors.New("checkpoint unavailable")
	}
	next, status, err := source.Poll(t.Context(), nil)
	if err == nil || status.(Summary).Errors != 1 || len(store.rows) != 0 || len(decodeCursor(t, next).Symbols) != 0 {
		t.Fatalf("checkpoint failure: cursor=%s summary=%+v rows=%d err=%v", next, status, len(store.rows), err)
	}
}

func TestOutsideWindowPreservesHealthWithoutDependencies(t *testing.T) {
	source := &Source{Now: func() time.Time { return monday.Add(12 * time.Hour) }}
	cp := cursor{LastPoll: Summary{OpenGaps: 2, UnresolvedGaps: 1, Deferred: 3, Errors: 4}}
	previous, err := json.Marshal(cp)
	if err != nil {
		t.Fatal(err)
	}
	next, status, err := source.Poll(t.Context(), previous)
	if err != nil || next != nil || !reflect.DeepEqual(status, outsideWindow{cp.LastPoll}) {
		t.Fatalf("outside window next=%s summary=%+v err=%v", next, status, err)
	}
}

func TestEmptyBootstrapCrashThenSevenNewPages(t *testing.T) {
	source, store, now, durable := fixtureSource()
	source.Client = pageFunc(func(string, int) ([]map[string]any, error) { return nil, nil })
	empty, _, _ := poll(t, source, nil)
	*durable = empty
	initial := monday.Add(-140 * time.Second)
	source.Client = pageFunc(func(symbol string, page int) ([]map[string]any, error) {
		return disclosurePage(symbol, page, 1, initial), nil
	})
	_, _, _ = poll(t, source, empty)
	*now = now.Add(5 * time.Minute)
	source.Client = pageFunc(func(symbol string, page int) ([]map[string]any, error) {
		rows := disclosurePage(symbol, page, 141, monday)
		for i, row := range rows {
			index := (page-1)*pageSize + i
			if index < 140 {
				row["disclosureId"] = fmt.Sprintf("new/%d", index)
			} else {
				row["disclosureId"] = symbol + "/0"
			}
		}
		return rows, nil
	})

	_, cp, summary := poll(t, source, *durable)
	if len(store.rows) != 141 || summary.Inserted != 140 || cp.Symbols["005930"].Gap != nil {
		t.Fatalf("rows=%d state=%+v summary=%+v", len(store.rows), cp.Symbols["005930"], summary)
	}
}

func TestDeepGapFailureAllowsNormalPollingBeforeRetry(t *testing.T) {
	source, store, now, _ := fixtureSource()
	g := &gap{From: monday.Add(-24 * time.Hour), OpenedAt: monday.Add(-2 * time.Hour), LastTryAt: monday.Add(-2 * time.Hour)}
	head := monday.Add(-4 * time.Second)
	previous, err := json.Marshal(cursor{Symbols: map[string]symbolState{"005930": {Head: head, Gap: g}}})
	if err != nil {
		t.Fatal(err)
	}
	source.Client = pageFunc(func(symbol string, page int) ([]map[string]any, error) {
		if page == 6 {
			return nil, errors.New("deep page failed")
		}
		return disclosurePage(symbol, page, 160, monday), nil
	})
	next, summary, err := source.Poll(t.Context(), previous)
	failed := decodeCursor(t, next).Symbols["005930"]
	if err == nil || summary.(Summary).Errors != 1 || len(store.rows) != 0 ||
		!failed.Head.Equal(head) || !reflect.DeepEqual(failed.Gap, g) {
		t.Fatalf("failed scan state=%+v rows=%d summary=%+v err=%v", failed, len(store.rows), summary, err)
	}
	*now = now.Add(5 * time.Minute)
	next, cp, successful := poll(t, source, next)
	if successful.Pages != 1 || successful.Inserted != 20 || !cp.Symbols["005930"].Head.Equal(monday) ||
		!reflect.DeepEqual(cp.Symbols["005930"].Gap, g) {
		t.Fatalf("normal pass state=%+v summary=%+v", cp.Symbols["005930"], successful)
	}
	*now = now.Add(time.Hour)
	_, status, err := source.Poll(t.Context(), next)
	if err == nil || status.(Summary).Pages != 6 {
		t.Fatalf("gap did not retry after cooldown: status=%+v err=%v", status, err)
	}
}

func TestBootstrapReplayKeepsHistoryBoundaryAndEqualTimestamps(t *testing.T) {
	source, store, now, durable := fixtureSource()
	source.Client = pageFunc(func(symbol string, page int) ([]map[string]any, error) {
		rows := disclosurePage(symbol, page, 120, monday)
		if page == 6 {
			// The next page may contain more IDs at the same boundary timestamp.
			rows[0]["datetime"] = monday.Add(-99 * time.Second).Format(time.RFC3339)
		}
		return rows, nil
	})
	_, _, first := poll(t, source, nil)
	if first.Inserted != 100 || len(first.HistoryTruncated) != 1 {
		t.Fatalf("first poll: %+v", first)
	}
	*now = now.Add(5 * time.Minute)
	_, cp, replay := poll(t, source, *durable)
	if replay.Pages != 6 || replay.Inserted != 1 || len(store.rows) != 101 ||
		cp.Symbols["005930"].Gap != nil || len(replay.HistoryTruncated) != 1 {
		t.Fatalf("rows=%d replay=%+v state=%+v", len(store.rows), replay, cp.Symbols["005930"])
	}
	if _, exists := store.rows["005930/100"]; !exists {
		t.Fatal("boundary timestamp was excluded")
	}
}

func TestReturningSymbolCrashAcrossRetentionKeepsFrontier(t *testing.T) {
	source, store, now, durable := fixtureSource()
	absent := monday.Add(-retention + time.Minute)
	head := monday.Add(-140 * time.Second)
	previous, err := json.Marshal(cursor{Symbols: map[string]symbolState{
		"005930": {Head: head, AbsentSince: &absent},
	}})
	if err != nil {
		t.Fatal(err)
	}
	*durable = previous
	count := 142
	firstAt := monday
	source.Client = pageFunc(func(symbol string, page int) ([]map[string]any, error) {
		rows := disclosurePage(symbol, page, count, firstAt)
		if count == 162 {
			// Shift the old pages back by 20 rows while preserving IDs.
			for i, row := range rows {
				index := (page-1)*pageSize + i - pageSize
				row["disclosureId"] = fmt.Sprintf("%s/%d", symbol, index)
			}
		}
		return rows, nil
	})
	_, _, first := poll(t, source, previous)
	if first.Inserted != 100 {
		t.Fatalf("initial summary=%+v", first)
	}

	// New rows arrive after the first writes, and the old absence now expires.
	*now = now.Add(5 * time.Minute)
	count, firstAt = 162, monday.Add(20*time.Second)
	next, cp, replay := poll(t, source, *durable)
	gap := cp.Symbols["005930"].Gap
	if gap == nil || !gap.From.Equal(head) || store.reads != 0 || replay.Inserted != 20 {
		t.Fatalf("replay gap=%+v DB reads=%d summary=%+v", gap, store.reads, replay)
	}
	*now = now.Add(time.Hour + time.Minute)
	_, cp, recovered := poll(t, source, next)
	if cp.Symbols["005930"].Gap != nil || len(store.rows) != 162 || recovered.Inserted != 42 {
		t.Fatalf("recovered rows=%d state=%+v summary=%+v", len(store.rows), cp.Symbols["005930"], recovered)
	}
}

func TestCompleteBootstrapReplayCollectsOlderDelayedDisclosure(t *testing.T) {
	source, store, now, durable := fixtureSource()
	original := monday.Add(-140 * time.Second)
	source.Client = pageFunc(func(symbol string, page int) ([]map[string]any, error) {
		return disclosurePage(symbol, page, 1, original), nil
	})
	poll(t, source, nil)

	*now = now.Add(5 * time.Minute)
	source.Client = pageFunc(func(symbol string, page int) ([]map[string]any, error) {
		return replayFeed(symbol, page, 142), nil
	})
	_, cp, replay := poll(t, source, *durable)
	if len(store.rows) != 142 || replay.Inserted != 141 || cp.Symbols["005930"].Gap != nil {
		t.Fatalf("rows=%d replay=%+v state=%+v", len(store.rows), replay, cp.Symbols["005930"])
	}
}

func TestTruncatedBootstrapSkipsInvalidFieldsBelowCutoff(t *testing.T) {
	source, store, now, durable := fixtureSource()
	source.Client = pageFunc(func(symbol string, page int) ([]map[string]any, error) {
		return disclosurePage(symbol, page, 120, monday.Add(-140*time.Second)), nil
	})
	poll(t, source, nil)

	*now = now.Add(5 * time.Minute)
	source.Client = pageFunc(func(symbol string, page int) ([]map[string]any, error) {
		rows := replayFeed(symbol, page, 260)
		if page == 13 {
			rows[0]["title"] = " "
			delete(rows[0], "disclosureId")
		}
		return rows, nil
	})
	_, cp, replay := poll(t, source, *durable)
	if len(store.rows) != 240 || replay.Inserted != 140 || replay.Pages != 13 ||
		cp.Symbols["005930"].Gap != nil || len(replay.HistoryTruncated) != 1 {
		t.Fatalf("rows=%d replay=%+v state=%+v", len(store.rows), replay, cp.Symbols["005930"])
	}
}

func TestKnownEmptyFeedOpensGapInsteadOfTruncating(t *testing.T) {
	source, store, now, _ := fixtureSource()
	source.Client = pageFunc(func(string, int) ([]map[string]any, error) { return nil, nil })
	empty, _, _ := poll(t, source, nil)

	*now = now.Add(5 * time.Minute)
	source.Client = pageFunc(func(symbol string, page int) ([]map[string]any, error) {
		return disclosurePage(symbol, page, 140, monday), nil
	})
	next, cp, first := poll(t, source, empty)
	g := cp.Symbols["005930"].Gap
	if g == nil || !g.From.IsZero() || first.Inserted != 100 || len(first.HistoryTruncated) != 0 {
		t.Fatalf("gap=%+v first=%+v", g, first)
	}

	*now = now.Add(time.Hour + time.Minute)
	_, cp, replay := poll(t, source, next)
	if len(store.rows) != 140 || replay.Inserted != 40 || cp.Symbols["005930"].Gap != nil {
		t.Fatalf("rows=%d replay=%+v state=%+v", len(store.rows), replay, cp.Symbols["005930"])
	}
}

// replayFeed prepends 140 rows without changing the older provider keys.
func replayFeed(symbol string, page, count int) []map[string]any {
	rows := disclosurePage(symbol, page, count, monday)
	for i, row := range rows {
		row["disclosureId"] = fmt.Sprintf("%s/%d", symbol, (page-1)*pageSize+i-140)
	}
	return rows
}
