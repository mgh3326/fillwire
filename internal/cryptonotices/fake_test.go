package cryptonotices

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func readFixture(t *testing.T, name string) []byte {
	t.Helper()
	data, err := os.ReadFile(filepath.Join("testdata", name))
	if err != nil {
		t.Fatal(err)
	}
	return data
}

func decodeFixture(t *testing.T, name string) any {
	t.Helper()
	decoder := json.NewDecoder(bytes.NewReader(readFixture(t, name)))
	decoder.UseNumber()
	var value any
	if err := decoder.Decode(&value); err != nil {
		t.Fatal(err)
	}
	return value
}

func fixtureMap(t *testing.T, name string) map[string]any {
	t.Helper()
	value, ok := decodeFixture(t, name).(map[string]any)
	if !ok {
		t.Fatalf("%s is not an object", name)
	}
	return value
}

func upbitFixtureRow(t *testing.T) map[string]any {
	t.Helper()
	root := fixtureMap(t, "upbit_page.json")
	data := root["data"].(map[string]any)
	return data["notices"].([]any)[0].(map[string]any)
}

func bithumbFixtureRow(t *testing.T) map[string]any {
	t.Helper()
	list, ok := decodeFixture(t, "bithumb_notices.json").([]any)
	if !ok {
		t.Fatal("bithumb fixture is not a list")
	}
	return list[0].(map[string]any)
}

func categoryAllPage(t *testing.T) map[string]any {
	t.Helper()
	root := fixtureMap(t, "upbit_category_all_page.json")
	return root["data"].(map[string]any)
}

type fakeRevision struct {
	RevisionSeq       int
	ContentHash       string
	ObservedAt        time.Time
	ProviderCreatedAt time.Time
	ProviderUpdatedAt *time.Time
	RawPayload        map[string]any
}

type fakeState struct {
	tickers   map[string]bool
	events    map[RowKey]Notice
	revisions map[RowKey][]fakeRevision
}

func newFakeState(tickers ...string) *fakeState {
	known := map[string]bool{}
	for _, ticker := range tickers {
		known[ticker] = true
	}
	return &fakeState{
		tickers:   known,
		events:    map[RowKey]Notice{},
		revisions: map[RowKey][]fakeRevision{},
	}
}

type fakeStore struct {
	state      *fakeState
	begins     int
	beginErr   error
	tickersErr error
	commits    int
	rollbacks  int
	locked     []int64
	conflict   bool
	appendErr  error
	upsertErr  error
}

func (s *fakeStore) Begin(context.Context) (Tx, error) {
	s.begins++
	if s.beginErr != nil {
		return nil, s.beginErr
	}
	tx := &fakeTx{store: s, tickers: cloneBoolMap(s.state.tickers),
		events: cloneNoticeMap(s.state.events), revisions: cloneRevisionMap(s.state.revisions)}
	return tx, nil
}

func cloneBoolMap(in map[string]bool) map[string]bool {
	out := make(map[string]bool, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}

func cloneNoticeMap(in map[RowKey]Notice) map[RowKey]Notice {
	out := make(map[RowKey]Notice, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}

func cloneRevisionMap(in map[RowKey][]fakeRevision) map[RowKey][]fakeRevision {
	out := make(map[RowKey][]fakeRevision, len(in))
	for k, v := range in {
		out[k] = append([]fakeRevision(nil), v...)
	}
	return out
}

type fakeTx struct {
	store     *fakeStore
	tickers   map[string]bool
	events    map[RowKey]Notice
	revisions map[RowKey][]fakeRevision
}

func (t *fakeTx) UpbitTickers(context.Context) (map[string]bool, error) {
	if t.store.tickersErr != nil {
		return nil, t.store.tickersErr
	}
	return cloneBoolMap(t.tickers), nil
}

func (t *fakeTx) ExistingIDs(_ context.Context, source string) (map[string]bool, error) {
	out := map[string]bool{}
	for key := range t.events {
		if key.Source == source && key.Category == Category && key.Market == Market {
			out[key.SourceEventID] = true
		}
	}
	return out, nil
}

func (t *fakeTx) AdvisoryLock(_ context.Context, lockID int64) error {
	t.store.locked = append(t.store.locked, lockID)
	return nil
}

func (t *fakeTx) LatestRevision(_ context.Context, source, category, market, eventID string) (*Revision, error) {
	key := RowKey{source, category, market, eventID}
	rows := t.revisions[key]
	if len(rows) == 0 {
		return nil, nil
	}
	last := rows[len(rows)-1]
	return &Revision{RevisionSeq: last.RevisionSeq, ContentHash: last.ContentHash, ObservedAt: last.ObservedAt}, nil
}

func (t *fakeTx) AppendRevision(_ context.Context, record RevisionRecord) (bool, error) {
	if t.store.appendErr != nil {
		return false, t.store.appendErr
	}
	if t.store.conflict {
		return false, nil
	}
	key := RowKey{record.Source, record.Category, record.Market, record.SourceEventID}
	t.revisions[key] = append(t.revisions[key], fakeRevision{
		RevisionSeq: record.RevisionSeq, ContentHash: record.ContentHash,
		ObservedAt: record.ObservedAt, ProviderCreatedAt: record.ProviderCreatedAt,
		ProviderUpdatedAt: record.ProviderUpdatedAt, RawPayload: record.RawPayload,
	})
	return true, nil
}

func (t *fakeTx) UpsertEvent(_ context.Context, ev Notice, clearSymbol bool) error {
	if t.store.upsertErr != nil {
		return t.store.upsertErr
	}
	key := RowKey{ev.Source, ev.Category, ev.Market, ev.SourceEventID}
	if prior, ok := t.events[key]; ok {
		ev.FirstReceivedAt = prior.FirstReceivedAt
		if clearSymbol {
			ev.Symbol = nil
		} else if ev.Symbol == nil && !noticeSymbolShouldClear(ev.Title) {
			ev.Symbol = prior.Symbol
		}
	}
	t.events[key] = ev
	return nil
}

func (t *fakeTx) Commit(context.Context) error {
	t.store.state.events = t.events
	t.store.state.revisions = t.revisions
	t.store.commits++
	return nil
}

func (t *fakeTx) Rollback(context.Context) error {
	t.store.rollbacks++
	return nil
}

type fakeFetcher struct {
	upbitPages     map[int]UpbitPage
	upbitErr       error
	bithumbRows    []map[string]any
	bithumbTickers map[string]bool
	bithumbErr     error
	pagesCalled    []int
	bithumbCalls   int
	onUpbit        func(page int)
	onBithumb      func()
}

func (f *fakeFetcher) FetchUpbitPage(ctx context.Context, page int) (UpbitPage, error) {
	if err := ctx.Err(); err != nil {
		return UpbitPage{}, err
	}
	f.pagesCalled = append(f.pagesCalled, page)
	if f.onUpbit != nil {
		f.onUpbit(page)
	}
	if f.upbitErr != nil {
		return UpbitPage{}, f.upbitErr
	}
	return f.upbitPages[page], nil
}

func (f *fakeFetcher) FetchBithumb(ctx context.Context) ([]map[string]any, map[string]bool, error) {
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	f.bithumbCalls++
	if f.onBithumb != nil {
		f.onBithumb()
	}
	if f.bithumbErr != nil {
		return nil, nil, f.bithumbErr
	}
	return f.bithumbRows, f.bithumbTickers, nil
}

func fixedClock(instants ...time.Time) func() time.Time {
	index := 0
	return func() time.Time {
		if index >= len(instants) {
			return instants[len(instants)-1]
		}
		t := instants[index]
		index++
		return t
	}
}
