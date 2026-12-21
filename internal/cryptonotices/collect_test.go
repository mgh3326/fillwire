package cryptonotices

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"testing"
	"time"

	"github.com/mgh3326/fillwire/internal/ratebudget"
)

func providerReports(t *testing.T, summary any) map[string]ProviderReport {
	t.Helper()
	reports, ok := summary.(map[string]ProviderReport)
	if !ok {
		t.Fatalf("summary type %T", summary)
	}
	return reports
}

func testSource(store *fakeStore, fetcher *fakeFetcher, clock func() time.Time, pages int) *Source {
	return NewSource(fetcher, store, pages, clock, nil)
}

func TestCollectStopsAtKnownIDPreservesFirstReceivedAndCounts(t *testing.T) {
	state := newFakeState("STABLE")
	store := &fakeStore{state: state}
	upbitRow := upbitFixtureRow(t)
	bithumbRow := bithumbFixtureRow(t)
	fetcher := &fakeFetcher{
		upbitPages: map[int]UpbitPage{
			1: {Notices: []map[string]any{upbitRow}, TotalPages: 2},
			2: {Notices: nil, TotalPages: 2},
		},
		bithumbRows:    []map[string]any{bithumbRow},
		bithumbTickers: map[string]bool{"STABLE": true},
	}
	src := testSource(store, fetcher, fixedClock(received), 4)
	_, summary, err := src.Poll(context.Background(), nil)
	if err != nil {
		t.Fatal(err)
	}
	reports := providerReports(t, summary)
	if reports[UpbitSource].Inserted != 1 || reports[BithumbSource].Inserted != 1 {
		t.Fatalf("first report %+v", reports)
	}
	if len(fetcher.pagesCalled) != 2 || fetcher.pagesCalled[0] != 1 || fetcher.pagesCalled[1] != 2 {
		t.Fatalf("pages called %v", fetcher.pagesCalled)
	}
	if store.commits != 2 {
		t.Fatalf("commits %d", store.commits)
	}

	later := time.Date(2026, 11, 26, 2, 0, 0, 0, time.UTC)
	rerunFetcher := &fakeFetcher{
		upbitPages: map[int]UpbitPage{
			1: {Notices: []map[string]any{upbitRow}, TotalPages: 2},
			2: {Notices: nil, TotalPages: 2},
		},
		bithumbRows:    []map[string]any{bithumbRow},
		bithumbTickers: map[string]bool{"STABLE": true},
	}
	rerun := testSource(store, rerunFetcher, fixedClock(later), 4)
	_, summary, err = rerun.Poll(context.Background(), nil)
	if err != nil {
		t.Fatal(err)
	}
	reports = providerReports(t, summary)
	if reports[UpbitSource].StoppedAtKnownID != 1 || reports[BithumbSource].StoppedAtKnownID != 1 {
		t.Fatalf("rerun stopped %+v", reports)
	}
	if len(fetcher.pagesCalled) != 2 {
		t.Fatalf("first pages mutated")
	}
	if len(rerunFetcher.pagesCalled) != 1 {
		t.Fatalf("rerun pages %v", rerunFetcher.pagesCalled)
	}
	if len(state.revisions[RowKey{UpbitSource, Category, Market, "88001"}]) != 1 ||
		len(state.revisions[RowKey{BithumbSource, Category, Market, "23001"}]) != 1 {
		t.Fatalf("revisions appended on unchanged rerun")
	}
	if !state.events[RowKey{UpbitSource, Category, Market, "88001"}].FirstReceivedAt.Equal(received) {
		t.Fatalf("first_received_at changed")
	}
}

func TestUnseenNoticeBelowStoredNoticeIsStillCollected(t *testing.T) {
	state := newFakeState("STABLE")
	key := RowKey{UpbitSource, Category, Market, "88000"}
	state.events[key] = Notice{Source: UpbitSource, Category: Category, Market: Market, SourceEventID: "88000", FirstReceivedAt: received}
	store := &fakeStore{state: state}
	known := cloneRow(upbitFixtureRow(t))
	known["id"] = json.Number("88000")
	known["title"] = "스테이블(STABLE) 신규 거래지원 안내"
	unseen := cloneRow(upbitFixtureRow(t))
	unseen["id"] = json.Number("88001")
	unseen["title"] = "시빅(CVC) 거래 유의 종목 지정 안내"
	fetcher := &fakeFetcher{
		upbitPages: map[int]UpbitPage{1: {Notices: []map[string]any{known, unseen}, TotalPages: 1}},
	}
	src := testSource(store, fetcher, fixedClock(received), 4)
	_, summary, err := src.Poll(context.Background(), nil)
	if err != nil {
		t.Fatal(err)
	}
	report := providerReports(t, summary)[UpbitSource]
	if report.Error != nil || report.StoppedAtKnownID != 0 {
		t.Fatalf("report %+v", report)
	}
	if len(state.revisions[RowKey{UpbitSource, Category, Market, "88001"}]) != 1 {
		t.Fatalf("unseen revision missing")
	}
	if _, ok := state.events[RowKey{UpbitSource, Category, Market, "88001"}]; !ok {
		t.Fatalf("unseen event missing")
	}
}

func TestRealCategoryAllPageCollectsKindsAndTickers(t *testing.T) {
	state := newFakeState("CVC", "REI", "HAEDAL", "DASH")
	// A stored row (no revisions yet) is processed as new revision within this walk.
	key6814 := RowKey{UpbitSource, Category, Market, "6814"}
	state.events[key6814] = Notice{Source: UpbitSource, Category: Category, Market: Market, SourceEventID: "6814", FirstReceivedAt: received}
	page := categoryAllPage(t)
	var rows []map[string]any
	for _, item := range page["notices"].([]any) {
		rows = append(rows, item.(map[string]any))
	}
	store := &fakeStore{state: state}
	fetcher := &fakeFetcher{
		upbitPages:  map[int]UpbitPage{1: {Notices: rows, TotalPages: 1}},
		bithumbRows: nil, bithumbTickers: map[string]bool{},
	}
	src := testSource(store, fetcher, fixedClock(received), 1)
	if _, _, err := src.Poll(context.Background(), nil); err != nil {
		t.Fatal(err)
	}
	wantKinds := map[string]string{
		"6837": "warning_designation",
		"6838": "warning_designation",
		"6833": "listing",
		"6840": "deposit_withdrawal_suspend",
	}
	for id, kind := range wantKinds {
		ev, ok := state.events[RowKey{UpbitSource, Category, Market, id}]
		if !ok {
			t.Fatalf("event %s missing", id)
		}
		if ev.RawPayload["notice_kind"] != kind {
			t.Errorf("%s kind %v, want %s", id, ev.RawPayload["notice_kind"], kind)
		}
	}
	ev6837 := state.events[RowKey{UpbitSource, Category, Market, "6837"}]
	if ev6837.Symbol == nil || *ev6837.Symbol != "CVC" {
		t.Fatalf("6837 symbol %v", ev6837.Symbol)
	}
	ev6838 := state.events[RowKey{UpbitSource, Category, Market, "6838"}]
	if ev6838.Symbol == nil || *ev6838.Symbol != "REI" {
		t.Fatalf("6838 symbol %v", ev6838.Symbol)
	}
	ev6840 := state.events[RowKey{UpbitSource, Category, Market, "6840"}]
	if ev6840.RawPayload["category"] != "입출금" || ev6840.Symbol == nil || *ev6840.Symbol != "DASH" {
		t.Fatalf("6840 %+v", ev6840)
	}
}

func TestModifiedProviderRecordAppendsRevisionAndUpdatesCurrentRow(t *testing.T) {
	state := newFakeState("STABLE")
	store := &fakeStore{state: state}
	upbitRow := upbitFixtureRow(t)
	bithumbRow := bithumbFixtureRow(t)
	fetcher := &fakeFetcher{
		upbitPages:  map[int]UpbitPage{1: {Notices: []map[string]any{upbitRow}, TotalPages: 1}},
		bithumbRows: []map[string]any{bithumbRow}, bithumbTickers: map[string]bool{"STABLE": true},
	}
	src := testSource(store, fetcher, fixedClock(received), 4)
	if _, _, err := src.Poll(context.Background(), nil); err != nil {
		t.Fatal(err)
	}
	later := time.Date(2026, 11, 26, 2, 0, 0, 0, time.UTC)
	revised := cloneRow(bithumbRow)
	revised["modified_at"] = "2026-11-26 10:10:00"
	revisedFetcher := &fakeFetcher{
		upbitPages:  map[int]UpbitPage{1: {Notices: []map[string]any{upbitRow}, TotalPages: 1}},
		bithumbRows: []map[string]any{revised}, bithumbTickers: map[string]bool{"STABLE": true},
	}
	rerun := testSource(store, revisedFetcher, fixedClock(later), 4)
	_, summary, err := rerun.Poll(context.Background(), nil)
	if err != nil {
		t.Fatal(err)
	}
	report := providerReports(t, summary)
	if report[BithumbSource].Revised != 1 {
		t.Fatalf("bithumb report %+v", report[BithumbSource])
	}
	key := RowKey{BithumbSource, Category, Market, "23001"}
	if len(state.revisions[key]) != 2 {
		t.Fatalf("revisions %d", len(state.revisions[key]))
	}
	current := state.events[key]
	if current.ProviderUpdatedAt == nil || !current.ProviderUpdatedAt.Equal(time.Date(2026, 11, 26, 1, 10, 0, 0, time.UTC)) {
		t.Fatalf("updated %v", current.ProviderUpdatedAt)
	}
	if !current.FirstReceivedAt.Equal(received) {
		t.Fatalf("first_received changed")
	}
}

func TestBithumbChecksRevisionsAfterKnownIDBoundary(t *testing.T) {
	state := newFakeState("STABLE")
	store := &fakeStore{state: state}
	bithumbRow := bithumbFixtureRow(t)
	emptyUpbit := &fakeFetcher{
		upbitPages:  map[int]UpbitPage{1: {TotalPages: 1}},
		bithumbRows: []map[string]any{bithumbRow}, bithumbTickers: map[string]bool{"STABLE": true},
	}
	src := testSource(store, emptyUpbit, fixedClock(received), 4)
	if _, _, err := src.Poll(context.Background(), nil); err != nil {
		t.Fatal(err)
	}
	later := time.Date(2026, 11, 26, 2, 0, 0, 0, time.UTC)
	laterNotice := cloneRow(bithumbRow)
	laterNotice["pc_url"] = "https://feed.bithumb.com/notice/23002"
	revisedOlder := cloneRow(bithumbRow)
	revisedOlder["modified_at"] = "2026-11-26 10:10:00"
	fetcher := &fakeFetcher{
		upbitPages:  map[int]UpbitPage{1: {TotalPages: 1}},
		bithumbRows: []map[string]any{laterNotice, revisedOlder}, bithumbTickers: map[string]bool{"STABLE": true},
	}
	rerun := testSource(store, fetcher, fixedClock(later), 4)
	_, summary, err := rerun.Poll(context.Background(), nil)
	if err != nil {
		t.Fatal(err)
	}
	report := providerReports(t, summary)[BithumbSource]
	if report.StoppedAtKnownID != 1 || report.Revised != 1 {
		t.Fatalf("report %+v", report)
	}
	if len(state.revisions[RowKey{BithumbSource, Category, Market, "23001"}]) != 2 {
		t.Fatalf("revised older notice not appended")
	}
}

func TestOlderObservationCannotReplaceNewerRevision(t *testing.T) {
	state := newFakeState("STABLE")
	store := &fakeStore{state: state}
	tx1, err := store.Begin(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	newPayload := cloneRow(bithumbFixtureRow(t))
	newPayload["modified_at"] = "2026-11-26 10:10:00"
	newNotice, err := NormalizeBithumbNotice(newPayload, map[string]bool{"STABLE": true}, received)
	if err != nil {
		t.Fatal(err)
	}
	src := testSource(store, &fakeFetcher{}, nil, 4)
	status, err := src.writeNotice(context.Background(), tx1, newNotice, received)
	if err != nil || status != "inserted" {
		t.Fatalf("write newer: %s %v", status, err)
	}
	if err := tx1.Commit(context.Background()); err != nil {
		t.Fatal(err)
	}
	tx2, err := store.Begin(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	oldPayload := cloneRow(bithumbFixtureRow(t))
	oldPayload["modified_at"] = "2026-11-26 10:02:00"
	oldNotice, err := NormalizeBithumbNotice(oldPayload, map[string]bool{"STABLE": true}, received)
	if err != nil {
		t.Fatal(err)
	}
	status, err = src.writeNotice(context.Background(), tx2, oldNotice, received.Add(-time.Minute))
	if err != nil || status != "stale" {
		t.Fatalf("write older: %s %v", status, err)
	}
	if err := tx2.Commit(context.Background()); err != nil {
		t.Fatal(err)
	}
	key := RowKey{BithumbSource, Category, Market, "23001"}
	if len(state.revisions[key]) != 1 {
		t.Fatalf("stale observation appended: %d", len(state.revisions[key]))
	}
	if state.events[key].ProviderUpdatedRaw == nil || *state.events[key].ProviderUpdatedRaw != "2026-11-26 10:10:00" {
		t.Fatalf("newer revision replaced: %v", state.events[key].ProviderUpdatedRaw)
	}
}

func TestRevisionClearsSymbolOnlyWhenTitleNoLongerHasOneTicker(t *testing.T) {
	state := newFakeState("STABLE")
	store := &fakeStore{state: state}
	bithumbRow := bithumbFixtureRow(t)
	upbitEmpty := func() *fakeFetcher {
		return &fakeFetcher{upbitPages: map[int]UpbitPage{1: {TotalPages: 1}},
			bithumbTickers: map[string]bool{"STABLE": true}}
	}
	firstFetcher := upbitEmpty()
	firstFetcher.bithumbRows = []map[string]any{bithumbRow}
	src := testSource(store, firstFetcher, fixedClock(received), 4)
	if _, _, err := src.Poll(context.Background(), nil); err != nil {
		t.Fatal(err)
	}
	key := RowKey{BithumbSource, Category, Market, "23001"}
	keepPayload := cloneRow(bithumbRow)
	keepPayload["title"] = "안내 (MISSING) 거래소 공지"
	keepPayload["modified_at"] = "2026-11-26 10:10:00"
	keepFetcher := upbitEmpty()
	keepFetcher.bithumbRows = []map[string]any{keepPayload}
	src2 := testSource(store, keepFetcher, fixedClock(received.Add(time.Hour)), 4)
	if _, _, err := src2.Poll(context.Background(), nil); err != nil {
		t.Fatal(err)
	}
	if state.events[key].Symbol == nil || *state.events[key].Symbol != "STABLE" {
		t.Fatalf("unresolved ticker cleared symbol: %v", state.events[key].Symbol)
	}
	clearPayload := cloneRow(bithumbRow)
	clearPayload["title"] = "거래소 안내문 수정"
	clearPayload["modified_at"] = "2026-11-26 10:20:00"
	clearFetcher := upbitEmpty()
	clearFetcher.bithumbRows = []map[string]any{clearPayload}
	src3 := testSource(store, clearFetcher, fixedClock(received.Add(2*time.Hour)), 4)
	if _, _, err := src3.Poll(context.Background(), nil); err != nil {
		t.Fatal(err)
	}
	if state.events[key].Symbol != nil {
		t.Fatalf("title without ticker kept symbol: %v", *state.events[key].Symbol)
	}
}

func TestReceiptClockSampledAfterEachProviderResponse(t *testing.T) {
	state := newFakeState("STABLE")
	store := &fakeStore{state: state}
	completed := 0
	upbitRow := upbitFixtureRow(t)
	bithumbRow := bithumbFixtureRow(t)
	fetcher := &fakeFetcher{
		upbitPages:  map[int]UpbitPage{1: {Notices: []map[string]any{upbitRow}, TotalPages: 1}},
		bithumbRows: []map[string]any{bithumbRow}, bithumbTickers: map[string]bool{"STABLE": true},
		onUpbit:   func(int) { completed++ },
		onBithumb: func() { completed++ },
	}
	instants := []time.Time{received, received.Add(time.Hour)}
	clockIndex := 0
	var counts []int
	clock := func() time.Time {
		counts = append(counts, completed)
		value := instants[clockIndex]
		if clockIndex < len(instants)-1 {
			clockIndex++
		}
		return value
	}
	src := testSource(store, fetcher, clock, 4)
	if _, _, err := src.Poll(context.Background(), nil); err != nil {
		t.Fatal(err)
	}
	if len(counts) != 2 || counts[0] != 1 || counts[1] != 2 {
		t.Fatalf("clock response counts %v", counts)
	}
	if !state.events[RowKey{UpbitSource, Category, Market, "88001"}].FirstReceivedAt.Equal(received) {
		t.Fatalf("upbit first_received")
	}
	if !state.events[RowKey{BithumbSource, Category, Market, "23001"}].FirstReceivedAt.Equal(received.Add(time.Hour)) {
		t.Fatalf("bithumb first_received")
	}
}

func TestUpbitFixedNoticesProcessedWithoutEndingPagination(t *testing.T) {
	state := newFakeState("STABLE")
	store := &fakeStore{state: state}
	row := upbitFixtureRow(t)
	fixed := cloneRow(row)
	fixed["id"] = json.Number("88000")
	fetcher := &fakeFetcher{
		upbitPages: map[int]UpbitPage{1: {Notices: []map[string]any{row}, Fixed: []map[string]any{fixed}, TotalPages: 1}},
	}
	src := testSource(store, fetcher, fixedClock(received), 4)
	_, summary, err := src.Poll(context.Background(), nil)
	if err != nil {
		t.Fatal(err)
	}
	if report := providerReports(t, summary)[UpbitSource]; report.Inserted != 2 {
		t.Fatalf("report %+v", report)
	}
	for _, id := range []string{"88000", "88001"} {
		if _, ok := state.events[RowKey{UpbitSource, Category, Market, id}]; !ok {
			t.Fatalf("fixed notice %s missing", id)
		}
	}
}

func TestEmptyStoreBootstrapsThroughPageCapAndBithumbIndependently(t *testing.T) {
	state := newFakeState("STABLE")
	store := &fakeStore{state: state}
	base := upbitFixtureRow(t)
	pageOne := cloneRow(base)
	pageOne["id"] = json.Number("88001")
	pageTwo := cloneRow(base)
	pageTwo["id"] = json.Number("88002")
	bithumbRow := bithumbFixtureRow(t)
	fetcher := &fakeFetcher{
		upbitPages: map[int]UpbitPage{
			1: {Notices: []map[string]any{pageOne}, TotalPages: 3},
			2: {Notices: []map[string]any{pageTwo}, TotalPages: 3},
		},
		bithumbRows: []map[string]any{bithumbRow}, bithumbTickers: map[string]bool{"STABLE": true},
	}
	src := testSource(store, fetcher, fixedClock(received), 2)
	_, summary, err := src.Poll(context.Background(), nil)
	if err != nil {
		t.Fatal(err)
	}
	reports := providerReports(t, summary)
	if reports[UpbitSource].Inserted != 2 || !reports[UpbitSource].Truncated || reports[UpbitSource].PageCap == nil || *reports[UpbitSource].PageCap != 2 || !reports[UpbitSource].OlderHistoryUncollected {
		t.Fatalf("upbit report %+v", reports[UpbitSource])
	}
	if reports[BithumbSource].Inserted != 1 || store.commits != 2 || store.rollbacks != 0 {
		t.Fatalf("bithumb/commit %+v commits=%d rollbacks=%d", reports[BithumbSource], store.commits, store.rollbacks)
	}
	if len(state.events) != 3 {
		t.Fatalf("events %d", len(state.events))
	}
	rerunFetcher := &fakeFetcher{
		upbitPages: map[int]UpbitPage{
			1: {Notices: []map[string]any{pageOne}, TotalPages: 3},
			2: {Notices: []map[string]any{pageTwo}, TotalPages: 3},
		},
		bithumbRows: []map[string]any{bithumbRow}, bithumbTickers: map[string]bool{"STABLE": true},
	}
	rerun := testSource(store, rerunFetcher, fixedClock(received), 2)
	_, summary, err = rerun.Poll(context.Background(), nil)
	if err != nil {
		t.Fatal(err)
	}
	reports = providerReports(t, summary)
	if reports[UpbitSource].Inserted != 0 || reports[UpbitSource].StoppedAtKnownID != 1 || !reports[UpbitSource].OlderHistoryUncollected {
		t.Fatalf("rerun upbit %+v", reports[UpbitSource])
	}
	if len(rerunFetcher.pagesCalled) != 1 || rerunFetcher.pagesCalled[0] != 1 {
		t.Fatalf("rerun pages %v", rerunFetcher.pagesCalled)
	}
}

func TestUpbitFetchFailureDoesNotPreventBithumbCollection(t *testing.T) {
	state := newFakeState("STABLE")
	store := &fakeStore{state: state}
	fetcher := &fakeFetcher{
		upbitErr:    httpError("http_5xx", "provider returned HTTP 503"),
		bithumbRows: []map[string]any{bithumbFixtureRow(t)}, bithumbTickers: map[string]bool{"STABLE": true},
	}
	src := testSource(store, fetcher, fixedClock(received), 4)
	_, summary, err := src.Poll(context.Background(), nil)
	if err == nil {
		t.Fatal("expected source error")
	}
	reports := providerReports(t, summary)
	if reports[UpbitSource].Error == nil || *reports[UpbitSource].Error != KindHTTP || reports[UpbitSource].Inserted != 0 {
		t.Fatalf("upbit %+v", reports[UpbitSource])
	}
	if reports[BithumbSource].Inserted != 1 {
		t.Fatalf("bithumb %+v", reports[BithumbSource])
	}
	if store.rollbacks != 1 || store.commits != 1 {
		t.Fatalf("rollbacks %d commits %d", store.rollbacks, store.commits)
	}
}

func TestFullBithumbWindowWithoutKnownIDReportsPossibleGap(t *testing.T) {
	state := newFakeState("STABLE")
	store := &fakeStore{state: state}
	base := bithumbFixtureRow(t)
	var rows []map[string]any
	for i := range 20 {
		row := cloneRow(base)
		row["pc_url"] = "https://feed.bithumb.com/notice/" + itoa(24000+i)
		rows = append(rows, row)
	}
	fetcher := &fakeFetcher{
		upbitPages:  map[int]UpbitPage{1: {TotalPages: 1}},
		bithumbRows: rows, bithumbTickers: map[string]bool{"STABLE": true},
	}
	src := testSource(store, fetcher, fixedClock(received), 4)
	_, summary, err := src.Poll(context.Background(), nil)
	if err != nil {
		t.Fatal(err)
	}
	report := providerReports(t, summary)[BithumbSource]
	if !report.Truncated || report.PageCap == nil || *report.PageCap != 20 || !report.OlderHistoryUncollected {
		t.Fatalf("report %+v", report)
	}
}

func TestProviderErrorRollsBackAndZeroesWriteCounts(t *testing.T) {
	state := newFakeState("STABLE")
	store := &fakeStore{state: state}
	bad := cloneRow(bithumbFixtureRow(t))
	bad["title"] = "   "
	fetcher := &fakeFetcher{
		upbitPages:  map[int]UpbitPage{1: {TotalPages: 1}},
		bithumbRows: []map[string]any{bithumbFixtureRow(t), bad}, bithumbTickers: map[string]bool{"STABLE": true},
	}
	src := testSource(store, fetcher, fixedClock(received), 4)
	_, summary, err := src.Poll(context.Background(), nil)
	if err == nil {
		t.Fatal("expected contract error")
	}
	report := providerReports(t, summary)[BithumbSource]
	if report.Fetched != 1 || report.Inserted != 0 || report.Revised != 0 || report.StaleObservations != 0 {
		t.Fatalf("report %+v", report)
	}
	if report.Error == nil || *report.Error != KindContract {
		t.Fatalf("error %v", report.Error)
	}
	if _, ok := state.events[RowKey{BithumbSource, Category, Market, "23001"}]; ok {
		t.Fatal("rolled-back write became visible")
	}
}

func TestCursorKeepsNewestIDsAndMarksProviderFailure(t *testing.T) {
	state := newFakeState("STABLE")
	store := &fakeStore{state: state}
	fetcher := &fakeFetcher{
		upbitPages:  map[int]UpbitPage{1: {Notices: []map[string]any{upbitFixtureRow(t)}, TotalPages: 1}},
		bithumbRows: []map[string]any{bithumbFixtureRow(t)}, bithumbTickers: map[string]bool{"STABLE": true},
	}
	src := testSource(store, fetcher, fixedClock(received), 4)
	cursor, _, err := src.Poll(context.Background(), nil)
	if err != nil {
		t.Fatal(err)
	}
	var stateAfter map[string]CursorEntry
	if err := json.Unmarshal(cursor, &stateAfter); err != nil {
		t.Fatal(err)
	}
	if stateAfter[UpbitSource].NewestSourceEventID != "88001" || stateAfter[BithumbSource].NewestSourceEventID != "23001" {
		t.Fatalf("cursor %+v", stateAfter)
	}
	if stateAfter[UpbitSource].LastSuccessAt == "" {
		t.Fatal("missing last_success_at")
	}
	failing := &fakeFetcher{
		upbitErr:    transportError("timeout", "provider request failed"),
		bithumbRows: []map[string]any{bithumbFixtureRow(t)}, bithumbTickers: map[string]bool{"STABLE": true},
	}
	src2 := testSource(store, failing, fixedClock(received.Add(time.Hour)), 4)
	cursor, _, err = src2.Poll(context.Background(), cursor)
	if err == nil {
		t.Fatal("expected provider error")
	}
	var after map[string]CursorEntry
	if err := json.Unmarshal(cursor, &after); err != nil {
		t.Fatal(err)
	}
	if after[UpbitSource].NewestSourceEventID != "88001" || after[UpbitSource].LastError != KindTransport {
		t.Fatalf("failed provider cursor %+v", after[UpbitSource])
	}
}

func TestUpbitUniverseLookupFailureDoesNotPreventBithumbCollection(t *testing.T) {
	state := newFakeState("STABLE")
	store := &fakeStore{state: state, tickersErr: storeError("read Upbit universe failed")}
	fetcher := &fakeFetcher{
		upbitPages:  map[int]UpbitPage{1: {Notices: []map[string]any{upbitFixtureRow(t)}, TotalPages: 1}},
		bithumbRows: []map[string]any{bithumbFixtureRow(t)}, bithumbTickers: map[string]bool{"STABLE": true},
	}
	src := testSource(store, fetcher, fixedClock(received), 4)
	cursor, summary, err := src.Poll(context.Background(), nil)
	if err == nil {
		t.Fatal("expected Upbit setup error")
	}
	reports := providerReports(t, summary)
	if reports[UpbitSource].Error == nil || *reports[UpbitSource].Error != KindStore || reports[UpbitSource].Inserted != 0 {
		t.Fatalf("upbit report %+v", reports[UpbitSource])
	}
	if reports[BithumbSource].Inserted != 1 || reports[BithumbSource].Error != nil {
		t.Fatalf("bithumb report %+v", reports[BithumbSource])
	}
	if store.commits != 1 || store.rollbacks != 1 {
		t.Fatalf("commits %d rollbacks %d", store.commits, store.rollbacks)
	}
	var parsed map[string]CursorEntry
	if err := json.Unmarshal(cursor, &parsed); err != nil {
		t.Fatal(err)
	}
	if parsed[UpbitSource].LastError != KindStore || parsed[BithumbSource].NewestSourceEventID != "23001" || parsed[BithumbSource].LastSuccessAt == "" {
		t.Fatalf("cursor %+v", parsed)
	}
	if len(fetcher.pagesCalled) != 0 {
		t.Fatalf("upbit fetched despite setup error: %v", fetcher.pagesCalled)
	}
}

type testBudgetClock struct{ now time.Time }

func (c *testBudgetClock) Now() time.Time { return c.now }

func TestHourLongUpbitCooldownDoesNotStallBithumb(t *testing.T) {
	clock := &testBudgetClock{now: received}
	limiter, err := newLimiter(clock)
	if err != nil {
		t.Fatal(err)
	}
	limiter.Observe(upbitKey, ratebudget.Outcome{StatusCode: http.StatusTooManyRequests, RetryAfter: time.Hour})
	var transportCalls []string
	httpClient := testClient(func(req *http.Request) (*http.Response, error) {
		transportCalls = append(transportCalls, req.URL.Host+req.URL.Path)
		switch req.URL.Host + req.URL.Path {
		case "api.bithumb.com/v1/market/all":
			return response(200, "application/json", `[{"market":"KRW-STABLE"}]`), nil
		case "feed-api.bithumb.com/v1/notices":
			return response(200, "application/json", string(readFixture(t, "bithumb_notices.json"))), nil
		default:
			t.Errorf("unexpected request during cooldown: %s", req.URL.String())
			return response(500, "application/json", "{}"), nil
		}
	}, &BudgetPacer{Limiter: limiter, Sleep: func(context.Context, time.Duration) error {
		t.Fatal("bounded pacing must not sleep through a long cooldown")
		return nil
	}})
	state := newFakeState("STABLE")
	store := &fakeStore{state: state}
	src := NewSource(httpClient, store, 4, fixedClock(received), nil)
	cursor, summary, err := src.Poll(context.Background(), nil)
	if err == nil {
		t.Fatal("expected Upbit rate limit error")
	}
	reports := providerReports(t, summary)
	if reports[UpbitSource].Error == nil || *reports[UpbitSource].Error != KindTransport || reports[UpbitSource].Fetched != 0 {
		t.Fatalf("upbit report %+v", reports[UpbitSource])
	}
	if reports[BithumbSource].Inserted != 1 || reports[BithumbSource].Error != nil {
		t.Fatalf("bithumb report %+v", reports[BithumbSource])
	}
	for _, called := range transportCalls {
		if called == "api-manager.upbit.com/api/v1/announcements" {
			t.Fatalf("upbit HTTP request escaped the limiter: %v", transportCalls)
		}
	}
	var parsed map[string]CursorEntry
	if err := json.Unmarshal(cursor, &parsed); err != nil {
		t.Fatal(err)
	}
	if parsed[UpbitSource].LastError != KindTransport || parsed[BithumbSource].NewestSourceEventID != "23001" || parsed[BithumbSource].LastSuccessAt == "" {
		t.Fatalf("cursor %+v", parsed)
	}
	var refusal *ratebudget.Refusal
	if err := limiter.Acquire(upbitKey); !errors.As(err, &refusal) || refusal.RetryAfter < 50*time.Minute {
		t.Fatalf("cooldown was not retained: %v", err)
	}
}

func itoa(n int) string {
	// small local helper keeps tests self-contained
	if n == 0 {
		return "0"
	}
	var buf [20]byte
	i := len(buf)
	for n > 0 {
		i--
		buf[i] = byte('0' + n%10)
		n /= 10
	}
	return string(buf[i:])
}
