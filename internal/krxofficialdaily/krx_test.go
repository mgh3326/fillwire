package krxofficialdaily

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/mgh3326/fillwire/internal/eventscheduler"
)

func fixture(t *testing.T, name string) json.RawMessage {
	t.Helper()
	data, err := os.ReadFile(filepath.Join("testdata", name))
	if err != nil {
		t.Fatal(err)
	}
	return data
}

func TestCapturedFixturesParseWithExactDecimalsAndZeroVolume(t *testing.T) {
	session := time.Date(2026, 11, 25, 0, 0, 0, 0, time.UTC)
	for _, test := range []struct{ market, file string }{
		{"kospi", "stk_bydd_trd_captured_20261125.json"},
		{"kosdaq", "ksq_bydd_trd_captured_20261125.json"},
	} {
		parsed, err := Parse(fixture(t, test.file), test.market, session)
		if err != nil || len(parsed.Rows) != 3 {
			t.Fatalf("%s parse rows=%d err=%v", test.market, len(parsed.Rows), err)
		}
		if parsed.Rows[0].SessionDate.Format("2006-01-02") != "2026-11-25" || parsed.Rows[0].Source != sourceName {
			t.Fatalf("unexpected row identity: %+v", parsed.Rows[0])
		}
		if test.market == "kospi" && (parsed.Rows[0].ClosePrice == nil || *parsed.Rows[0].ClosePrice != "170700" || parsed.Rows[0].TradeValue == nil || *parsed.Rows[0].TradeValue != "3810252743750") {
			t.Fatalf("decimal text was not preserved: %+v", parsed.Rows[0])
		}
		t.Logf("fixture %s parsed rows=%d rejected=%d checks=pass", test.file, len(parsed.Rows), len(parsed.Rejected))
		if parsed.Rows[1].FullDayZero == nil || !*parsed.Rows[1].FullDayZero {
			t.Fatalf("zero volume was not derived: %+v", parsed.Rows[1])
		}
	}
	parsed, err := Parse(fixture(t, "stk_bydd_trd_synthetic_alnum_20261125.json"), "kospi", session)
	if err != nil || len(parsed.Rows) != 1 || parsed.Rows[0].Symbol != "0256C0" {
		t.Fatalf("alphanumeric symbol parse: %+v err=%v", parsed, err)
	}
	t.Logf("fixture stk_bydd_trd_synthetic_alnum_20261125.json parsed rows=%d rejected=%d checks=pass", len(parsed.Rows), len(parsed.Rejected))
}

func TestParseRejectReasonsAndFieldReasons(t *testing.T) {
	payload := json.RawMessage(`{"OutBlock_1":[
{"BAS_DD":"20261125","ISU_CD":"bad","TDD_CLSPRC":"1"},
{"BAS_DD":"20261124","ISU_CD":"005930"},
{"BAS_DD":"20261125","ISU_CD":"005930","TDD_OPNPRC":"","TDD_HGPRC":"x","TDD_LWPRC":"-1","TDD_CLSPRC":"NaN","ACC_TRDVOL":"0"},
{"BAS_DD":"20261125","ISU_CD":"005930","TDD_CLSPRC":"2"}]}`)
	parsed, err := Parse(payload, "kospi", time.Date(2026, 11, 25, 0, 0, 0, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	if len(parsed.Rows) != 1 || parsed.Rejected["symbol_not_short_code"] != 1 || parsed.Rejected["bas_dd_mismatch"] != 1 || parsed.Rejected["duplicate_symbol"] != 1 {
		t.Fatalf("unexpected parse counts: %+v", parsed)
	}
	row := parsed.Rows[0]
	want := map[string]string{"open_price": "empty", "high_price": "unparsable", "low_price": "negative", "close_price": "unparsable", "listed_shares": "missing"}
	for key, reason := range want {
		if row.FieldReasons[key] != reason {
			t.Errorf("%s reason=%q want %q", key, row.FieldReasons[key], reason)
		}
	}
}

func TestParseRejectsMalformedOutBlockRows(t *testing.T) {
	for _, payload := range []string{`{"OutBlock_1":[null]}`, `{"OutBlock_1":["row"]}`, `{"OutBlock_1":null}`} {
		if _, err := Parse(json.RawMessage(payload), "kospi", time.Date(2026, 11, 25, 0, 0, 0, 0, time.UTC)); err == nil {
			t.Errorf("accepted malformed payload %s", payload)
		}
	}
}

type fakeFetcher map[string]json.RawMessage

func (f fakeFetcher) Fetch(_ context.Context, market string, _ time.Time) (json.RawMessage, error) {
	return f[market], nil
}

type fakeStore struct{ calls int }

func (s *fakeStore) Save(context.Context, time.Time, map[string]MarketResult) (int, error) {
	s.calls++
	return 2, nil
}

type captureStore struct {
	fakeStore
	markets map[string]MarketResult
}

func (s *captureStore) Save(_ context.Context, _ time.Time, markets map[string]MarketResult) (int, error) {
	s.calls++
	s.markets = markets
	return 0, nil
}

type advancingFetcher struct {
	now  time.Time
	data map[string]json.RawMessage
}

func (f *advancingFetcher) Fetch(_ context.Context, market string, _ time.Time) (json.RawMessage, error) {
	f.now = f.now.Add(20 * time.Second)
	return f.data[market], nil
}

func TestDefaultDryRunDoesNotCallStore(t *testing.T) {
	store := &fakeStore{}
	fetcher := fakeFetcher{
		"kospi":  fixture(t, "stk_bydd_trd_captured_20261125.json"),
		"kosdaq": fixture(t, "ksq_bydd_trd_captured_20261125.json"),
	}
	source := &Source{Fetcher: fetcher, Store: store, Now: func() time.Time { return time.Date(2026, 11, 26, 8, 30, 0, 0, time.FixedZone("KST", 9*60*60)) }}
	slot := time.Date(2026, 11, 26, 8, 30, 0, 0, time.FixedZone("KST", 9*60*60))
	ctx := eventscheduler.WithScheduledSlot(context.Background(), slot)
	_, summaryRaw, err := source.Poll(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	summary := summaryRaw.(Summary)
	if summary.Status != "ok" || summary.Markets["kospi"].Rows != 3 {
		t.Fatalf("summary %+v", summary)
	}
	if store.calls != 0 {
		t.Fatalf("dry-run called store %d times", store.calls)
	}
	source.Write = true
	_, writeRaw, err := source.Poll(ctx, nil)
	if err != nil || store.calls != 1 || writeRaw.(Summary).Inserted == nil || *writeRaw.(Summary).Inserted != 2 {
		t.Fatalf("explicit write calls=%d summary=%+v err=%v", store.calls, writeRaw, err)
	}
}

type fakeTx struct {
	sql       []string
	commits   int
	rollbacks int
	failAt    int
}

func (tx *fakeTx) Exec(_ context.Context, sql string, _ ...any) (pgconn.CommandTag, error) {
	tx.sql = append(tx.sql, sql)
	if tx.failAt > 0 && len(tx.sql) == tx.failAt {
		return pgconn.CommandTag{}, errors.New("write failed")
	}
	return pgconn.NewCommandTag("INSERT 0 " + strconv.Itoa(strings.Count(sql, "),(")+1)), nil
}
func (tx *fakeTx) Commit(context.Context) error   { tx.commits++; return nil }
func (tx *fakeTx) Rollback(context.Context) error { tx.rollbacks++; return nil }

func TestWriterUsesOneInsertOnlyTransactionForRowsAndCompletions(t *testing.T) {
	session := time.Date(2026, 11, 25, 0, 0, 0, 0, time.UTC)
	markets := map[string]MarketResult{}
	for market, file := range map[string]string{"kospi": "stk_bydd_trd_captured_20261125.json", "kosdaq": "ksq_bydd_trd_captured_20261125.json"} {
		parsed, err := Parse(fixture(t, file), market, session)
		if err != nil {
			t.Fatal(err)
		}
		parsed.ReceivedAt = time.Date(2026, 11, 26, 0, 0, 0, 0, time.UTC)
		markets[market] = parsed
	}
	tx := &fakeTx{}
	inserted, err := saveTx(context.Background(), tx, session, markets)
	if err != nil || inserted != 6 || tx.commits != 1 || tx.rollbacks != 0 {
		t.Fatalf("inserted=%d commits=%d rollbacks=%d err=%v", inserted, tx.commits, tx.rollbacks, err)
	}
	if len(tx.sql) != 4 {
		t.Fatalf("executed %d statements, want 2 batched row inserts and 2 completions", len(tx.sql))
	}
	daily, completions := 0, 0
	for _, statement := range tx.sql {
		if strings.Contains(statement, "krx_official_daily_market_completions") {
			completions++
			if !strings.Contains(statement, "ON CONFLICT (session_date, market, first_received_at) DO NOTHING") {
				t.Fatalf("completion insert is not insert-only: %s", statement)
			}
		} else {
			daily++
			if !strings.Contains(statement, "ON CONFLICT (symbol, session_date) DO NOTHING") {
				t.Fatalf("daily insert is not insert-only: %s", statement)
			}
		}
	}
	if daily != 2 || completions != 2 {
		t.Fatalf("daily=%d completion=%d", daily, completions)
	}
}

func TestWriterRollsBackRowsWhenCompletionInsertFails(t *testing.T) {
	session := time.Date(2026, 11, 25, 0, 0, 0, 0, time.UTC)
	markets := map[string]MarketResult{}
	for market, file := range map[string]string{"kospi": "stk_bydd_trd_captured_20261125.json", "kosdaq": "ksq_bydd_trd_captured_20261125.json"} {
		parsed, err := Parse(fixture(t, file), market, session)
		if err != nil {
			t.Fatal(err)
		}
		parsed.ReceivedAt = time.Date(2026, 11, 26, 0, 0, 0, 0, time.UTC)
		markets[market] = parsed
	}
	tx := &fakeTx{failAt: 2}
	if _, err := saveTx(context.Background(), tx, session, markets); err == nil || tx.commits != 0 || tx.rollbacks != 1 {
		t.Fatalf("err=%v commits=%d rollbacks=%d", err, tx.commits, tx.rollbacks)
	}
}

func TestWriterOmitsCompletionUntilAfterSessionDay(t *testing.T) {
	session := time.Date(2026, 11, 25, 0, 0, 0, 0, time.UTC)
	markets := map[string]MarketResult{}
	for market, file := range map[string]string{"kospi": "stk_bydd_trd_captured_20261125.json", "kosdaq": "ksq_bydd_trd_captured_20261125.json"} {
		parsed, err := Parse(fixture(t, file), market, session)
		if err != nil {
			t.Fatal(err)
		}
		markets[market] = parsed
	}
	tx := &fakeTx{}
	for market, result := range markets {
		result.ReceivedAt = time.Date(2026, 11, 25, 10, 0, 0, 0, time.UTC)
		markets[market] = result
	}
	_, err := saveTx(context.Background(), tx, session, markets)
	if err != nil || tx.commits != 1 || len(tx.sql) != 2 {
		t.Fatalf("statements=%d commits=%d err=%v", len(tx.sql), tx.commits, err)
	}
}

func TestWriterBatchesFullMarketResponse(t *testing.T) {
	session := time.Date(2026, 11, 25, 0, 0, 0, 0, time.UTC)
	received := time.Date(2026, 11, 26, 0, 0, 0, 0, time.UTC)
	rows := make([]Row, 2800)
	for i := range rows {
		rows[i] = Row{Symbol: fmt.Sprintf("%06d", i), Market: "kospi", SessionDate: session}
	}
	markets := map[string]MarketResult{
		"kospi": {Status: "ok", Rows: rows, ReceivedAt: received},
	}
	tx := &fakeTx{}
	inserted, err := saveTx(context.Background(), tx, session, markets)
	if err != nil || inserted != len(rows) || tx.commits != 1 || len(tx.sql) != 13 {
		t.Fatalf("inserted=%d statements=%d commits=%d err=%v", inserted, len(tx.sql), tx.commits, err)
	}
}

func TestEmptyAndAllRejectedAreDistinctAndNeverWrite(t *testing.T) {
	day := time.Date(2026, 11, 26, 8, 30, 0, 0, time.FixedZone("KST", 9*60*60))
	store := &fakeStore{}
	base := fakeFetcher{"kospi": json.RawMessage(`{"OutBlock_1":[]}`), "kosdaq": fixture(t, "ksq_bydd_trd_captured_20261125.json")}
	source := &Source{Fetcher: base, Store: store, Write: true, Now: func() time.Time { return day }}
	ctx := eventscheduler.WithScheduledSlot(context.Background(), day)
	_, _, err := source.Poll(ctx, nil)
	if code(err) != "not_published_yet" || store.calls != 0 {
		t.Fatalf("empty list code=%q writes=%d", code(err), store.calls)
	}
	base["kospi"] = json.RawMessage(`{"OutBlock_1":[{"BAS_DD":"20261125","ISU_CD":"bad"}]}`)
	_, _, err = source.Poll(ctx, nil)
	if code(err) != "all_rows_rejected" || store.calls != 0 {
		t.Fatalf("rejected list code=%q writes=%d", code(err), store.calls)
	}
}

func code(err error) string {
	var codedErr interface{ Code() string }
	if errors.As(err, &codedErr) {
		return codedErr.Code()
	}
	return ""
}

func TestScheduleUsesTuesdayThroughSaturdayAndPreviousDate(t *testing.T) {
	for _, test := range []struct {
		at   string
		next string
	}{
		{"2026-12-22T08:30:20+09:00", "2026-12-22T10:30:00+09:00"}, {"2026-12-26T10:30:00+09:00", "2026-12-29T08:30:00+09:00"},
		{"2026-12-21T08:30:00+09:00", "2026-12-22T08:30:00+09:00"}, {"2026-12-27T08:30:00+09:00", "2026-12-29T08:30:00+09:00"}, {"2026-12-22T08:29:59+09:00", "2026-12-22T08:30:00+09:00"},
	} {
		at, _ := time.Parse(time.RFC3339, test.at)
		if got := (&Source{}).NextPoll(at); got.Format(time.RFC3339) != test.next {
			t.Errorf("NextPoll(%s)=%s want %s", test.at, got.Format(time.RFC3339), test.next)
		}
	}
	date := time.Date(2026, 12, 22, 8, 30, 0, 0, time.FixedZone("KST", 9*60*60))
	if date.AddDate(0, 0, -1).Format("2006-01-02") != "2026-12-21" {
		t.Fatal("previous session date mismatch")
	}
}

func TestPollRequiresSchedulerSlotAndRecordsPerMarketReceipt(t *testing.T) {
	slot := time.Date(2026, 11, 26, 8, 30, 0, 0, time.FixedZone("KST", 9*60*60))
	fetcher := &advancingFetcher{now: slot, data: fakeFetcher{
		"kospi":  fixture(t, "stk_bydd_trd_captured_20261125.json"),
		"kosdaq": fixture(t, "ksq_bydd_trd_captured_20261125.json"),
	}}
	store := &captureStore{}
	source := &Source{Fetcher: fetcher, Store: store, Write: true, Now: func() time.Time { return fetcher.now }}
	if _, _, err := source.Poll(context.Background(), nil); code(err) != "scheduled_slot_missing" {
		t.Fatalf("poll without slot code=%q", code(err))
	}
	ctx := eventscheduler.WithScheduledSlot(context.Background(), slot)
	if _, _, err := source.Poll(ctx, nil); err != nil {
		t.Fatal(err)
	}
	first, second := store.markets["kospi"].ReceivedAt, store.markets["kosdaq"].ReceivedAt
	if !first.Equal(slot.Add(20*time.Second).UTC()) || !second.Equal(slot.Add(40*time.Second).UTC()) {
		t.Fatalf("market receipt times kospi=%s kosdaq=%s", first, second)
	}
}

func TestOpenPingErrorCodePreservesWrongRole(t *testing.T) {
	if got := openPingErrorCode(coded("wrong_role")); got != "wrong_role" {
		t.Fatalf("wrong role mapped to %q", got)
	}
	if got := openPingErrorCode(errors.New("offline")); got != "database_connect" {
		t.Fatalf("transport mapped to %q", got)
	}
}

// forgetPacer drops the process-wide pacing state for key so the next user starts cold.
func forgetPacer(key string) {
	requestPacers.Lock()
	defer requestPacers.Unlock()
	delete(requestPacers.byKey, key)
}

// isolatedClient builds a constructed Client whose pacing state starts cold and is
// dropped when the test ends, so no test sees spacing left behind by another test or run.
func isolatedClient(t *testing.T, key string) *Client {
	t.Helper()
	key = strings.TrimSpace(key)
	forgetPacer(key)
	t.Cleanup(func() { forgetPacer(key) })
	client, err := NewClient(key)
	if err != nil {
		t.Fatal(err)
	}
	return client
}

func TestClientPinsHostHeaderDateAndRefusesRedirect(t *testing.T) {
	var gotPath, gotKey string
	client := isolatedClient(t, "test-secret")
	client.HTTP = httpDoerFunc(func(req *http.Request) (*http.Response, error) {
		gotPath, gotKey = req.URL.Path+"?"+req.URL.RawQuery, req.Header.Get("AUTH_KEY")
		return &http.Response{StatusCode: 302, Header: http.Header{"Content-Type": []string{"application/json"}}, Body: io.NopCloser(strings.NewReader(`{}`)), Request: req}, nil
	})
	_, err := client.Fetch(context.Background(), "kospi", time.Date(2026, 11, 25, 0, 0, 0, 0, time.UTC))
	if code(err) != "redirect_refused" || gotKey != "test-secret" || !strings.Contains(gotPath, "basDd=20261125") || !strings.Contains(gotPath, "/sto/stk_bydd_trd?") {
		t.Fatalf("path=%q key=%q err=%v", gotPath, gotKey, err)
	}
}

func TestClientPacesRequestsForSharedAuthKey(t *testing.T) {
	now := time.Date(2026, 11, 26, 0, 0, 0, 0, time.UTC)
	var waits []time.Duration
	var requestTimes []time.Time
	client := isolatedClient(t, " shared-pacer-test-key ")
	otherClient, err := NewClient("shared-pacer-test-key")
	if err != nil {
		t.Fatal(err)
	}
	if client.pacer != otherClient.pacer {
		t.Fatal("clients with the same normalized auth key do not share pacing state")
	}
	client.pacer.now = func() time.Time { return now }
	client.pacer.wait = func(_ context.Context, delay time.Duration) error {
		waits = append(waits, delay)
		now = now.Add(delay)
		return nil
	}
	client.HTTP = httpDoerFunc(func(req *http.Request) (*http.Response, error) {
		requestTimes = append(requestTimes, now)
		now = now.Add(300 * time.Millisecond) // simulate a cold connection before the attempt returns
		return &http.Response{StatusCode: http.StatusOK, Header: http.Header{"Content-Type": []string{"application/json"}}, Body: io.NopCloser(strings.NewReader(`{"OutBlock_1":[]}`)), Request: req}, nil
	})
	otherClient.HTTP = httpDoerFunc(func(req *http.Request) (*http.Response, error) {
		requestTimes = append(requestTimes, now)
		return &http.Response{StatusCode: http.StatusOK, Header: http.Header{"Content-Type": []string{"application/json"}}, Body: io.NopCloser(strings.NewReader(`{"OutBlock_1":[]}`)), Request: req}, nil
	})
	day := time.Date(2026, 11, 25, 0, 0, 0, 0, time.UTC)
	if _, err := client.Fetch(context.Background(), "kospi", day); err != nil {
		t.Fatalf("fetch kospi: %v", err)
	}
	if _, err := otherClient.Fetch(context.Background(), "kosdaq", day); err != nil {
		t.Fatalf("fetch kosdaq: %v", err)
	}
	if len(waits) != 1 || waits[0] != time.Second {
		t.Fatalf("waits=%v, want one one-second wait", waits)
	}
	if len(requestTimes) != 2 || requestTimes[1].Sub(requestTimes[0]) < time.Second {
		t.Fatalf("request times=%v, want at least one second apart", requestTimes)
	}
	if gap := requestTimes[1].Sub(requestTimes[0]); gap != 1300*time.Millisecond {
		t.Fatalf("request gap=%s, want 1.3s (300ms attempt plus 1s cooldown)", gap)
	}
}

func TestClientPacingAdmissionObservesContextCancellation(t *testing.T) {
	client := isolatedClient(t, "queued-cancel-test-key")
	started := make(chan struct{})
	release := make(chan struct{})
	var calls int
	client.HTTP = httpDoerFunc(func(req *http.Request) (*http.Response, error) {
		calls++
		close(started)
		<-release
		return &http.Response{StatusCode: http.StatusOK, Header: http.Header{"Content-Type": []string{"application/json"}}, Body: io.NopCloser(strings.NewReader(`{"OutBlock_1":[]}`)), Request: req}, nil
	})
	day := time.Date(2026, 11, 25, 0, 0, 0, 0, time.UTC)
	firstDone := make(chan error, 1)
	go func() {
		_, fetchErr := client.Fetch(context.Background(), "kospi", day)
		firstDone <- fetchErr
	}()
	<-started
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := client.Fetch(ctx, "kosdaq", day); code(err) != "request_failed" {
		t.Fatalf("canceled queued Fetch error=%v, want request_failed", err)
	}
	close(release)
	if err := <-firstDone; err != nil {
		t.Fatalf("first Fetch: %v", err)
	}
	if calls != 1 {
		t.Fatalf("HTTP.Do calls=%d, want only first request", calls)
	}
}

func TestClientClassifiesUnauthorizedResponsesWithoutEchoingBody(t *testing.T) {
	for _, test := range []struct{ message, want string }{
		{"Unauthorized Key", "unauthorized_key"}, {"Unauthorized API Call", "service_not_approved"},
	} {
		client := isolatedClient(t, "secret-do-not-print")
		client.HTTP = httpDoerFunc(func(req *http.Request) (*http.Response, error) {
			return &http.Response{StatusCode: http.StatusUnauthorized, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(`{"respMsg":"` + test.message + `","echo":"secret-do-not-print"}`)), Request: req}, nil
		})
		_, err := client.Fetch(context.Background(), "kospi", time.Date(2026, 11, 25, 0, 0, 0, 0, time.UTC))
		if code(err) != test.want || strings.Contains(err.Error(), "secret-do-not-print") {
			t.Fatalf("code=%q error=%q", code(err), err)
		}
	}
}

func TestLiteralClientWithoutPacerFetches(t *testing.T) {
	const key = "literal-fetch-test-key"
	forgetPacer(key)
	t.Cleanup(func() { forgetPacer(key) })
	var calls int
	client := &Client{key: key, HTTP: httpDoerFunc(func(req *http.Request) (*http.Response, error) {
		calls++
		return &http.Response{StatusCode: http.StatusOK, Header: http.Header{"Content-Type": []string{"application/json"}}, Body: io.NopCloser(strings.NewReader(`{"OutBlock_1":[]}`)), Request: req}, nil
	})}
	if _, err := client.Fetch(context.Background(), "kospi", time.Date(2026, 11, 25, 0, 0, 0, 0, time.UTC)); err != nil {
		t.Fatalf("literal client Fetch: %v", err)
	}
	if calls != 1 {
		t.Fatalf("HTTP.Do calls=%d, want 1", calls)
	}
}

func TestLiteralAndConstructedClientsShareSpacingForKey(t *testing.T) {
	const key = "literal-shared-pacer-test-key"
	forgetPacer(key)
	t.Cleanup(func() { forgetPacer(key) })
	now := time.Date(2026, 11, 26, 0, 0, 0, 0, time.UTC)
	var waits []time.Duration
	shared := pacerForKey(key)
	shared.now = func() time.Time { return now }
	shared.wait = func(_ context.Context, delay time.Duration) error {
		waits = append(waits, delay)
		now = now.Add(delay)
		return nil
	}
	doer := httpDoerFunc(func(req *http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: http.StatusOK, Header: http.Header{"Content-Type": []string{"application/json"}}, Body: io.NopCloser(strings.NewReader(`{"OutBlock_1":[]}`)), Request: req}, nil
	})
	literal := &Client{key: key, HTTP: doer}
	constructed, err := NewClient(key)
	if err != nil {
		t.Fatal(err)
	}
	constructed.HTTP = doer
	day := time.Date(2026, 11, 25, 0, 0, 0, 0, time.UTC)
	if _, err := literal.Fetch(context.Background(), "kospi", day); err != nil {
		t.Fatalf("literal Fetch: %v", err)
	}
	if _, err := constructed.Fetch(context.Background(), "kosdaq", day); err != nil {
		t.Fatalf("constructed Fetch: %v", err)
	}
	if len(waits) != 1 || waits[0] != time.Second {
		t.Fatalf("waits=%v, want one one-second wait between literal and constructed clients", waits)
	}
}

type httpDoerFunc func(*http.Request) (*http.Response, error)

func (f httpDoerFunc) Do(req *http.Request) (*http.Response, error) { return f(req) }
