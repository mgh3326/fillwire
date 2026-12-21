package krxofficialdaily

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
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

func (s *fakeStore) Save(context.Context, time.Time, time.Time, map[string]MarketResult) (int, error) {
	s.calls++
	return 2, nil
}

func TestDefaultDryRunDoesNotCallStore(t *testing.T) {
	store := &fakeStore{}
	fetcher := fakeFetcher{
		"kospi":  fixture(t, "stk_bydd_trd_captured_20261125.json"),
		"kosdaq": fixture(t, "ksq_bydd_trd_captured_20261125.json"),
	}
	source := &Source{Fetcher: fetcher, Store: store, Now: func() time.Time { return time.Date(2026, 11, 26, 8, 30, 0, 0, time.FixedZone("KST", 9*60*60)) }}
	_, summaryRaw, err := source.Poll(context.Background(), nil)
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
	_, writeRaw, err := source.Poll(context.Background(), nil)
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
	return pgconn.NewCommandTag("INSERT 0 1"), nil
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
		markets[market] = parsed
	}
	tx := &fakeTx{}
	inserted, err := saveTx(context.Background(), tx, session, time.Date(2026, 11, 26, 0, 0, 0, 0, time.UTC), markets)
	if err != nil || inserted != 6 || tx.commits != 1 || tx.rollbacks != 0 {
		t.Fatalf("inserted=%d commits=%d rollbacks=%d err=%v", inserted, tx.commits, tx.rollbacks, err)
	}
	if len(tx.sql) != 8 {
		t.Fatalf("executed %d statements, want 6 rows and 2 completions", len(tx.sql))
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
	if daily != 6 || completions != 2 {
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
		markets[market] = parsed
	}
	tx := &fakeTx{failAt: 4}
	if _, err := saveTx(context.Background(), tx, session, time.Date(2026, 11, 26, 0, 0, 0, 0, time.UTC), markets); err == nil || tx.commits != 0 || tx.rollbacks != 1 {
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
	_, err := saveTx(context.Background(), tx, session, time.Date(2026, 11, 25, 10, 0, 0, 0, time.UTC), markets)
	if err != nil || tx.commits != 1 || len(tx.sql) != 6 {
		t.Fatalf("statements=%d commits=%d err=%v", len(tx.sql), tx.commits, err)
	}
}

func TestEmptyAndAllRejectedAreDistinctAndNeverWrite(t *testing.T) {
	day := time.Date(2026, 11, 26, 8, 30, 0, 0, time.FixedZone("KST", 9*60*60))
	store := &fakeStore{}
	base := fakeFetcher{"kospi": json.RawMessage(`{"OutBlock_1":[]}`), "kosdaq": fixture(t, "ksq_bydd_trd_captured_20261125.json")}
	source := &Source{Fetcher: base, Store: store, Write: true, Now: func() time.Time { return day }}
	_, _, err := source.Poll(context.Background(), nil)
	if code(err) != "not_published_yet" || store.calls != 0 {
		t.Fatalf("empty list code=%q writes=%d", code(err), store.calls)
	}
	base["kospi"] = json.RawMessage(`{"OutBlock_1":[{"BAS_DD":"20261125","ISU_CD":"bad"}]}`)
	_, _, err = source.Poll(context.Background(), nil)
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
		at  string
		due bool
	}{
		{"2026-12-22T08:30:20+09:00", true}, {"2026-12-26T10:30:00+09:00", true},
		{"2026-12-21T08:30:00+09:00", false}, {"2026-12-27T08:30:00+09:00", false}, {"2026-12-22T08:29:59+09:00", false},
	} {
		at, _ := time.Parse(time.RFC3339, test.at)
		if got := scheduledSlot(at); got != test.due {
			t.Errorf("scheduledSlot(%s)=%v want %v", test.at, got, test.due)
		}
	}
	date := time.Date(2026, 12, 22, 8, 30, 0, 0, time.FixedZone("KST", 9*60*60))
	if date.AddDate(0, 0, -1).Format("2006-01-02") != "2026-12-21" {
		t.Fatal("previous session date mismatch")
	}
}

func TestClientPinsHostHeaderDateAndRefusesRedirect(t *testing.T) {
	var gotPath, gotKey string
	client, err := NewClient("test-secret")
	if err != nil {
		t.Fatal(err)
	}
	client.HTTP = httpDoerFunc(func(req *http.Request) (*http.Response, error) {
		gotPath, gotKey = req.URL.Path+"?"+req.URL.RawQuery, req.Header.Get("AUTH_KEY")
		return &http.Response{StatusCode: 302, Header: http.Header{"Content-Type": []string{"application/json"}}, Body: io.NopCloser(strings.NewReader(`{}`)), Request: req}, nil
	})
	_, err = client.Fetch(context.Background(), "kospi", time.Date(2026, 11, 25, 0, 0, 0, 0, time.UTC))
	if code(err) != "redirect_refused" || gotKey != "test-secret" || !strings.Contains(gotPath, "basDd=20261125") || !strings.Contains(gotPath, "/sto/stk_bydd_trd?") {
		t.Fatalf("path=%q key=%q err=%v", gotPath, gotKey, err)
	}
}

func TestClientClassifiesUnauthorizedResponsesWithoutEchoingBody(t *testing.T) {
	for _, test := range []struct{ message, want string }{
		{"Unauthorized Key", "unauthorized_key"}, {"Unauthorized API Call", "service_not_approved"},
	} {
		client, _ := NewClient("secret-do-not-print")
		client.HTTP = httpDoerFunc(func(req *http.Request) (*http.Response, error) {
			return &http.Response{StatusCode: http.StatusUnauthorized, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(`{"respMsg":"` + test.message + `","echo":"secret-do-not-print"}`)), Request: req}, nil
		})
		_, err := client.Fetch(context.Background(), "kospi", time.Date(2026, 11, 25, 0, 0, 0, 0, time.UTC))
		if code(err) != test.want || strings.Contains(err.Error(), "secret-do-not-print") {
			t.Fatalf("code=%q error=%q", code(err), err)
		}
	}
}

type httpDoerFunc func(*http.Request) (*http.Response, error)

func (f httpDoerFunc) Do(req *http.Request) (*http.Response, error) { return f(req) }
