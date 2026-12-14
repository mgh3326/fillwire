package kiwoomchart

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/mgh3326/fillwire/internal/kst"
	"github.com/mgh3326/fillwire/internal/marketminute"
	"github.com/mgh3326/fillwire/internal/ratebudget"
	"github.com/mgh3326/fillwire/internal/sourcepool"
	"github.com/mgh3326/fillwire/internal/sourcepool/guard"
)

type roundTrip func(*http.Request) (*http.Response, error)

func (f roundTrip) RoundTrip(request *http.Request) (*http.Response, error) { return f(request) }

type recorded struct {
	method, url, apiID, auth string
	body                     map[string]string
}

// recorder answers every request from answer and records what was sent.
type recorder struct {
	mu       sync.Mutex
	requests []recorded
	answer   func(*http.Request) *http.Response
}

func (r *recorder) client() *http.Client {
	return &http.Client{Transport: roundTrip(func(request *http.Request) (*http.Response, error) {
		raw, _ := io.ReadAll(request.Body)
		body := map[string]string{}
		_ = json.Unmarshal(raw, &body)
		r.mu.Lock()
		r.requests = append(r.requests, recorded{method: request.Method, url: request.URL.String(), apiID: request.Header.Get("api-id"), auth: request.Header.Get("authorization"), body: body})
		r.mu.Unlock()
		response := r.answer(request)
		response.Request = request
		return response, nil
	})}
}

func jsonResponse(status int, body []byte) *http.Response {
	return &http.Response{StatusCode: status, Header: http.Header{"Content-Type": {"application/json"}}, Body: io.NopCloser(bytes.NewReader(body))}
}

func fixture(t *testing.T, name string) []byte {
	t.Helper()
	data, err := os.ReadFile("testdata/" + name)
	if err != nil {
		t.Fatal(err)
	}
	return data
}

type tokens struct {
	mu       sync.Mutex
	issued   []string
	rejected []string
	reads    int
}

func (s *tokens) Token(context.Context) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.reads++
	token := "token-" + string(rune('a'+len(s.rejected)))
	s.issued = append(s.issued, token)
	return token, nil
}

func (s *tokens) Reject(_ context.Context, token string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.rejected = append(s.rejected, token)
}

func calendar(t *testing.T) *marketminute.Calendar {
	t.Helper()
	c, err := marketminute.LoadCalendar([]byte(`{}`))
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func at(hour, minute, second int) time.Time {
	return time.Date(2026, 11, 30, hour, minute, second, 0, kst.Zone)
}

func item() sourcepool.Item {
	return sourcepool.Item{Pool: sourcepool.PoolKRXRegular, Symbol: "005930", Venue: "KRX", From: at(9, 0, 0).UTC(), To: at(9, 30, 0).UTC()}
}

func TestFetchReadsTheMinuteFixtureUnadjustedWithoutDirectionSigns(t *testing.T) {
	rec := &recorder{answer: func(*http.Request) *http.Response { return jsonResponse(200, fixture(t, "ka10080_minute.json")) }}
	source := &Source{Enabled: true, Tokens: &tokens{}, HTTP: rec.client(), Calendar: calendar(t), Clock: func() time.Time { return at(9, 4, 15) }}
	result := source.Fetch(context.Background(), item())
	if result.Err != nil {
		t.Fatal(result.Err)
	}
	if len(rec.requests) != 1 {
		t.Fatalf("sent %d requests, want 1", len(rec.requests))
	}
	sent := rec.requests[0]
	if sent.method != http.MethodPost || sent.url != "https://api.kiwoom.com/api/dostk/chart" || sent.apiID != APIMinute || sent.auth != "Bearer token-a" {
		t.Fatalf("request = %+v", sent)
	}
	want := map[string]string{"stk_cd": "005930", "tic_scope": "1", "upd_stkpc_tp": "0", "base_dt": "20261130"}
	for key, value := range want {
		if sent.body[key] != value {
			t.Fatalf("body[%s] = %q, want %q (body %v)", key, sent.body[key], value, sent.body)
		}
	}
	// 09:04 is still forming at 09:04:15; 09:00-09:03 are closed.
	if len(result.Bars) != 4 {
		t.Fatalf("got %d bars, want 4: %+v", len(result.Bars), result.Bars)
	}
	first, last := result.Bars[0], result.Bars[3]
	if !first.TimeUTC.Equal(at(9, 0, 0)) || first.Open != "79000" || first.High != "79100" || first.Low != "78900" || first.Close != "78900" || first.Volume != "45210" {
		t.Fatalf("first bar %+v", first)
	}
	if !last.TimeUTC.Equal(at(9, 3, 0)) || last.Close != "78850" || last.Source != sourcepool.SourceKiwoom || last.Value != nil {
		t.Fatalf("last bar %+v", last)
	}
}

func TestDisabledSourceSendsNothingAndReadsNoToken(t *testing.T) {
	rec := &recorder{answer: func(*http.Request) *http.Response { t.Fatal("a disabled source sent a request"); return nil }}
	toks := &tokens{}
	source := &Source{Tokens: toks, HTTP: rec.client(), Calendar: calendar(t)}
	result := source.Fetch(context.Background(), item())
	if !errors.Is(result.Err, ErrDisabled) || !result.Local {
		t.Fatalf("Fetch = %+v, want a local ErrDisabled", result)
	}
	if _, daily := source.Daily(context.Background(), "005930", "20261127"); !errors.Is(daily.Err, ErrDisabled) {
		t.Fatalf("Daily err = %v, want ErrDisabled", daily.Err)
	}
	if toks.reads != 0 {
		t.Fatal("a disabled source read a token")
	}
}

func TestOnlyTheTwoChartAPIIDsAreSent(t *testing.T) {
	rec := &recorder{answer: func(*http.Request) *http.Response { t.Fatal("a refused api-id was sent"); return nil }}
	toks := &tokens{}
	source := &Source{Enabled: true, Tokens: toks, HTTP: rec.client()}
	for _, apiID := range []string{"kt10000", "kt10001", "kt00018", "ka10082", "au10001", ""} {
		_, _, _, result := source.post(context.Background(), apiID, map[string]string{}, "", "")
		if !errors.Is(result.Err, ErrAPIID) {
			t.Errorf("api-id %q: err = %v, want ErrAPIID", apiID, result.Err)
		}
	}
	if toks.reads != 0 {
		t.Fatal("a refused api-id read a token")
	}
}

func TestStaleTokenIsRejectedAndRetriedOnce(t *testing.T) {
	calls := 0
	rec := &recorder{answer: func(*http.Request) *http.Response {
		calls++
		if calls == 1 {
			return jsonResponse(200, []byte(`{"return_code": 8005, "return_msg": "token"}`))
		}
		return jsonResponse(200, fixture(t, "ka10080_minute.json"))
	}}
	toks := &tokens{}
	source := &Source{Enabled: true, Tokens: toks, HTTP: rec.client(), Calendar: calendar(t), Clock: func() time.Time { return at(9, 4, 15) }}
	if result := source.Fetch(context.Background(), item()); result.Err != nil {
		t.Fatal(result.Err)
	}
	if len(toks.rejected) != 1 || toks.rejected[0] != "token-a" || rec.requests[1].auth != "Bearer token-b" {
		t.Fatalf("rejected %v, second auth %q", toks.rejected, rec.requests[1].auth)
	}

	calls = 0
	always := &recorder{answer: func(*http.Request) *http.Response {
		return jsonResponse(200, []byte(`{"return_code": 8005}`))
	}}
	source.HTTP = always.client()
	if result := source.Fetch(context.Background(), item()); !errors.Is(result.Err, ErrTokenUnavailable) || len(always.requests) != 2 {
		t.Fatalf("a token refused twice: err %v after %d requests", result.Err, len(always.requests))
	}
}

// auto_trader also saw the stale-token answer as return_code 3 with the code
// in return_msg. Another number that only contains the digits is a refusal.
func TestStaleTokenAnswerInTheMessageIsReissued(t *testing.T) {
	for message, reissued := range map[string]bool{
		"인증에 실패했습니다[8005:Token이 유효하지 않습니다]": true,
		"error 18005": false,
	} {
		calls := 0
		rec := &recorder{answer: func(*http.Request) *http.Response {
			calls++
			if calls == 1 {
				body, _ := json.Marshal(map[string]any{"return_code": 3, "return_msg": message})
				return jsonResponse(200, body)
			}
			return jsonResponse(200, fixture(t, "ka10080_minute.json"))
		}}
		toks := &tokens{}
		source := &Source{Enabled: true, Tokens: toks, HTTP: rec.client(), Calendar: calendar(t), Clock: func() time.Time { return at(9, 4, 15) }}
		result := source.Fetch(context.Background(), item())
		if reissued && (result.Err != nil || len(toks.rejected) != 1 || calls != 2) {
			t.Errorf("%q: err %v, rejected %v, %d calls", message, result.Err, toks.rejected, calls)
		}
		if !reissued && (!errors.Is(result.Err, ErrRefused) || len(toks.rejected) != 0) {
			t.Errorf("%q: err %v, rejected %v", message, result.Err, toks.rejected)
		}
	}
}

func TestRedirectAndRateLimitAnswers(t *testing.T) {
	redirect := &recorder{answer: func(*http.Request) *http.Response {
		return &http.Response{StatusCode: http.StatusTemporaryRedirect, Header: http.Header{"Location": {"https://api.kiwoom.com/api/dostk/ordr"}}, Body: io.NopCloser(strings.NewReader(""))}
	}}
	source := &Source{Enabled: true, Tokens: &tokens{}, HTTP: redirect.client(), Calendar: calendar(t)}
	if result := source.Fetch(context.Background(), item()); !errors.Is(result.Err, guard.ErrRefused) || len(redirect.requests) != 1 {
		t.Fatalf("redirect: err %v after %d requests", result.Err, len(redirect.requests))
	}
	limited := &recorder{answer: func(*http.Request) *http.Response {
		response := jsonResponse(429, []byte(`{}`))
		response.Header.Set("Retry-After", "3")
		return response
	}}
	source.HTTP = limited.client()
	result := source.Fetch(context.Background(), item())
	if !result.RateLimited || result.RetryAfter != 3*time.Second || !errors.Is(result.Err, ErrRateLimited) {
		t.Fatalf("429: %+v", result)
	}
}

func TestDailyReadsTheFixture(t *testing.T) {
	rec := &recorder{answer: func(*http.Request) *http.Response { return jsonResponse(200, fixture(t, "ka10081_daily.json")) }}
	source := &Source{Enabled: true, Tokens: &tokens{}, HTTP: rec.client()}
	rows, result := source.Daily(context.Background(), "005930", "20261127")
	if result.Err != nil {
		t.Fatal(result.Err)
	}
	if rec.requests[0].apiID != APIDaily || rec.requests[0].body["upd_stkpc_tp"] != "0" || rec.requests[0].body["base_dt"] != "20261127" {
		t.Fatalf("request %+v", rec.requests[0])
	}
	if len(rows) != 2 || rows[0] != (DailyRow{Date: "20261127", Open: "79400", High: "79800", Low: "78600", Close: "78800", Volume: "14947571"}) {
		t.Fatalf("rows %+v", rows)
	}
}

// accountOrOrder matches every way this package could reach an account or
// an order: Kiwoom order and account TRs, their paths, and an account number
// setting by any spelling.
var accountOrOrder = regexp.MustCompile(`(?i)kt[0-9]{5}|/api/dostk/(ordr|acnt)|acct|acnt|account|ACCOUNT_NO|계좌`)

func TestPackageNamesNoAccountOrOrder(t *testing.T) {
	entries, err := os.ReadDir(".")
	if err != nil {
		t.Fatal(err)
	}
	scanned := 0
	for _, entry := range entries {
		name := entry.Name()
		if entry.IsDir() || !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			continue
		}
		raw, err := os.ReadFile(name)
		if err != nil {
			t.Fatal(err)
		}
		scanned++
		// The package comment states the rule itself; strip that one phrase.
		text := strings.ReplaceAll(string(raw), "No account number", "")
		text = strings.ReplaceAll(text, "no account number", "")
		text = strings.ReplaceAll(text, "AccountRef", "")
		if hits := accountOrOrder.FindAllString(text, 5); len(hits) > 0 {
			t.Errorf("%s names an account or order: %v", name, hits)
		}
	}
	if scanned == 0 {
		t.Fatal("no source file scanned; the check would pass vacuously")
	}
}

func TestPageLimitWithMoreToReadIsIncomplete(t *testing.T) {
	rec := &recorder{answer: func(*http.Request) *http.Response {
		response := jsonResponse(200, fixture(t, "ka10080_minute.json"))
		response.Header.Set("cont-yn", "Y")
		response.Header.Set("next-key", "k")
		return response
	}}
	source := &Source{Enabled: true, Tokens: &tokens{}, HTTP: rec.client(), Calendar: calendar(t), MaxPages: 2, Clock: func() time.Time { return at(9, 4, 15) }}
	early := item()
	early.From = at(8, 0, 0).UTC() // before the fixture's oldest row
	result := source.Fetch(context.Background(), early)
	if result.Err != nil || !result.Incomplete || len(rec.requests) != 2 {
		t.Fatalf("result %+v after %d requests, want Incomplete after 2", result, len(rec.requests))
	}
	if rec.requests[1].body["stk_cd"] != "005930" {
		t.Fatal("the continuation request lost its body")
	}
	if covered := source.Fetch(context.Background(), item()); covered.Incomplete {
		t.Fatal("a page reaching the window start was marked Incomplete")
	}
}

// fakeClock is a limiter clock the test sleep moves.
type fakeClock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *fakeClock) Now() time.Time { c.mu.Lock(); defer c.mu.Unlock(); return c.now }
func (c *fakeClock) sleep(_ context.Context, d time.Duration) error {
	c.mu.Lock()
	c.now = c.now.Add(d)
	c.mu.Unlock()
	return nil
}

// passingReport builds a passing gate report for Kiwoom in the KRX pool.
func passingReport() sourcepool.Report {
	var reference, candidate []marketminute.Bar
	for index := range sourcepool.DefaultMinOverlap {
		bar := marketminute.Bar{TimeUTC: at(9, index, 0).UTC(), Symbol: "005930", Venue: "KRX", Open: "1", High: "1", Low: "1", Close: "1", Volume: "1"}
		reference = append(reference, bar)
		candidate = append(candidate, bar)
	}
	return sourcepool.Compare(sourcepool.SourceKiwoom, sourcepool.HostLive, sourcepool.PoolKRXRegular, reference, candidate, 0)
}

type liveKIS struct{ sourcepool.Source }

func (liveKIS) Name() string             { return sourcepool.SourceKIS }
func (liveKIS) Host() sourcepool.Host    { return sourcepool.HostLive }
func (liveKIS) Pools() []sourcepool.Pool { return nil }

func TestEveryContinuationPageWaitsForItsOwnSlot(t *testing.T) {
	rec := &recorder{answer: func(*http.Request) *http.Response {
		response := jsonResponse(200, fixture(t, "ka10080_minute.json"))
		response.Header.Set("cont-yn", "Y")
		response.Header.Set("next-key", "k")
		return response
	}}
	clock := &fakeClock{now: at(9, 4, 15)}
	source := &Source{Enabled: true, Tokens: &tokens{}, HTTP: rec.client(), Calendar: calendar(t), MaxPages: 3, Clock: clock.Now}
	limiter, err := sourcepool.NewLimiter([]sourcepool.Source{source}, ratebudget.Config{ResearchShare: 1, Clock: clock})
	if err != nil {
		t.Fatal(err)
	}
	gate, err := sourcepool.NewGate([]sourcepool.GateEntry{{Source: sourcepool.SourceKiwoom, Pool: sourcepool.PoolKRXRegular, State: sourcepool.GatePassed, Report: "r"}},
		[]sourcepool.Source{liveKIS{}, source}, func(string) (sourcepool.Report, error) { return passingReport(), nil })
	if err != nil {
		t.Fatal(err)
	}
	var slept time.Duration
	runner := &sourcepool.Runner{Gate: gate, Limiter: limiter, Sources: []sourcepool.Source{source}, Sink: discard{}, Sleep: func(ctx context.Context, d time.Duration) error {
		slept += d
		return clock.sleep(ctx, d)
	}}
	early := item()
	early.From = at(8, 0, 0).UTC() // three pages are needed
	if _, err := runner.Run(context.Background(), sourcepool.PoolKRXRegular, []sourcepool.Item{early}); err != nil {
		t.Fatal(err)
	}
	// The default per-TR budget is 0.5/s with burst 1: pages two and three
	// each wait two seconds.
	if len(rec.requests) != 3 || slept < 4*time.Second {
		t.Fatalf("%d chart requests after waiting %s; want 3 requests paced 2 s apart", len(rec.requests), slept)
	}
}

type discard struct{}

func (discard) Write(context.Context, marketminute.Bar) error { return nil }

func TestPoolsDeclareKRXRegularAndNXT(t *testing.T) {
	got := (&Source{}).Pools()
	want := []sourcepool.Pool{sourcepool.PoolKRXRegular, sourcepool.PoolNXT}
	if len(got) != len(want) || got[0] != want[0] || got[1] != want[1] {
		t.Fatalf("Pools() = %v, want %v", got, want)
	}
}

func TestRequestSymbolByPool(t *testing.T) {
	for pool, want := range map[sourcepool.Pool]string{sourcepool.PoolKRXRegular: "005930", sourcepool.PoolNXT: "005930_NX"} {
		if got := requestSymbol(sourcepool.Item{Pool: pool, Symbol: "005930"}); got != want {
			t.Errorf("requestSymbol(%s) = %q, want %q", pool, got, want)
		}
	}
}

// An NXT item sends 005930_NX (never _AL), and its bars keep the NTX venue and
// the KIWOOM source label. The response parsing is the shared KRX parsing.
func TestNXTItemSendsTheNXTSuffixAndKeepsTheNTXVenue(t *testing.T) {
	rec := &recorder{answer: func(*http.Request) *http.Response { return jsonResponse(200, fixture(t, "ka10080_minute.json")) }}
	source := &Source{Enabled: true, Tokens: &tokens{}, HTTP: rec.client(), Calendar: calendar(t), Clock: func() time.Time { return at(9, 4, 15) }}
	nxt := item()
	nxt.Pool, nxt.Venue = sourcepool.PoolNXT, "NTX"
	result := source.Fetch(context.Background(), nxt)
	if result.Err != nil {
		t.Fatal(result.Err)
	}
	if len(rec.requests) != 1 || rec.requests[0].apiID != APIMinute {
		t.Fatalf("requests = %+v, want one ka10080", rec.requests)
	}
	if got := rec.requests[0].body["stk_cd"]; got != "005930_NX" {
		t.Fatalf("stk_cd = %q, want 005930_NX", got)
	}
	if len(result.Bars) != 4 {
		t.Fatalf("got %d bars, want 4: %+v", len(result.Bars), result.Bars)
	}
	for _, bar := range result.Bars {
		if bar.Venue != "NTX" || bar.Source != sourcepool.SourceKiwoom || bar.Symbol != "005930" {
			t.Fatalf("bar %+v, want venue NTX, source KIWOOM, symbol 005930", bar)
		}
	}
}

// A KRX regular item keeps the bare code: the request body is the same as
// before the NXT pool was declared.
func TestKRXItemSendsTheBareCodeAndNoSuffix(t *testing.T) {
	rec := &recorder{answer: func(*http.Request) *http.Response { return jsonResponse(200, fixture(t, "ka10080_minute.json")) }}
	source := &Source{Enabled: true, Tokens: &tokens{}, HTTP: rec.client(), Calendar: calendar(t), Clock: func() time.Time { return at(9, 4, 15) }}
	if result := source.Fetch(context.Background(), item()); result.Err != nil {
		t.Fatal(result.Err)
	}
	if len(rec.requests) != 1 || rec.requests[0].body["stk_cd"] != "005930" {
		t.Fatalf("requests = %+v, want one stk_cd 005930", rec.requests)
	}
}
