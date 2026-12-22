package stratruncmd

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mgh3326/fillwire/internal/exec/e1"
	"github.com/mgh3326/fillwire/internal/marketminute"
)

type alpacaTestTransport func(*http.Request) (*http.Response, error)

func (f alpacaTestTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	return f(req)
}

func usTestPlan(t *testing.T, side, session string) planRowV2 {
	t.Helper()
	row := levelV3TestPlan(t, side).row
	row.Venue, row.QuoteCurrency, row.Symbol, row.Session = usVenue, "USD", "AAPL", session
	row.RuleVersion = "v1"
	row.Trigger.Params["session"], row.Trigger.Params["venue"] = session, usVenue
	if side == "buy" {
		row.Trigger.Params["price"] = "100.62"
		row.OrderPrice.LowerBound, row.OrderPrice.UpperBound = "100.62", "101.20"
	} else {
		row.Trigger.Params["target_price"], row.Trigger.Params["stop_price"] = "100.40", "99.95"
		row.OrderPrice.LowerBound, row.OrderPrice.UpperBound = "99.05", "100.40"
	}
	expiry := time.Date(2026, 12, 11, 21, 59, 0, 0, time.UTC)
	row.Expiry = &expiry
	return row
}

func usTestFrame(t *testing.T, at time.Time) json.RawMessage {
	t.Helper()
	var batch []map[string]json.RawMessage
	if err := json.Unmarshal(fixture(t, "../alpaca/testdata/market_quote.json"), &batch); err != nil {
		t.Fatal(err)
	}
	batch[0]["t"], _ = json.Marshal(at)
	raw, err := json.Marshal(batch[0])
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func usPlansJSON(rows ...planRowV2) []byte {
	raw, _ := json.Marshal(plansResponseV2{Success: true, SchemaVersion: levelPlansSchema,
		Market: usMarket, BatchID: rows[0].BatchID, PlanCount: len(rows), Plans: rows})
	return raw
}

const usTestCalendar = `{"us_closed":["2026-12-25"],"us_early_close":{"2026-12-24":"13:00"}}`

func usCalendarFixture(t *testing.T) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "calendar.json")
	if err := os.WriteFile(path, []byte(usTestCalendar), 0600); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestAlpacaE1RequiresCompanionConfirmation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	opts := options{
		market: usMarket, mode: "mock", confirm: true, maxAge: time.Second, plansRefresh: time.Minute,
		plansURL: "http://127.0.0.1:1" + levelPlansPath, journal: t.TempDir(),
		gateway: "http://127.0.0.1:1" + levelChildrenPath, gatewayTokenEnv: "TEST_US_E1_TOKEN",
		strategyID: "level_plan.v1.e1_alpaca", gate: &registryGate{},
	}
	t.Setenv("TEST_US_E1_TOKEN", "gateway")
	err := runLevelPlan(ctx, opts, strings.NewReader(""), io.Discard, io.Discard)
	if err == nil || !strings.Contains(err.Error(), "requires -confirm-alpaca-paper-e1") {
		t.Fatalf("expected companion deployment gate, got %v", err)
	}
}

func TestAlpacaRecordedQuoteDryCLI(t *testing.T) {
	at := time.Date(2026, 12, 11, 14, 30, 0, 0, time.UTC)
	record := func(received time.Time, quoteAt time.Time) string {
		return fmt.Sprintf("{\"kind\":\"quote\",\"stream\":\"market_data\",\"received_at\":%q,\"data\":%s}\n",
			received.Format(time.RFC3339Nano), usTestFrame(t, quoteAt))
	}
	plans := filepath.Join(t.TempDir(), "plans.json")
	if err := os.WriteFile(plans, usPlansJSON(usTestPlan(t, "buy", "us_regular")), 0600); err != nil {
		t.Fatal(err)
	}
	args := []string{"-strategy", "level_plan", "-market", "us", "-mode", "dry", "-level-plans-fixture", plans, "-us-calendar", usCalendarFixture(t)}
	for _, tc := range []struct {
		name             string
		received, quoted time.Time
		want             bool
	}{
		{"future", at, at.Add(time.Millisecond), false},
		{"stale by plan", at.Add(2500 * time.Millisecond), at, false},
		{"other session", at, at.Add(-time.Millisecond), false},
		{"fresh", at.Add(2 * time.Second), at, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var output, warnings bytes.Buffer
			input := record(tc.received, tc.quoted)
			if code := Run(context.Background(), args, strings.NewReader(input), &output, &warnings); code != 0 {
				t.Fatalf("exit %d: %s", code, &warnings)
			}
			got := output.String()
			if !tc.want {
				if got != "" {
					t.Fatalf("unexpected decision: %s", got)
				}
				return
			}
			if strings.Count(got, "\n") != 1 ||
				!strings.Contains(got, `"strategy":"level_plan.v1.e1_alpaca"`) ||
				!strings.Contains(got, `"limit_price_usd_cents":10062`) ||
				!strings.Contains(got, `"outcome":"shadow"`) {
				t.Fatalf("unexpected decisions: %s", got)
			}
		})
	}
}

func TestAlpacaSessions(t *testing.T) {
	calendar, err := marketminute.LoadCalendar([]byte(usTestCalendar))
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		at, session string
		want        bool
	}{
		{"2026-12-11T12:59:59Z", "us_pre", false},
		{"2026-12-11T13:00:00Z", "us_pre", true},
		{"2026-12-11T14:30:00Z", "us_pre", false},
		{"2026-12-11T14:30:00Z", "us_regular", true},
		{"2026-12-11T21:00:00Z", "us_regular", false},
		{"2026-12-11T21:00:00Z", "us_post", true},
		{"2026-12-11T22:00:00Z", "us_post", false},
		{"2026-12-12T15:00:00Z", "us_regular", false},
		{"2026-07-10T20:00:00Z", "us_post", true},
		{"2026-12-24T17:59:59Z", "us_regular", true},
		{"2026-12-24T18:00:01Z", "us_regular", false},
		{"2026-12-24T21:00:00Z", "us_post", false},
		{"2026-12-25T15:00:00Z", "us_regular", false},
	} {
		at, err := time.Parse(time.RFC3339, tc.at)
		if err != nil {
			t.Fatal(err)
		}
		if got := inUSPlanSession(calendar, tc.session, at); got != tc.want {
			t.Errorf("%s at %s: got %t, want %t", tc.session, tc.at, got, tc.want)
		}
	}
}

func TestAlpacaQuotesThroughLevelPlanE1(t *testing.T) {
	for _, tc := range []struct {
		name, mode, side, session, leg string
		hour, minute                   int
	}{
		{"entry pre", "mock", "buy", "us_pre", "", 14, 0},
		{"target regular", "mock", "reduce", "us_regular", "target", 15, 0},
		{"stop post", "mock", "reduce", "us_post", "stop", 21, 5},
		{"shadow", "shadow", "buy", "us_regular", "", 15, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			at := time.Date(2026, 12, 11, tc.hour, tc.minute, 0, 0, time.UTC)
			row := usTestPlan(t, tc.side, tc.session)
			wantPrice := 10062
			if tc.leg == "target" {
				wantPrice = 10040
			}
			if tc.leg == "stop" {
				row.Trigger.Params["stop_price"] = "100.50"
				row.Trigger.Params["target_price"], row.OrderPrice.UpperBound = "101.20", "101.20"
				wantPrice = 10040
			}
			issues, children := 0, 0
			pollCount := 0
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				switch req.URL.Path {
				case levelPlansPath:
					if req.URL.Query().Get("market") != "us" || req.Header.Get(levelPlansTokenHeader) != "plans" {
						t.Error("wrong US plans request")
					}
					legacy := row
					legacy.Symbol, legacy.PlanID = "SPY", row.PlanID+1
					w.Write(usPlansJSON(row, legacy))
				case "/execution-intents/level-plans/4/versions/2/intents":
					issues++
					var body levelIssueBody
					if err := json.NewDecoder(req.Body).Decode(&body); err != nil || req.Header.Get(e1.ConfirmHeader) != "lp:4:2" {
						t.Errorf("bad issue request: %v", err)
					}
					floor := wantPrice
					if tc.leg != "" {
						if len(body.Legs) != 1 || body.Delivery != "trigger" || body.Legs[0].Leg != tc.leg ||
							body.Legs[0].Quote.Session != tc.session || body.Legs[0].Quote.Venue != "US" ||
							body.Legs[0].Quote.BestBid != "100.4" || !body.Legs[0].Quote.ObservedAt.Equal(at) ||
							body.Legs[0].Quote.BidDepth != float64(2) {
							t.Errorf("bad reduce quote: %+v", body)
						}
						if tc.leg == "stop" {
							floor = 9905
						}
					} else if len(body.Legs) != 0 {
						t.Error("entry sent reduce legs")
					}
					fmt.Fprintf(w, `{"plan_id":4,"plan_version":2,"market":"us","symbol":"AAPL","side":%q,"intents":[{"leg":%q,"status":"issued","intent_id":%q,"journal_key":"lps:%s","expires_at":%q,"max_quantity":2,"limit_price_krw":%d,"order_price":%d}]}`,
						tc.side, tc.leg, testLevelIntentID, testLevelIntentID, at.Add(time.Minute).Format(time.RFC3339), floor, wantPrice)
				case levelChildrenPath:
					children++
					key := "lps:" + testLevelIntentID
					want := fmt.Sprintf(`{"action":"submit","intent_id":%q,"idempotency_key":%q,"quantity":2,"limit_price_krw":%d}`, testLevelIntentID, key, wantPrice)
					body, _ := io.ReadAll(req.Body)
					if string(body) != want || req.Header.Get(e1.ConfirmHeader) != key || req.Header.Get(e1.DefaultTokenHeader) != "gateway" {
						t.Errorf("bad child: %s", body)
					}
					fmt.Fprint(w, `{"status":"accepted"}`)
				default:
					t.Errorf("unexpected path %s", req.URL.Path)
					http.NotFound(w, req)
				}
			}))
			defer server.Close()
			t.Setenv("TEST_US_PLANS_TOKEN", "plans")
			t.Setenv("TEST_US_E1_TOKEN", "gateway")
			t.Setenv("TEST_ALPACA_KEY", "paper-key")
			t.Setenv("TEST_ALPACA_SECRET", "paper-secret")
			transport := alpacaTestTransport(func(req *http.Request) (*http.Response, error) {
				pollCount++
				if pollCount == 2 {
					cancel()
					return nil, context.Canceled
				}
				if req.Method != "GET" || req.URL.Host != "data.alpaca.markets" || req.URL.Path != "/v2/stocks/quotes/latest" ||
					req.URL.Query().Get("feed") != "iex" || req.URL.Query().Get("symbols") != "AAPL" ||
					req.Header.Get("APCA-API-KEY-ID") != "paper-key" || req.Header.Get("APCA-API-SECRET-KEY") != "paper-secret" {
					t.Error("wrong Alpaca data request")
				}
				var quote map[string]json.RawMessage
				if err := json.Unmarshal(usTestFrame(t, at), &quote); err != nil {
					t.Fatal(err)
				}
				delete(quote, "T")
				delete(quote, "S")
				body, _ := json.Marshal(map[string]any{"currency": "USD", "quotes": map[string]any{"AAPL": quote}})
				return &http.Response{StatusCode: 200, Body: io.NopCloser(bytes.NewReader(body))}, nil
			})
			var out, warn bytes.Buffer
			opts := options{market: "us", mode: tc.mode, maxAge: 3 * time.Second, plansRefresh: time.Hour,
				plansURL: server.URL + levelPlansPath, registryTokenEnv: "TEST_US_PLANS_TOKEN", clock: func() time.Time { return at },
				usSymbols: "AAPL", usCalendar: usCalendarFixture(t), alpacaKeyEnv: "TEST_ALPACA_KEY", alpacaSecretEnv: "TEST_ALPACA_SECRET", alpacaHTTP: &http.Client{Transport: transport}}
			if tc.mode == "mock" {
				opts.confirmAlpacaPaperE1 = true
				opts.confirm, opts.gateway, opts.gatewayTokenEnv, opts.journal = true, server.URL+levelChildrenPath, "TEST_US_E1_TOKEN", t.TempDir()
				opts.strategyID = "level_plan.v1.e1_alpaca"
				opts.gate = &registryGate{market: usMarket, id: opts.strategyID, sha: "test", stages: []string{stageMockRunning},
					read: func(context.Context) (registrySnapshot, error) {
						return registrySnapshot{Market: usMarket, Strategies: []registryStrategy{{ID: opts.strategyID, SHA: "test",
							Markets: []string{usMarket}, Stage: stageMockRunning}}}, nil
					}}
			}
			if err := runLevelPlan(ctx, opts, strings.NewReader(""), &out, &warn); err != context.Canceled {
				t.Fatalf("run: %v; %s", err, &warn)
			}
			want := 1
			decisions := warn.String()
			outcome := " accepted"
			if tc.mode == "shadow" {
				want, outcome, decisions = 0, `"outcome":"shadow"`, out.String()
			}
			if issues != want || children != want || !strings.Contains(decisions, outcome) {
				t.Fatalf("issues=%d children=%d decisions=%s warnings=%s", issues, children, &out, &warn)
			}
		})
	}
}

func TestAlpacaQuoteSides(t *testing.T) {
	at := time.Date(2026, 12, 11, 15, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		bid, ask         json.Number
		bidSize, askSize uint32
		wantBid, wantAsk string
	}{
		{"99.94", "0", 100, 0, "99.94", ""},
		{"0", "100.61", 0, 2, "", "100.61"},
		{"102", "101", 100, 100, "", ""},
	} {
		event, err := (alpacaQuote{At: at, Bid: tc.bid, Ask: tc.ask, BidSize: tc.bidSize, AskSize: tc.askSize}).event("AAPL")
		if tc.wantBid == "" && tc.wantAsk == "" {
			if err == nil {
				t.Error("accepted crossed quote")
			}
			continue
		}
		if err != nil || event.book.Bid != tc.wantBid || event.book.Ask != tc.wantAsk {
			t.Errorf("bid=%s ask=%s: event=%+v err=%v", tc.bid, tc.ask, event, err)
		}
	}
}

func TestAlpacaDryReplayCalendarAndPrecision(t *testing.T) {
	for _, tc := range []struct {
		name, side, bid, ask, at string
		delay                    time.Duration
		want                     string
	}{
		{"early close stale session", "buy", "99.94", "100.61", "2026-12-24T17:59:59Z", 2 * time.Second, ""},
		{"subcent entry", "buy", "100.50", "100.6199", "2026-12-11T15:00:00Z", 0, `"leg":"entry","limit_price_usd_cents":10062`},
		{"subcent stop clamped", "reduce", "99.0499", "99.06", "2026-12-11T15:00:00Z", 0, `"leg":"stop","limit_price_usd_cents":9905`},
		{"subcent stop above floor", "reduce", "99.9499", "99.96", "2026-12-11T15:00:00Z", 0, `"leg":"stop","limit_price_usd_cents":0,"outcome":"not_sent","reason":"bid_not_whole_cent"`},
		{"subcent target", "reduce", "100.4001", "100.41", "2026-12-11T15:00:00Z", 0, `"leg":"target","limit_price_usd_cents":10040`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			at, err := time.Parse(time.RFC3339, tc.at)
			if err != nil {
				t.Fatal(err)
			}
			row := usTestPlan(t, tc.side, "us_regular")
			expiry := at.Add(time.Hour)
			row.Expiry = &expiry
			plans := filepath.Join(t.TempDir(), "plans.json")
			if err := os.WriteFile(plans, usPlansJSON(row), 0600); err != nil {
				t.Fatal(err)
			}
			input := fmt.Sprintf(`{"kind":"quote","stream":"market_data","received_at":%q,"data":{"T":"q","S":"AAPL","t":%q,"bp":%s,"ap":%s,"bs":2,"as":3}}`,
				at.Add(tc.delay).Format(time.RFC3339), tc.at, tc.bid, tc.ask)
			var output, warn bytes.Buffer
			args := []string{"-strategy", "level_plan", "-market", "us", "-mode", "dry", "-level-plans-fixture", plans, "-us-calendar", usCalendarFixture(t)}
			if code := Run(context.Background(), args, strings.NewReader(input), &output, &warn); code != 0 {
				t.Fatalf("exit %d: %s", code, &warn)
			}
			if (tc.want == "" && output.Len() != 0) || !strings.Contains(output.String(), tc.want) {
				t.Errorf("got %q, want %q", output.String(), tc.want)
			}
		})
	}
}

func TestAlpacaReduceReplaySizeUnits(t *testing.T) {
	const input = `{"kind":"quote","stream":"market_data","received_at":"2025-10-31T15:00:00Z","data":{"T":"q","S":"AAPL","t":"2025-10-31T15:00:00Z","bp":100.4,"ap":100.6,"bs":2,"as":3}}`
	row := usTestPlan(t, "reduce", "us_regular")
	row.Trigger.Params["min_bid_depth"] = "50"
	plans := filepath.Join(t.TempDir(), "plans.json")
	if err := os.WriteFile(plans, usPlansJSON(row), 0600); err != nil {
		t.Fatal(err)
	}
	args := []string{"-strategy", "level_plan", "-market", "us", "-mode", "dry", "-level-plans-fixture", plans, "-us-calendar", usCalendarFixture(t)}
	var output, warn bytes.Buffer
	if code := Run(context.Background(), args, strings.NewReader(input), &output, &warn); code == 0 ||
		output.Len() != 0 || !strings.Contains(warn.String(), "report round lots and are unsupported") {
		t.Fatalf("old recording: got exit %d, output %q, warning %q", code, &output, &warn)
	}
	modern := strings.ReplaceAll(input, "2025-10-31", "2026-12-11")
	warn.Reset()
	if code := Run(context.Background(), args, strings.NewReader(modern), &output, &warn); code != 0 || output.Len() != 0 {
		t.Fatalf("two shares: got exit %d, output %q, warning %q", code, &output, &warn)
	}
	deep := strings.Replace(modern, `"bs":2`, `"bs":50`, 1)
	if code := Run(context.Background(), args, strings.NewReader(deep), &output, &warn); code != 0 ||
		!strings.Contains(output.String(), `"leg":"target"`) {
		t.Fatalf("fifty shares: got exit %d, output %q, warning %q", code, &output, &warn)
	}
}

func TestOldAlpacaRoundLotRowSkippedInNonUSReplay(t *testing.T) {
	const oldRow = `{"kind":"quote","stream":"market_data","received_at":"2025-10-31T15:00:00Z","data":{"T":"q","S":"AAPL","t":"2025-10-31T15:00:00Z","bp":100.4,"ap":100.6,"bs":2,"as":3}}` + "\n"
	t.Run("kr", func(t *testing.T) {
		books := string(fixture(t, "testdata/level-books.jsonl"))
		run := func(input string) (int, string, string) {
			var out, warn bytes.Buffer
			code := Run(context.Background(), []string{"-strategy", "level", "-level-plans-fixture", "testdata/level-plans.json"},
				strings.NewReader(input), &out, &warn)
			return code, out.String(), warn.String()
		}
		baseCode, baseOut, baseWarn := run(books)
		if baseCode != 0 || baseOut == "" {
			t.Fatalf("base replay: exit %d output %q warning %q", baseCode, baseOut, baseWarn)
		}
		code, out, warn := run(oldRow + books)
		if code != 0 || out != baseOut {
			t.Fatalf("replay with old Alpaca row: exit %d output %q (want %q) warning %q", code, out, baseOut, warn)
		}
	})
	t.Run("upbit", func(t *testing.T) {
		now := time.Date(2026, 12, 6, 3, 0, 0, 0, time.UTC)
		f := newFakeUpbitAT(t, "buy", now.Add(72*time.Hour))
		line := upbitBook("KRW-BTC", now, "99998000.0", "0.25", "99999000.0", "0.5") + "\n"
		args := []string{"-strategy", "level", "-market", "upbit", "-level-plans-url", f.url + levelPlansPath,
			"-registry-token-env", "STRATRUN_TEST_PLANS_TOKEN"}
		run := func(input string) (int, string, string) {
			var out, warn bytes.Buffer
			code := Run(context.Background(), args, strings.NewReader(input), &out, &warn)
			return code, out.String(), warn.String()
		}
		baseCode, baseOut, baseWarn := run(line)
		if baseCode != 0 || baseOut == "" {
			t.Fatalf("base replay: exit %d output %q warning %q", baseCode, baseOut, baseWarn)
		}
		code, out, warn := run(oldRow + line)
		if code != 0 || out != baseOut {
			t.Fatalf("replay with old Alpaca row: exit %d output %q (want %q) warning %q", code, out, baseOut, warn)
		}
	})
}

type usStopFakeAT struct {
	t                *testing.T
	server           *httptest.Server
	issues, children atomic.Int64
}

func newUSStopFakeAT(t *testing.T, expiry time.Time) *usStopFakeAT {
	t.Helper()
	f := &usStopFakeAT{t: t}
	const stopID = testStopIntentID
	f.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		switch req.URL.Path {
		case "/execution-intents/level-plans/4/versions/2/intents":
			f.issues.Add(1)
			var body levelIssueBody
			if err := json.NewDecoder(req.Body).Decode(&body); err != nil || req.Header.Get(e1.ConfirmHeader) != "lp:4:2" ||
				len(body.Legs) != 1 || body.Legs[0].Leg != "stop" || body.Legs[0].Quote.BestBid == "" {
				t.Errorf("bad US stop issue: %+v err=%v headers=%v", body, err, req.Header)
			}
			fmt.Fprintf(w, `{"plan_id":4,"plan_version":2,"market":"us","symbol":"AAPL","side":"reduce","intents":[{"leg":"stop","status":"issued","intent_id":%q,"journal_key":"lps:%s","expires_at":%q,"max_quantity":2,"limit_price_krw":99,"order_price":99}]}`,
				stopID, stopID, expiry.UTC().Format(time.RFC3339))
		case levelChildrenPath:
			f.children.Add(1)
			want := fmt.Sprintf(`{"action":"submit","intent_id":%q,"idempotency_key":"lps:%s","quantity":2,"limit_price_krw":99}`, stopID, stopID)
			raw, _ := io.ReadAll(req.Body)
			if string(raw) != want || req.Header.Get(e1.ConfirmHeader) != "lps:"+stopID {
				t.Errorf("bad US stop child: %s", raw)
			}
			fmt.Fprint(w, `{"status":"accepted"}`)
		default:
			t.Errorf("unexpected request %s", req.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(f.server.Close)
	return f
}

type usStopHarness struct {
	t       *testing.T
	plan    v3LevelPlan
	runner  *levelPlanRunner
	log     *bytes.Buffer
	journal string
	fake    *usStopFakeAT
	clock   time.Time
}

func newUSStopHarness(t *testing.T, side string, now time.Time) *usStopHarness {
	t.Helper()
	row := usTestPlan(t, side, "us_regular")
	if side == "reduce" {
		row.Trigger.Params["stop_price"], row.Trigger.Params["target_price"] = "1.00", "1.10"
		row.OrderPrice.LowerBound, row.OrderPrice.UpperBound = "0.99", "1.10"
	}
	expiry := now.Add(30 * time.Minute)
	row.Expiry = &expiry
	p, ok := compileV3Row(row, usMarket, usVenue, "", false)
	if !ok {
		t.Fatal("US plan did not compile")
	}
	cal, err := marketminute.LoadCalendar([]byte(usTestCalendar))
	if err != nil {
		t.Fatal(err)
	}
	p.usCalendar = cal
	fake := newUSStopFakeAT(t, expiry)
	client, err := newLevelPlanAT(fake.server.URL+levelChildrenPath, "gateway-token")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(client.http.CloseIdleConnections)
	journal := t.TempDir()
	var log bytes.Buffer
	h := &usStopHarness{t: t, plan: p, log: &log, journal: journal, fake: fake, clock: now}
	h.runner = &levelPlanRunner{at: client, journal: journal, maxAge: 3 * time.Second, warn: io.Discard,
		log: json.NewEncoder(&log), superseded: make(map[string]int64), now: func() time.Time { return h.clock }}
	h.runner.startDay(planDay(p, now))
	return h
}

func (h *usStopHarness) quote(at time.Time, bid, ask string, depth int64) {
	h.quoteAt(at, at, bid, ask, depth)
}

func (h *usStopHarness) quoteAt(clock, at time.Time, bid, ask string, depth int64) {
	h.t.Helper()
	h.clock = clock
	book := Book{Instrument: h.plan.Instrument, At: at, Bid: bid, Ask: ask}
	event := feedEvent{book: &book, bookBidDepth: depth, bookAskDepth: 1}
	if err := h.runner.handle(context.Background(), h.plan, event); err != nil {
		h.t.Fatal(err)
	}
}

func parseStopRecords(t *testing.T, log *bytes.Buffer) []levelPlanRecord {
	t.Helper()
	var out []levelPlanRecord
	for _, line := range strings.Split(strings.TrimSpace(log.String()), "\n") {
		if line == "" {
			continue
		}
		var rec levelPlanRecord
		if err := json.Unmarshal([]byte(line), &rec); err != nil {
			t.Fatal(err)
		}
		if rec.Outcome == "not_sent" && rec.Reason == "bid_not_whole_cent" {
			out = append(out, rec)
		}
	}
	return out
}

func TestAlpacaSubCentStopBidRecordsDiagnosisOnce(t *testing.T) {
	t0 := time.Date(2026, 12, 11, 15, 0, 0, 0, time.UTC)
	h := newUSStopHarness(t, "reduce", t0)
	h.quote(t0, "0.9950", "1.0010", 2)
	recs := parseStopRecords(t, h.log)
	if len(recs) != 1 {
		t.Fatalf("first sub-cent stop record: got %d, %+v", len(recs), recs)
	}
	rec := recs[0]
	if rec.Strategy != usPlanStrategy(h.plan.row) || rec.Symbol != "AAPL" || rec.Version != h.plan.Version ||
		rec.Leg != "stop" || rec.Outcome != "not_sent" || rec.Reason != "bid_not_whole_cent" ||
		rec.Price != nil || rec.USDCents == nil || *rec.USDCents != 0 || rec.USDT != "" {
		t.Fatalf("diagnosis record = %+v", rec)
	}
	if h.fake.issues.Load() != 0 || h.fake.children.Load() != 0 {
		t.Fatalf("sub-cent stop made AT requests: issues=%d children=%d", h.fake.issues.Load(), h.fake.children.Load())
	}
	if entries, err := os.ReadDir(h.journal); err != nil || len(entries) != 0 {
		t.Fatalf("sub-cent stop wrote the journal: %v entries=%d", err, len(entries))
	}

	h.quote(t0.Add(time.Second), "0.9950", "1.0010", 2)
	if recs = parseStopRecords(t, h.log); len(recs) != 1 {
		t.Fatalf("second sub-cent quote repeated the diagnosis: %+v", recs)
	}
	h.quote(t0.Add(2*time.Second), "1.0050", "1.0060", 2)
	if recs = parseStopRecords(t, h.log); len(recs) != 1 {
		t.Fatalf("a bid above the stop wrote a diagnosis: %+v", recs)
	}
	h.quote(t0.Add(3*time.Second), "0.9950", "1.0010", 2)
	if recs = parseStopRecords(t, h.log); len(recs) != 2 {
		t.Fatalf("sub-cent quote after re-arm: got %d, %+v", len(recs), recs)
	}
	h.quote(t0.Add(4*time.Second), "0.99", "1.0000", 2)
	if h.fake.issues.Load() != 1 || h.fake.children.Load() != 1 {
		t.Fatalf("whole-cent stop did not send as before: issues=%d children=%d", h.fake.issues.Load(), h.fake.children.Load())
	}
	if recs = parseStopRecords(t, h.log); len(recs) != 2 {
		t.Fatalf("whole-cent stop wrote a diagnosis: %+v", recs)
	}
}

func TestAlpacaSubCentStopBidNoDiagnosisCases(t *testing.T) {
	t0 := time.Date(2026, 12, 11, 15, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		name       string
		side       string
		clock, at  time.Time
		bid, ask   string
		depth      int64
		setup      func(*usStopHarness)
		wantIssues int64
	}{
		{name: "at lower bound", side: "reduce", clock: t0, at: t0, bid: "0.9850", ask: "1.0010", depth: 2, wantIssues: 1},
		{name: "above stop", side: "reduce", clock: t0, at: t0, bid: "1.0050", ask: "1.0060", depth: 2},
		{name: "stale", side: "reduce", clock: t0, at: t0.Add(-4 * time.Second), bid: "0.9950", ask: "1.0010", depth: 2},
		{name: "no bid size", side: "reduce", clock: t0, at: t0, bid: "0.9950", ask: "1.0010", depth: 0},
		{name: "after expiry", side: "reduce", clock: t0.Add(time.Hour), at: t0.Add(time.Hour), bid: "0.9950", ask: "1.0010", depth: 2},
		{name: "superseded", side: "reduce", clock: t0, at: t0, bid: "0.9950", ask: "1.0010", depth: 2,
			setup: func(h *usStopHarness) { h.runner.superseded["AAPL"] = h.plan.Version }},
		{name: "stop already handled", side: "reduce", clock: t0, at: t0, bid: "0.9950", ask: "1.0010", depth: 2,
			setup: func(h *usStopHarness) {
				h.runner.handled[v3PlanLeg{h.plan.Symbol, h.plan.Version, "stop"}] = true
			}},
		{name: "buy row", side: "buy", clock: t0, at: t0, bid: "0.9950", ask: "101.00", depth: 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newUSStopHarness(t, tc.side, t0)
			if tc.setup != nil {
				tc.setup(h)
			}
			h.quoteAt(tc.clock, tc.at, tc.bid, tc.ask, tc.depth)
			if recs := parseStopRecords(t, h.log); len(recs) != 0 {
				t.Fatalf("unexpected diagnosis: %+v", recs)
			}
			if tc.wantIssues == 0 {
				if h.fake.issues.Load() != 0 || h.fake.children.Load() != 0 {
					t.Fatalf("unexpected AT requests: issues=%d children=%d", h.fake.issues.Load(), h.fake.children.Load())
				}
			} else if h.fake.issues.Load() != tc.wantIssues || h.fake.children.Load() != tc.wantIssues {
				t.Fatalf("AT requests: issues=%d children=%d, want %d each", h.fake.issues.Load(), h.fake.children.Load(), tc.wantIssues)
			}
		})
	}
}
