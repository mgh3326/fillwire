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
	"testing"
	"time"

	"github.com/mgh3326/fillwire/internal/exec/e1"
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
	args := []string{"-strategy", "level_plan", "-market", "us", "-mode", "dry", "-level-plans-fixture", plans}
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
	} {
		at, err := time.Parse(time.RFC3339, tc.at)
		if err != nil {
			t.Fatal(err)
		}
		if got := inUSPlanSession(tc.session, at); got != tc.want {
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
				usSymbols: "AAPL", alpacaKeyEnv: "TEST_ALPACA_KEY", alpacaSecretEnv: "TEST_ALPACA_SECRET", alpacaHTTP: &http.Client{Transport: transport}}
			if tc.mode == "mock" {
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
