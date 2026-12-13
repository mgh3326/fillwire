package chartapicmd

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/mgh3326/fillwire/internal/dailycandle"
	"github.com/mgh3326/fillwire/internal/ratebudget"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

// The fixture leaves token reads healthy while simulating an absent, present,
// or unreadable P2 key on the very same connection path used in production.
func equityRedis(t *testing.T, pilot string) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	t.Cleanup(func() {
		_ = listener.Close()
		<-done
	})
	go func() {
		defer close(done)
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			_ = conn.SetDeadline(time.Now().Add(time.Second))
			reader := bufio.NewReader(conn)
			var key string
			for range 5 {
				key, err = reader.ReadString('\n')
				if err != nil {
					break
				}
			}
			switch strings.TrimSpace(key) {
			case "kis:access_token":
				value := `{"access_token":"fixture-kis-token","expires_at":4102444800}`
				fmt.Fprintf(conn, "$%d\r\n%s\r\n", len(value), value)
			case pilotKey:
				io.WriteString(conn, pilot)
			default:
				io.WriteString(conn, "-ERR unknown key\r\n")
			}
			_ = conn.Close()
		}
	}()
	return "redis://" + listener.Addr().String()
}

const (
	krBars      = "/v1/bars?market=kr&venue=KRX&symbol=005930&interval=1m&from=2026-12-10T00:01:00Z&to=2026-12-10T00:02:00Z"
	usBars      = "/v1/bars?market=us&venue=NASD&symbol=AAPL&interval=1m&from=2026-12-11T14:30:00Z&to=2026-12-11T14:31:00Z"
	usDailyBars = "/v1/bars?market=us&venue=NASD&symbol=AAPL&interval=1d&from=2026-12-10T00:00:00Z&to=2026-12-11T00:00:00Z"
	krDailyBars = "/v1/bars?market=kr&venue=KRX&symbol=005930&interval=1d&from=2026-12-09T15:00:00Z&to=2026-12-10T15:00:00Z"
)

func TestServeEquityFlagsAndSharedKISBudget(t *testing.T) {
	for _, tc := range []struct {
		name, pilot string
		flags       []string
	}{
		{name: "disabled"},
		{name: "KR_only", pilot: "$-1\r\n", flags: []string{"-enable-kr"}},
		{name: "US_only", pilot: "$-1\r\n", flags: []string{"-enable-us"}},
		{name: "shared_bucket", pilot: "$-1\r\n", flags: []string{"-enable-kr", "-enable-us"}},
		{name: "P2_active", pilot: "$1\r\n1\r\n", flags: []string{"-enable-kr", "-enable-us"}},
		{name: "P2_unreadable", pilot: "-ERR unreadable\r\n", flags: []string{"-enable-kr", "-enable-us"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			base := time.Date(2026, 12, 11, 15, 0, 0, 0, time.UTC)
			var offset, calls atomic.Int64
			now := func() time.Time { return base.Add(time.Duration(offset.Load())) }
			calendar := filepath.Join(t.TempDir(), "sessions.json")
			if err := os.WriteFile(calendar, []byte(`{}`), 0600); err != nil {
				t.Fatal(err)
			}
			previous := http.DefaultTransport
			t.Cleanup(func() { http.DefaultTransport = previous })
			http.DefaultTransport = roundTripFunc(func(r *http.Request) (*http.Response, error) {
				calls.Add(1)
				if r.Method != http.MethodGet || r.URL.Host != "openapi.koreainvestment.com:9443" ||
					r.Header.Get("Authorization") != "Bearer fixture-kis-token" {
					t.Error("unexpected broker request")
					return nil, fmt.Errorf("unexpected broker request")
				}
				var rows []string
				for day := 10; day >= 3; day-- {
					switch r.URL.Path {
					case dailycandle.KISDomesticDailyPath:
						rows = append(rows, fmt.Sprintf(`{"stck_bsop_date":"202612%02d","stck_oprc":"2","stck_hgpr":"2","stck_lwpr":"2","stck_clpr":"2","acml_vol":"2","acml_tr_pbmn":"5"}`, day))
					case dailycandle.KISOverseasDailyPath:
						rows = append(rows, fmt.Sprintf(`{"xymd":"202612%02d","open":"3","high":"3","low":"3","clos":"3","tvol":"2"}`, day))
					default:
						t.Error("unexpected KIS transaction")
						return nil, fmt.Errorf("unexpected KIS transaction")
					}
				}
				payload := `{"rt_cd":"0","output2":[` + strings.Join(rows, ",") + `],"output":[` + strings.Join(rows, ",") + `]}`
				return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(payload))}, nil
			})
			envValues := map[string]string{defaultTokenEnv: token}
			args := []string{"-enabled", "-no-db"}
			if len(tc.flags) > 0 {
				envValues["KIS_APP_KEY"], envValues["KIS_APP_SECRET"] = "fixture-key", "fixture-secret"
				envValues["BACKFILL_TOKEN_REDIS_URL"] = equityRedis(t, tc.pilot)
				args = append(args, "-equity-calendar", calendar)
			}
			o, err := parseServe(append(args, tc.flags...), io.Discard)
			if err != nil {
				t.Fatal(err)
			}
			srv, cleanup, err := buildWithClock(t.Context(), o, env(envValues), slog.New(slog.DiscardHandler), now)
			if err != nil {
				t.Fatal(err)
			}
			defer cleanup()
			request := func(path string, status int, state, close string) {
				t.Helper()
				req := httptest.NewRequest(http.MethodGet, path, nil)
				req.Header.Set("Authorization", "Bearer "+token)
				rec := httptest.NewRecorder()
				srv.Handler.ServeHTTP(rec, req)
				var body struct {
					Error     string
					WriteMode string `json:"write_mode"`
					Fill      struct{ State string }
					Bars      []struct{ Status, Close, Source string }
				}
				if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
					t.Fatal(err)
				}
				if rec.Code != status || (status == 404 && body.Error != "unsupported_series") ||
					(status == 200 && (body.Fill.State != state || body.WriteMode != "dry")) {
					t.Fatalf("%s: status %d, body %s", path, rec.Code, rec.Body)
				}
				if close != "" && (len(body.Bars) != 1 || body.Bars[0].Status != "confirmed" ||
					body.Bars[0].Close != close || body.Bars[0].Source != "kis") {
					t.Fatalf("%s: missing fill in %s", path, rec.Body)
				}
			}
			request(krBars, 404, "", "")
			request(usBars, 404, "", "")
			if !o.kr {
				request(krDailyBars, 404, "", "")
			}
			if !o.us {
				request(usDailyBars, 404, "", "")
			}
			switch tc.name {
			case "disabled":
				if calls.Load() != 0 {
					t.Fatal("disabled equities called KIS")
				}
			case "KR_only":
				request(krDailyBars, 200, "ok", "2.0")
			case "US_only":
				request(usDailyBars, 200, "ok", "3.0")
			case "shared_bucket":
				request(krDailyBars, 200, "ok", "2.0")
				request(usDailyBars, 200, "ok", "3.0")
				request(krDailyBars, 200, "rate_limited", "")
				request(usDailyBars, 200, "rate_limited", "")
				if calls.Load() != 2 {
					t.Fatalf("KIS calls = %d, want 2", calls.Load())
				}
				offset.Store(int64(500 * time.Millisecond))
				request(krDailyBars, 200, "ok", "2.0")
			default:
				request(krDailyBars, 200, "ok", "2.0")
				request(usDailyBars, 200, "rate_limited", "")
				offset.Store(int64(pilotInterval - time.Millisecond))
				request(usDailyBars, 200, "rate_limited", "")
				if calls.Load() != 1 {
					t.Fatalf("KIS calls = %d before P2 interval, want 1", calls.Load())
				}
				offset.Store(int64(pilotInterval))
				request(usDailyBars, 200, "ok", "3.0")
				request(krDailyBars, 200, "rate_limited", "")
			}
		})
	}
}

func TestKISDailyRetryAfterClosesAdmission(t *testing.T) {
	cal := filepath.Join(t.TempDir(), "sessions.json")
	if err := os.WriteFile(cal, []byte("{}"), 0600); err != nil {
		t.Fatal(err)
	}
	o, err := parseServe([]string{"-enabled", "-no-db", "-enable-kr", "-equity-calendar", cal,
		"-kis-rate", "100", "-kis-burst", "20"}, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	var calls atomic.Int64
	previous := http.DefaultTransport
	t.Cleanup(func() { http.DefaultTransport = previous })
	http.DefaultTransport = roundTripFunc(func(*http.Request) (*http.Response, error) {
		calls.Add(1)
		return &http.Response{StatusCode: http.StatusTooManyRequests, Header: http.Header{"Retry-After": {"10"}},
			Body: io.NopCloser(strings.NewReader("{}"))}, nil
	})
	var offset atomic.Int64
	base := time.Date(2026, 12, 11, 15, 0, 0, 0, time.UTC)
	srv, cleanup, err := buildWithClock(t.Context(), o, env(map[string]string{
		defaultTokenEnv: token, "KIS_APP_KEY": "fixture-key", "KIS_APP_SECRET": "fixture-secret",
		"BACKFILL_TOKEN_REDIS_URL": equityRedis(t, "$-1\r\n"),
	}), slog.New(slog.DiscardHandler), func() time.Time { return base.Add(time.Duration(offset.Load())) })
	if err != nil {
		t.Fatal(err)
	}
	defer cleanup()
	request := func(symbol string, wantCalls int64) {
		t.Helper()
		req := httptest.NewRequest(http.MethodGet, strings.Replace(krDailyBars, "005930", symbol, 1), nil)
		req.Header.Set("Authorization", "Bearer "+token)
		rec := httptest.NewRecorder()
		srv.Handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"state":"rate_limited"`) || calls.Load() != wantCalls {
			t.Fatalf("symbol=%s calls=%d, want %d, HTTP %d: %s", symbol, calls.Load(), wantCalls, rec.Code, rec.Body)
		}
	}
	request("005930", 1)
	offset.Store(int64(10*time.Second - time.Millisecond))
	request("000660", 1)
	offset.Store(int64(10 * time.Second))
	request("000660", 2)
}

type activatingPilot struct {
	firstLookup chan struct{}
	release     chan struct{}
	calls       atomic.Int64
}

func (p *activatingPilot) Get(context.Context, string) (string, bool, error) {
	if p.calls.Add(1) == 1 {
		close(p.firstLookup)
		<-p.release
		return "", false, nil
	}
	return "1", true, nil
}

func TestKISDailyP2LookupAndAdmissionAreSerialized(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		pilot := &activatingPilot{firstLookup: make(chan struct{}), release: make(chan struct{})}
		budget, err := newKISBudget(pilot, time.Now, 2, 2)
		if err != nil {
			t.Fatal(err)
		}
		first, second := make(chan error, 1), make(chan error, 1)
		go func() { first <- budget.admitDaily(t.Context(), dailycandle.KISDomesticDailyPath) }()
		<-pilot.firstLookup
		go func() { second <- budget.admitDaily(t.Context(), dailycandle.KISOverseasDailyPath) }()
		synctest.Wait()
		close(pilot.release)
		if err := <-first; err != nil {
			t.Fatalf("first admission: %v", err)
		}
		var refusal *ratebudget.Refusal
		if err := <-second; !errors.As(err, &refusal) || refusal.RetryAfter != pilotInterval {
			t.Fatalf("second admission: %v, want P2 refusal", err)
		}
	})
}
