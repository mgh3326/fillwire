package chartapicmd

import (
	"bufio"
	"encoding/json"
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
	"time"

	"github.com/mgh3326/fillwire/internal/marketminute"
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
				var payload string
				switch r.Header.Get("tr_id") {
				case marketminute.DomesticDatedTR:
					if r.URL.Query().Get("FID_INPUT_DATE_1") != "20261210" || r.URL.Query().Get("FID_INPUT_HOUR_1") != "090100" {
						t.Error("KR read did not use the requested dated window")
					}
					payload = `{"rt_cd":"0","output2":[
						{"stck_bsop_date":"20261210","stck_cntg_hour":"090100","stck_oprc":"2","stck_hgpr":"2","stck_lwpr":"2","stck_prpr":"2","cntg_vol":"2","acml_tr_pbmn":"5"},
						{"stck_bsop_date":"20261210","stck_cntg_hour":"090000","stck_oprc":"1","stck_hgpr":"1","stck_lwpr":"1","stck_prpr":"1","cntg_vol":"1","acml_tr_pbmn":"1"}]}`
				case marketminute.OverseasTR:
					payload = `{"rt_cd":"0","output2":[{"xymd":"20261211","xhms":"093000","open":"3","high":"3","low":"3","last":"3","evol":"2","eamt":"6"}]}`
				default:
					t.Error("unexpected KIS transaction")
					return nil, fmt.Errorf("unexpected KIS transaction")
				}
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
					body.Bars[0].Close != close || body.Bars[0].Source != "KIS") {
					t.Fatalf("%s: missing fill in %s", path, rec.Body)
				}
			}
			if !o.kr {
				request(krBars, 404, "", "")
			}
			if !o.us {
				request(usBars, 404, "", "")
			}
			switch tc.name {
			case "disabled":
				if calls.Load() != 0 {
					t.Fatal("disabled equities called KIS")
				}
			case "KR_only":
				request(krBars, 200, "ok", "2")
			case "US_only":
				request(usBars, 200, "ok", "3")
			case "shared_bucket":
				request(krBars, 200, "ok", "2")
				request(usBars, 200, "ok", "3")
				request(krDailyBars, 200, "rate_limited", "")
				request(krBars, 200, "rate_limited", "")
				request(usBars, 200, "rate_limited", "")
				if calls.Load() != 2 {
					t.Fatalf("KIS calls = %d, want 2", calls.Load())
				}
				offset.Store(int64(500 * time.Millisecond))
				request(krBars, 200, "ok", "2")
			default:
				request(krBars, 200, "ok", "2")
				request(usBars, 200, "rate_limited", "")
				offset.Store(int64(pilotInterval - time.Millisecond))
				request(usBars, 200, "rate_limited", "")
				if calls.Load() != 1 {
					t.Fatalf("KIS calls = %d before P2 interval, want 1", calls.Load())
				}
				offset.Store(int64(pilotInterval))
				request(usBars, 200, "ok", "3")
				request(krDailyBars, 200, "rate_limited", "")
			}
		})
	}
}
