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

	"github.com/mgh3326/fillwire/internal/chartapi"
	"github.com/mgh3326/fillwire/internal/chartstore"
	"github.com/mgh3326/fillwire/internal/dailycandle"
	"github.com/mgh3326/fillwire/internal/marketminute"
	"github.com/mgh3326/fillwire/internal/ratebudget"
	"github.com/mgh3326/fillwire/internal/sourcepool"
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
			args := []string{"-enabled", "-no-db", "-max-wait", "200ms", "-fill-timeout", "200ms"}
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

func TestKRGatedKiwoomWritesFirstPageReceipt(t *testing.T) {
	dir := t.TempDir()
	cal, gate, shadow := filepath.Join(dir, "calendar.json"), filepath.Join(dir, "gate.json"), filepath.Join(dir, "shadow.jsonl")
	if err := os.WriteFile(cal, []byte("{}"), 0600); err != nil {
		t.Fatal(err)
	}
	kiwoom := &failingEquitySource{name: sourcepool.SourceKiwoom, pool: sourcepool.PoolKRXRegular}
	entries, err := json.Marshal(gateFallback(t, kiwoom.pool, kiwoom))
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(gate, entries, 0600); err != nil {
		t.Fatal(err)
	}
	o, err := parseServe([]string{"-enabled", "-no-db", "-enable-kr", "-equity-calendar", cal, "-equity-gate", gate, "-max-wait", "4s", "-fill-timeout", "5s", "-write-mode", "shadow", "-shadow-out", shadow}, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	base := time.Date(2026, 12, 10, 0, 5, 0, 0, time.UTC)
	var pages atomic.Int64
	clock := func() time.Time { return base.Add(time.Duration(pages.Load()) * time.Second) }
	previous := http.DefaultTransport
	t.Cleanup(func() { http.DefaultTransport = previous })
	http.DefaultTransport = roundTripFunc(func(r *http.Request) (*http.Response, error) {
		if r.URL.Host == "openapi.koreainvestment.com:9443" {
			return &http.Response{StatusCode: http.StatusTooManyRequests, Body: io.NopCloser(strings.NewReader("{}"))}, nil
		}
		if r.URL.Host != "api.kiwoom.com" {
			return nil, fmt.Errorf("unexpected fixture host %s", r.URL.Host)
		}
		minutes := `{"cur_prc":"3","trde_qty":"1","cntr_tm":"20261210090300","open_pric":"3","high_pric":"3","low_pric":"3"}`
		headers := http.Header{}
		if pages.Add(1) == 1 {
			headers.Set("cont-yn", "Y")
			headers.Set("next-key", "fixture")
		} else {
			minutes += `,{"cur_prc":"1","trde_qty":"1","cntr_tm":"20261210090100","open_pric":"1","high_pric":"1","low_pric":"1"}`
		}
		return &http.Response{StatusCode: http.StatusOK, Header: headers,
			Body: io.NopCloser(strings.NewReader(`{"return_code":0,"stk_min_pole_chart_qry":[` + minutes + `]}`))}, nil
	})
	srv, cleanup, err := buildWithClock(t.Context(), o, env(map[string]string{
		defaultTokenEnv: token, "KIS_APP_KEY": "fixture", "KIS_APP_SECRET": "fixture",
		"BACKFILL_TOKEN_REDIS_URL": equityRedis(t, "$-1\r\n"), "KIWOOM_ACCESS_TOKEN": "fixture",
	}), slog.New(slog.DiscardHandler), clock)
	if err != nil {
		t.Fatal(err)
	}
	defer cleanup()
	path := strings.Replace(krBars, "00:02:00Z", "00:04:00Z", 1)
	req := httptest.NewRequest(http.MethodGet, path, nil)
	req.Header.Set("Authorization", "Bearer "+token)
	rec := httptest.NewRecorder()
	srv.Handler.ServeHTTP(rec, req)
	file, err := os.Open(shadow)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	rows, err := chartstore.ReadShadow(file)
	if err != nil {
		t.Fatal(err)
	}
	var receipts []string
	for _, row := range rows {
		if row.Source == sourcepool.SourceKiwoom {
			receipts = append(receipts, row.FirstReceivedAt)
		}
	}
	if rec.Code != 200 || pages.Load() != 2 || len(receipts) != 2 ||
		receipts[0] != base.Add(2*time.Second).Format(time.RFC3339) || receipts[1] != base.Add(time.Second).Format(time.RFC3339) {
		t.Fatalf("pages=%d shadow receipts=%v response=%s", pages.Load(), receipts, rec.Body)
	}
}

func TestKBCandidateRefusesMissingChartHeadersBeforeTokenOpen(t *testing.T) {
	o := equityOptions{kbClass: "kospi"}
	_, err := o.candidate(sourcepool.SourceKB, nil, nil, time.Now, func(string) string { return "" })
	if err == nil || !strings.Contains(err.Error(), "KB_CHART_IP_ADDR") || !strings.Contains(err.Error(), "KB_CHART_MAC_ADDR") {
		t.Fatalf("KB candidate error = %v", err)
	}
}

func TestUSKISTrailingPageWritesVerifiedBars(t *testing.T) {
	dir := t.TempDir()
	cal, shadow := filepath.Join(dir, "calendar.json"), filepath.Join(dir, "shadow.jsonl")
	if err := os.WriteFile(cal, []byte("{}"), 0600); err != nil {
		t.Fatal(err)
	}
	o, err := parseServe([]string{"-enabled", "-no-db", "-enable-us", "-equity-calendar", cal, "-write-mode", "shadow", "-shadow-out", shadow}, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	base := time.Date(2026, 12, 11, 17, 1, 0, 0, time.UTC)
	var calls atomic.Int64
	clock := func() time.Time { return base.Add(time.Duration(calls.Load()) * time.Second) }
	start := time.Date(2026, 12, 11, 10, 0, 0, 0, marketminute.Eastern)
	rows := make([]map[string]string, 120)
	for i := range rows {
		at := start.Add(time.Duration(i) * time.Minute)
		rows[i] = map[string]string{"xymd": "20261211", "xhms": at.Format("150405"), "open": "3", "high": "3", "low": "3", "last": "3", "evol": "1", "eamt": "3"}
	}
	body, err := json.Marshal(map[string]any{"rt_cd": "0", "output2": rows})
	if err != nil {
		t.Fatal(err)
	}
	previous := http.DefaultTransport
	t.Cleanup(func() { http.DefaultTransport = previous })
	http.DefaultTransport = roundTripFunc(func(r *http.Request) (*http.Response, error) {
		calls.Add(1)
		return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(string(body)))}, nil
	})
	srv, cleanup, err := buildWithClock(t.Context(), o, env(map[string]string{
		defaultTokenEnv: token, "KIS_APP_KEY": "fixture", "KIS_APP_SECRET": "fixture",
		"BACKFILL_TOKEN_REDIS_URL": equityRedis(t, "$-1\r\n"),
	}), slog.New(slog.DiscardHandler), clock)
	if err != nil {
		t.Fatal(err)
	}
	defer cleanup()
	req := httptest.NewRequest(http.MethodGet, strings.Replace(usBars, "14:31:00Z", "17:00:00Z", 1), nil)
	req.Header.Set("Authorization", "Bearer "+token)
	rec := httptest.NewRecorder()
	srv.Handler.ServeHTTP(rec, req)
	var out struct{ Bars []struct{ Status string } }
	if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil || len(out.Bars) != 150 {
		t.Fatalf("invalid response: HTTP %d, %d bars, %v", rec.Code, len(out.Bars), err)
	}
	for i, b := range out.Bars {
		want := "not_collected"
		if i >= 30 {
			want = "confirmed"
		}
		if b.Status != want {
			t.Fatalf("slot %d status %q, want %q", i, b.Status, want)
		}
	}
	file, err := os.Open(shadow)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	written, err := chartstore.ReadShadow(file)
	if err != nil {
		t.Fatal(err)
	}
	count := 0
	for _, b := range written {
		if b.Source == sourcepool.SourceKIS {
			count++
			if b.FirstReceivedAt != base.Add(time.Second).Format(time.RFC3339) {
				t.Fatalf("first receipt %s", b.FirstReceivedAt)
			}
		}
	}
	if count != 120 || calls.Load() != 1 {
		t.Fatalf("wrote %d bars from %d pages", count, calls.Load())
	}
}

func TestKISDatedContinuation(t *testing.T) {
	for _, tc := range []struct {
		name, pilot, wait, fillTimeout, state string
		calls                                 int64
	}{
		{"P2_next_page", "$1\r\n1\r\n", "1260ms", "1260ms", "ok", 2},
		{"bucket_next_page", "$-1\r\n", "700ms", "700ms", "ok", 2},
		{"missing_baseline_stops_at_first_page", "$1\r\n1\r\n", "300ms", "300ms", "ok", 1},
		{"broker_429_keeps_validated_bars", "$-1\r\n", "500ms", "500ms", "rate_limited", 2},
		{"broker_quota_code_keeps_validated_bars", "$-1\r\n", "500ms", "500ms", "rate_limited", 2},
		{"slow_page_keeps_validated_suffix", "$1\r\n1\r\n", "1800ms", "1800ms", "partial", 2},
		{"deadline_keeps_validated_suffix", "$1\r\n1\r\n", "500ms", "600ms", "rate_limited", 1},
		{"baseline_on_previous_page", "$1\r\n1\r\n", "1260ms", "1260ms", "ok", 2},
		{"reset_before_baseline", "$-1\r\n", "3s", "4s", "ok", 2},
		{"invalid_older_baseline", "$-1\r\n", "500ms", "500ms", "partial", 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cal := filepath.Join(t.TempDir(), "sessions.json")
			if err := os.WriteFile(cal, []byte("{}"), 0600); err != nil {
				t.Fatal(err)
			}
			args := []string{"-enabled", "-no-db", "-enable-kr", "-equity-calendar", cal, "-max-wait", tc.wait, "-fill-timeout", tc.fillTimeout}
			if tc.name == "bucket_next_page" {
				args = append(args, "-kis-burst", "1")
			}
			var shadowPath string
			if tc.state == "rate_limited" || tc.name == "slow_page_keeps_validated_suffix" {
				shadowPath = filepath.Join(t.TempDir(), "shadow.jsonl")
				args = append(args, "-write-mode", "shadow", "-shadow-out", shadowPath)
			}
			o, err := parseServe(args, io.Discard)
			if err != nil {
				t.Fatal(err)
			}
			var calls atomic.Int64
			previous := http.DefaultTransport
			t.Cleanup(func() { http.DefaultTransport = previous })
			http.DefaultTransport = roundTripFunc(func(r *http.Request) (*http.Response, error) {
				calls.Add(1)
				var rows string
				switch r.URL.Query().Get("FID_INPUT_HOUR_1") {
				case "090400":
					rows = `{"stck_bsop_date":"20261210","stck_cntg_hour":"090400","stck_oprc":"5","stck_hgpr":"5","stck_lwpr":"5","stck_prpr":"5","cntg_vol":"1","acml_tr_pbmn":"17"},
     {"stck_bsop_date":"20261210","stck_cntg_hour":"090300","stck_oprc":"4","stck_hgpr":"4","stck_lwpr":"4","stck_prpr":"4","cntg_vol":"1","acml_tr_pbmn":"13"},
     {"stck_bsop_date":"20261210","stck_cntg_hour":"090200","stck_oprc":"3","stck_hgpr":"3","stck_lwpr":"3","stck_prpr":"3","cntg_vol":"1","acml_tr_pbmn":"9"}`
				case "090300":
					rows = `{"stck_bsop_date":"20261210","stck_cntg_hour":"090300","stck_oprc":"4","stck_hgpr":"4","stck_lwpr":"4","stck_prpr":"4","cntg_vol":"1","acml_tr_pbmn":"13"},
     {"stck_bsop_date":"20261210","stck_cntg_hour":"090200","stck_oprc":"3","stck_hgpr":"3","stck_lwpr":"3","stck_prpr":"3","cntg_vol":"1","acml_tr_pbmn":"9"}`
				case "090100":
					switch tc.name {
					case "broker_429_keeps_validated_bars":
						return &http.Response{StatusCode: http.StatusTooManyRequests, Body: io.NopCloser(strings.NewReader("{}"))}, nil
					case "broker_quota_code_keeps_validated_bars":
						return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(`{"rt_cd":"1","msg_cd":"EGW00201"}`))}, nil
					}
					if tc.name == "slow_page_keeps_validated_suffix" {
						<-r.Context().Done()
						return nil, r.Context().Err()
					}
					rows = `{"stck_bsop_date":"20261210","stck_cntg_hour":"090100","stck_oprc":"2","stck_hgpr":"2","stck_lwpr":"2","stck_prpr":"2","cntg_vol":"1","acml_tr_pbmn":"5"},
     {"stck_bsop_date":"20261210","stck_cntg_hour":"090000","stck_oprc":"1","stck_hgpr":"1","stck_lwpr":"1","stck_prpr":"1","cntg_vol":"1","acml_tr_pbmn":"1"}`
				case "090200":
					rows = `{"stck_bsop_date":"20261210","stck_cntg_hour":"090200","stck_oprc":"3","stck_hgpr":"3","stck_lwpr":"3","stck_prpr":"3","cntg_vol":"1","acml_tr_pbmn":"9"},
					{"stck_bsop_date":"20261210","stck_cntg_hour":"090100","stck_oprc":"2","stck_hgpr":"2","stck_lwpr":"2","stck_prpr":"2","cntg_vol":"1","acml_tr_pbmn":"5"}`
				case "090000":
					rows = `{"stck_bsop_date":"20261210","stck_cntg_hour":"090000","stck_oprc":"1","stck_hgpr":"1","stck_lwpr":"1","stck_prpr":"1","cntg_vol":"1","acml_tr_pbmn":"1"}`
				default:
					t.Error("unexpected dated cursor")
					return nil, fmt.Errorf("unexpected dated cursor")
				}
				if tc.name == "reset_before_baseline" && r.URL.Query().Get("FID_INPUT_HOUR_1") == "090100" {
					rows = strings.Replace(rows, `"acml_tr_pbmn":"5"`, `"acml_tr_pbmn":"25"`, 1)
				}
				if tc.name == "invalid_older_baseline" && r.URL.Query().Get("FID_INPUT_HOUR_1") == "090100" {
					rows = strings.Replace(rows, `"stck_oprc":"2",`, "", 1)
				}
				if tc.name == "missing_baseline_stops_at_first_page" {
					rows = strings.Replace(rows, `,"acml_tr_pbmn":"9"`, "", 1)
				}
				payload := `{"rt_cd":"0","output2":[` + rows + `]}`
				return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(payload))}, nil
			})
			start := time.Now()
			base := time.Date(2026, 12, 11, 15, 0, 0, 0, time.UTC)
			srv, cleanup, err := buildWithClock(t.Context(), o, env(map[string]string{
				defaultTokenEnv: token, "KIS_APP_KEY": "fixture-key", "KIS_APP_SECRET": "fixture-secret",
				"BACKFILL_TOKEN_REDIS_URL": equityRedis(t, tc.pilot),
			}), slog.New(slog.DiscardHandler), func() time.Time { return base.Add(time.Since(start)) })
			if err != nil {
				t.Fatal(err)
			}
			defer cleanup()
			path := strings.Replace(krBars, "00:02:00Z", "00:03:00Z", 1)
			wantBars := 2
			switch tc.name {
			case "P2_next_page", "bucket_next_page":
				wantBars = 3
				path = strings.Replace(path, "00:03:00Z", "00:04:00Z", 1)
			case "deadline_keeps_validated_suffix", "slow_page_keeps_validated_suffix", "broker_429_keeps_validated_bars", "broker_quota_code_keeps_validated_bars":
				wantBars = 4
				path = strings.Replace(path, "00:03:00Z", "00:05:00Z", 1)
			case "invalid_older_baseline":
				wantBars = 3
				path = strings.Replace(path, "from=2026-12-10T00:01:00Z", "from=2026-12-10T00:02:00Z", 1)
				path = strings.Replace(path, "to=2026-12-10T00:03:00Z", "to=2026-12-10T00:05:00Z", 1)
			case "reset_before_baseline", "missing_baseline_stops_at_first_page":
				wantBars = 1
				path = strings.Replace(path, "from=2026-12-10T00:01:00Z", "from=2026-12-10T00:03:00Z", 1)
				path = strings.Replace(path, "to=2026-12-10T00:03:00Z", "to=2026-12-10T00:04:00Z", 1)
			}
			req := httptest.NewRequest(http.MethodGet, path, nil)
			req.Header.Set("Authorization", "Bearer "+token)
			rec := httptest.NewRecorder()
			srv.Handler.ServeHTTP(rec, req)
			var body struct {
				Fill struct{ State string }
				Bars []struct {
					Status, Value   string
					FirstReceivedAt string `json:"first_received_at"`
				}
			}
			if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
				t.Fatal(err)
			}
			if rec.Code != 200 || body.Fill.State != tc.state || calls.Load() != tc.calls || len(body.Bars) != wantBars {
				t.Fatalf("calls=%d status=%d body=%s", calls.Load(), rec.Code, rec.Body)
			}
			wantValue := "4"
			if tc.name == "reset_before_baseline" || tc.name == "missing_baseline_stops_at_first_page" {
				wantValue = ""
			}
			if last := body.Bars[wantBars-1]; last.Status != "confirmed" || last.Value != wantValue {
				t.Fatalf("validated suffix missing: %s", rec.Body)
			}
			if tc.state == "ok" && wantValue != "" && (body.Bars[0].Status != "confirmed" || body.Bars[0].Value != "4") {
				t.Fatalf("preceding page baseline missing: %s", rec.Body)
			}
			if tc.name == "invalid_older_baseline" {
				for _, b := range body.Bars {
					if b.Status != "confirmed" || b.FirstReceivedAt == "" {
						t.Fatalf("invalid baseline dropped requested price or receipt: %s", rec.Body)
					}
				}
				if body.Bars[0].Value != "" || body.Bars[1].Value != "4" {
					t.Fatalf("turnover did not restart from the first valid cumulative sample: %s", rec.Body)
				}
			}
			if shadowPath != "" {
				if body.Bars[0].Status != "not_collected" || body.Bars[1].Status != "confirmed" ||
					body.Bars[1].Value != "" || body.Bars[2].Status != "confirmed" || body.Bars[2].Value != "" {
					t.Fatalf("want all received bars, with NULL values until the cumulative baseline is proven: %s", rec.Body)
				}
				f, err := os.Open(shadowPath)
				if err != nil {
					t.Fatal(err)
				}
				defer f.Close()
				rows, err := chartstore.ReadShadow(f)
				if err != nil {
					t.Fatal(err)
				}
				var receipts []string
				for _, row := range rows {
					if row.Time != "" {
						if len(receipts) < 2 && row.Value != nil {
							t.Fatalf("unproven turnover persisted in %s: %s", row.Time, *row.Value)
						}
						receipts = append(receipts, row.FirstReceivedAt)
					}
				}
				receipt := body.Bars[wantBars-1].FirstReceivedAt
				received, parseErr := time.Parse(time.RFC3339Nano, receipt)
				if len(receipts) != 3 || parseErr != nil || receipts[0] != receipt || receipts[1] != receipt || receipts[2] != receipt ||
					(tc.name == "slow_page_keeps_validated_suffix" && !received.Before(base.Add(pilotInterval))) {
					t.Fatalf("shadow receipts = %v, want the validated page receipt %q", receipts, receipt)
				}
			}
		})
	}
}

type failingEquitySource struct {
	name  string
	pool  sourcepool.Pool
	err   error
	read  func(context.Context, sourcepool.Item) sourcepool.Result
	rate  float64
	calls atomic.Int64
}

func (s *failingEquitySource) Name() string             { return s.name }
func (*failingEquitySource) Host() sourcepool.Host      { return sourcepool.HostLive }
func (s *failingEquitySource) Pools() []sourcepool.Pool { return []sourcepool.Pool{s.pool} }
func (s *failingEquitySource) Budget() ratebudget.Provider {
	limit := ratebudget.Limit{Rate: s.rate, Burst: 1}
	return ratebudget.Provider{Name: s.name, AccountRef: s.name, Limit: limit, Endpoints: []ratebudget.Endpoint{{Name: "TEST|/bars", Limit: limit}}}
}
func (s *failingEquitySource) Key(sourcepool.Item) (ratebudget.Key, error) {
	return ratebudget.Key{Provider: s.name, AccountRef: s.name, Endpoint: "TEST|/bars"}, nil
}
func (s *failingEquitySource) Fetch(ctx context.Context, item sourcepool.Item) sourcepool.Result {
	s.calls.Add(1)
	if s.read != nil {
		return s.read(ctx, item)
	}
	return sourcepool.Result{Err: s.err, Local: true}
}

func TestEquityKeepsBudgetStateWhenFallbackFails(t *testing.T) {
	now := func() time.Time { return time.Date(2026, 12, 11, 15, 0, 0, 0, time.UTC) }
	calendar, err := marketminute.LoadCalendar([]byte("{}"))
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		pool sourcepool.Pool
		path string
	}{
		{sourcepool.PoolKRXRegular, krBars},
		{sourcepool.PoolUSRegular, usBars},
	} {
		t.Run(string(tc.pool), func(t *testing.T) {
			kis := &failingEquitySource{name: sourcepool.SourceKIS, pool: tc.pool, rate: 20,
				read: func(context.Context, sourcepool.Item) sourcepool.Result {
					return sourcepool.Result{Err: marketminute.ErrRateLimited, StatusCode: http.StatusTooManyRequests, RateLimited: true}
				}}
			fallback := &failingEquitySource{name: "fallback", pool: tc.pool, err: errors.New("token unavailable"), rate: 1}
			entries := gateFallback(t, tc.pool, fallback)
			o := equityOptions{kr: tc.pool.Market() == "kr", us: tc.pool.Market() == "us"}
			adapters, err := o.equityAdapters(calendar, kis, nil, now, entries, []sourcepool.Source{fallback}, chartapi.DefaultFillTimeout)
			if err != nil {
				t.Fatal(err)
			}
			registry, err := chartapi.NewRegistry(adapters...)
			if err != nil {
				t.Fatal(err)
			}
			service, err := chartapi.New(chartapi.Config{Registry: registry, Now: now})
			if err != nil {
				t.Fatal(err)
			}
			req := httptest.NewRequest(http.MethodGet, tc.path, nil)
			req.Header.Set("Authorization", "Bearer "+token)
			rec := httptest.NewRecorder()
			chartapi.Handler(service, token).ServeHTTP(rec, req)
			if rec.Code != 200 || kis.calls.Load() != 1 || fallback.calls.Load() != 1 ||
				!strings.Contains(rec.Body.String(), `"state":"rate_limited"`) {
				t.Fatalf("KIS=%d fallback=%d status=%d body=%s", kis.calls.Load(), fallback.calls.Load(), rec.Code, rec.Body)
			}
		})
	}
}

func gateFallback(t *testing.T, pool sourcepool.Pool, fallback sourcepool.Source) []sourcepool.GateEntry {
	t.Helper()
	path := filepath.Join(t.TempDir(), "gate-report.json")
	overlap := sourcepool.DefaultMinOverlap
	if err := sourcepool.WriteReport(path, sourcepool.Report{
		Version: sourcepool.ReportVersion, Source: fallback.Name(), Host: fallback.Host(), Pool: pool,
		Reference: sourcepool.SourceKIS, MinOverlap: overlap, Overlap: overlap, Matched: overlap, Verdict: sourcepool.VerdictPass,
	}); err != nil {
		t.Fatal(err)
	}
	return []sourcepool.GateEntry{{Source: fallback.Name(), Pool: pool, State: sourcepool.GatePassed, Report: path}}
}

func TestKRFallbackPreservesFirstReceiptWhenItRunsOutOfTime(t *testing.T) {
	for _, mode := range []string{"error", "timeout", "served"} {
		t.Run(mode, func(t *testing.T) {
			pool := sourcepool.PoolKRXRegular
			receipt := time.Date(2026, 12, 10, 0, 2, 30, 0, time.UTC)
			clock := func() time.Time { return receipt.Add(time.Hour) }
			result := func(item sourcepool.Item) marketminute.Bar {
				return marketminute.Bar{TimeUTC: item.From, Symbol: item.Symbol, Venue: item.Venue,
					SessionSegment: "KRX_REGULAR", Open: "3", High: "3", Low: "3", Close: "3", Volume: "1", ReceivedAt: receipt}
			}
			kis := &failingEquitySource{name: sourcepool.SourceKIS, pool: pool, rate: 20,
				read: func(_ context.Context, item sourcepool.Item) sourcepool.Result {
					return sourcepool.Result{Bars: []marketminute.Bar{result(item)}, Partial: true, Err: sourcepool.ErrBudgetWait, Local: true}
				}}
			fallback := &failingEquitySource{name: "fallback", pool: pool, rate: 1,
				read: func(ctx context.Context, item sourcepool.Item) sourcepool.Result {
					switch mode {
					case "timeout":
						<-ctx.Done()
						return sourcepool.Result{Err: ctx.Err()}
					case "served":
						bar := result(item)
						bar.ReceivedAt = receipt.Add(time.Second)
						return sourcepool.Result{Bars: []marketminute.Bar{bar}}
					default:
						return sourcepool.Result{Err: errors.New("failed fallback")}
					}
				}}
			entries := gateFallback(t, pool, fallback)
			cal, err := marketminute.LoadCalendar([]byte("{}"))
			if err != nil {
				t.Fatal(err)
			}
			synctest.Test(t, func(t *testing.T) {
				const timeout = 250 * time.Millisecond
				adapters, err := (equityOptions{kr: true}).equityAdapters(cal, kis, nil, clock, entries, []sourcepool.Source{fallback}, timeout)
				if err != nil {
					t.Fatal(err)
				}
				registry, err := chartapi.NewRegistry(adapters...)
				if err != nil {
					t.Fatal(err)
				}
				writer := &equityWriter{}
				service, err := chartapi.New(chartapi.Config{Registry: registry, Now: clock, MaxWait: timeout, FillTimeout: timeout, Writer: writer})
				if err != nil {
					t.Fatal(err)
				}
				q := chartapi.Query{Market: "kr", Venue: "KRX", Symbol: "005930", Interval: chartapi.Interval1m,
					From: receipt.Truncate(time.Minute).Add(-time.Minute), To: receipt.Truncate(time.Minute)}
				response, err := service.Bars(t.Context(), q)
				wantState, wantReceipt := chartapi.FillRateLimited, receipt
				if mode == "served" {
					wantState, wantReceipt = chartapi.FillOK, receipt.Add(time.Second)
				}
				if err != nil || response.Fill.State != wantState || fallback.calls.Load() != 1 ||
					len(writer.bars) != 1 || !writer.bars[0].FirstReceivedAt.Equal(wantReceipt) {
					t.Fatalf("response=%+v error=%v fallback calls=%d writes=%+v", response, err, fallback.calls.Load(), writer.bars)
				}
			})
		})
	}
}

type equityWriter struct{ bars []chartapi.Bar }

func (*equityWriter) Mode() chartapi.WriteMode { return chartapi.WriteShadow }

func (w *equityWriter) Write(ctx context.Context, _ chartapi.Series, bars []chartapi.Bar) (int, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	w.bars = append(w.bars, bars...)
	return len(bars), nil
}

type slowPilotLookup struct{}

func (slowPilotLookup) Get(ctx context.Context, _ string) (string, bool, error) {
	<-ctx.Done()
	return "", false, ctx.Err()
}

func TestKISContinuationReservesTimeForPilotLookup(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		budget, err := newKISBudget(slowPilotLookup{}, time.Now, 2, 2)
		if err != nil {
			t.Fatal(err)
		}
		deadline := time.Now().Add(1500 * time.Millisecond)
		ctx, cancel := context.WithDeadline(t.Context(), deadline)
		defer cancel()
		if err := budget.admit(ctx); err != nil {
			t.Fatal(err)
		}
		err = budget.admitKR(ctx)
		if !errors.Is(err, sourcepool.ErrBudgetWait) || time.Now().After(deadline) {
			t.Fatalf("continuation completed %s before deadline with %v; want a bounded budget refusal", time.Until(deadline), err)
		}
	})
}

func TestKISAdmitsContinuationWhenPilotLookupFitsRemainingTime(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		budget, err := newKISBudget(activePilot{}, time.Now, 2, 2)
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(t.Context(), pilotInterval+50*time.Millisecond)
		defer cancel()
		if err := budget.admitKR(ctx); err != nil {
			t.Fatalf("first request: %v", err)
		}
		start := time.Now()
		if err := budget.admitKR(ctx); err != nil || time.Since(start) != pilotInterval {
			t.Fatalf("continuation completed in %s with %v", time.Since(start), err)
		}
	})
}

type activePilot struct{}

func (activePilot) Get(context.Context, string) (string, bool, error) { return "1", true, nil }

func TestKISAdmissionDeadlineWithoutRefusalIsTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		budget, err := newKISBudget(slowPilotLookup{}, time.Now, 2, 2)
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(t.Context(), 25*time.Millisecond)
		defer cancel()
		if err := budget.admitKR(ctx); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("admission returned %v, want deadline exceeded", err)
		}
	})
}

func TestEquityShortFillAdmitsImmediatelyAvailableFirstSlot(t *testing.T) {
	for _, tc := range []struct {
		pool sourcepool.Pool
		path string
	}{
		{sourcepool.PoolKRXRegular, krBars},
		{sourcepool.PoolUSRegular, usBars},
	} {
		t.Run(string(tc.pool), func(t *testing.T) {
			cal, err := marketminute.LoadCalendar([]byte("{}"))
			if err != nil {
				t.Fatal(err)
			}
			synctest.Test(t, func(t *testing.T) {
				const timeout = 25 * time.Millisecond
				now := func() time.Time { return time.Date(2026, 12, 11, 15, 0, 0, 0, time.UTC) }
				kis := &failingEquitySource{name: sourcepool.SourceKIS, pool: tc.pool, rate: 1}
				o := equityOptions{kr: tc.pool.Market() == "kr", us: tc.pool.Market() == "us"}
				adapters, err := o.equityAdapters(cal, kis, nil, now, nil, nil, timeout)
				if err != nil {
					t.Fatal(err)
				}
				registry, err := chartapi.NewRegistry(adapters...)
				if err != nil {
					t.Fatal(err)
				}
				service, err := chartapi.New(chartapi.Config{Registry: registry, Now: now, FillTimeout: timeout, MaxWait: 20 * time.Millisecond})
				if err != nil {
					t.Fatal(err)
				}
				req := httptest.NewRequest(http.MethodGet, tc.path, nil)
				req.Header.Set("Authorization", "Bearer "+token)
				rec := httptest.NewRecorder()
				chartapi.Handler(service, token).ServeHTTP(rec, req)
				if rec.Code != 200 || kis.calls.Load() != 1 || !strings.Contains(rec.Body.String(), `"state":"ok"`) {
					t.Fatalf("calls=%d status=%d body=%s", kis.calls.Load(), rec.Code, rec.Body)
				}
			})
		})
	}
}

func TestEquitySlowPoolSlotTimesOutHTTPAndResumesFill(t *testing.T) {
	t.Run("KR", func(t *testing.T) {
		testEquitySlowPoolSlot(t, "-enable-kr", krBars, "005930", "000660", "1")
	})
	t.Run("US", func(t *testing.T) {
		testEquitySlowPoolSlot(t, "-enable-us", usBars, "AAPL", "MSFT", "1")
	})
}

func TestEquityFirstPoolSlotBeyondFillDeadlineIsRateLimited(t *testing.T) {
	testEquitySlowPoolSlot(t, "-enable-kr", krBars, "005930", "000660", "10")
}

func testEquitySlowPoolSlot(t *testing.T, flag, path, first, second, retryAfter string) {
	t.Helper()
	cal := filepath.Join(t.TempDir(), "sessions.json")
	if err := os.WriteFile(cal, []byte("{}"), 0600); err != nil {
		t.Fatal(err)
	}
	o, err := parseServe([]string{"-enabled", "-no-db", flag, "-equity-calendar", cal,
		"-max-wait", "200ms", "-fill-timeout", "1800ms"}, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	var calls atomic.Int64
	resumed := make(chan struct{})
	previous := http.DefaultTransport
	finished := make(chan struct{})
	t.Cleanup(func() { http.DefaultTransport = previous })
	http.DefaultTransport = roundTripFunc(func(r *http.Request) (*http.Response, error) {
		if calls.Add(1) == 2 {
			close(resumed)
			defer close(finished)
		}
		return &http.Response{StatusCode: http.StatusTooManyRequests, Header: http.Header{"Retry-After": {retryAfter}},
			Body: io.NopCloser(strings.NewReader("{}"))}, nil
	})
	now := func() time.Time { return time.Date(2026, 12, 11, 15, 0, 0, 0, time.UTC) }
	srv, cleanup, err := buildWithClock(t.Context(), o, env(map[string]string{
		defaultTokenEnv: token, "KIS_APP_KEY": "fixture-key", "KIS_APP_SECRET": "fixture-secret",
		"BACKFILL_TOKEN_REDIS_URL": equityRedis(t, "$-1\r\n"),
	}), slog.New(slog.DiscardHandler), now)
	if err != nil {
		t.Fatal(err)
	}
	defer cleanup()
	request := func(path string) string {
		t.Helper()
		req := httptest.NewRequest(http.MethodGet, path, nil)
		req.Header.Set("Authorization", "Bearer "+token)
		rec := httptest.NewRecorder()
		srv.Handler.ServeHTTP(rec, req)
		var body struct{ Fill struct{ State string } }
		if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil || rec.Code != http.StatusOK {
			t.Fatalf("HTTP %d: %s (%v)", rec.Code, rec.Body, err)
		}
		return body.Fill.State
	}
	if got := request(path); got != "rate_limited" {
		t.Fatalf("broker 429 produced fill state %q", got)
	}
	start := time.Now()
	if retryAfter == "10" {
		if got := request(strings.Replace(path, first, second, 1)); got != "rate_limited" || calls.Load() != 1 {
			t.Fatalf("first slot beyond fill deadline: state=%s, broker calls=%d", got, calls.Load())
		}
		return
	}
	if got := request(strings.Replace(path, first, second, 1)); got != "timeout" || calls.Load() != 1 || time.Since(start) > 450*time.Millisecond {
		t.Fatalf("second cache miss: state=%s, broker calls=%d, elapsed=%s; want timeout at the HTTP bound", got, calls.Load(), time.Since(start))
	}
	select {
	case <-resumed:
		<-finished
	case <-time.After(1500 * time.Millisecond):
		t.Fatal("background fill did not acquire the slot when it became available")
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

func TestServeEquityDailyFlagsAndSharedKISBudget(t *testing.T) {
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
