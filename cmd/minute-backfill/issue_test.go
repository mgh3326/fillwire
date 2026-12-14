package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/mgh3326/fillwire/internal/kst"
	"github.com/mgh3326/fillwire/internal/marketminute"
	"github.com/mgh3326/fillwire/internal/minutebackfill"
	"github.com/mgh3326/fillwire/internal/sourcepool"
	"github.com/mgh3326/fillwire/internal/sourcepool/nhchart"
)

// The sentinels stand for credentials: none may reach an error or an output.
const (
	sentinelKey    = "SENTINEL-APP-KEY"
	sentinelSecret = "SENTINEL-APP-SECRET"
	sentinelToken  = "SENTINEL-TOKEN"
)

const (
	kiwoomTokenURL   = "POST https://api.kiwoom.com/oauth2/token"
	kiwoomChartURL   = "POST https://api.kiwoom.com/api/dostk/chart"
	kbTokenURL       = "POST https://developer.kbsec.com:32484/oauth2/token"
	kbChartURL       = "POST https://developer.kbsec.com:32484/api/v1/ivs11560"
	nhTokenURL       = "POST https://api.nhplug.com:8443/oauth2/token"
	nhChartURL       = "POST " + nhchart.MockURL + nhchart.PeriodPath
	nhLiveKRChartURL = "POST " + nhchart.LiveURL + nhchart.KRPeriodPath
	nhLiveUSChartURL = "POST " + nhchart.LiveURL + nhchart.USPeriodPath
)

type sent struct{ target, auth, contentType, body string }

type reply struct {
	status int
	body   string
	header http.Header
	err    error
}

// brokers replaces the process's default transport, which every issuer and
// chart adapter of the command uses, so a test can never reach a real host.
type brokers struct {
	mu     sync.Mutex
	sent   []sent
	issued map[string]int
	answer func(target string, n int, body string) reply
}

type transportFunc func(*http.Request) (*http.Response, error)

func (f transportFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func fakeBrokers(t *testing.T, answer func(target string, n int, body string) reply) *brokers {
	t.Helper()
	b := &brokers{issued: map[string]int{}, answer: answer}
	previous := http.DefaultTransport
	t.Cleanup(func() { http.DefaultTransport = previous })
	http.DefaultTransport = transportFunc(func(r *http.Request) (*http.Response, error) {
		raw, _ := io.ReadAll(r.Body)
		target := r.Method + " " + r.URL.String()
		b.mu.Lock()
		b.sent = append(b.sent, sent{target: target, auth: r.Header.Get("Authorization"),
			contentType: r.Header.Get("Content-Type"), body: string(raw)})
		b.issued[target]++
		n := b.issued[target]
		b.mu.Unlock()
		out := b.answer(target, n, string(raw))
		if out.err != nil {
			return nil, out.err
		}
		if out.status == 0 {
			out.status = http.StatusOK
		}
		if out.header == nil {
			out.header = http.Header{}
		}
		return &http.Response{StatusCode: out.status, Header: out.header, Body: io.NopCloser(strings.NewReader(out.body)), Request: r}, nil
	})
	return b
}

func (b *brokers) count(target string) int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.issued[target]
}

func (b *brokers) auths(target string) []string {
	b.mu.Lock()
	defer b.mu.Unlock()
	var out []string
	for _, s := range b.sent {
		if s.target == target {
			out = append(out, s.auth)
		}
	}
	return out
}

// healthy answers every pinned route with synthetic rows for the asked day.
func healthy(target string, n int, body string) reply {
	var request map[string]any
	_ = json.Unmarshal([]byte(body), &request)
	day := func(object, field string) string {
		m := request
		if object != "" {
			m, _ = request[object].(map[string]any)
		}
		value, _ := m[field].(string)
		return value
	}
	switch target {
	case kiwoomTokenURL:
		return reply{body: fmt.Sprintf(`{"token":"%s-kiwoom-%d","token_type":"bearer","expires_dt":"20301231235959","return_code":0}`, sentinelToken, n)}
	case kbTokenURL:
		return reply{body: fmt.Sprintf(`{"dataHeader":{"processCode":"0000"},"dataBody":{"access_token":"%s-kb-%d","token_type":"Bearer","expires_in":86400}}`, sentinelToken, n)}
	case nhTokenURL:
		return reply{body: fmt.Sprintf(`{"access_token":"%s-nh-%d","expires_in":"86400"}`, sentinelToken, n)}
	case kiwoomChartURL:
		d := day("", "base_dt")
		row := `{"cntr_tm":"%s%s00","open_pric":"+70000","high_pric":"+70100","low_pric":"+69900","cur_prc":"+70050","trde_qty":"10"}`
		return reply{body: `{"return_code":0,"stk_min_pole_chart_qry":[` + fmt.Sprintf(row, d, "0901") + "," + fmt.Sprintf(row, d, "0900") + "]}"}
	case kbChartURL:
		d := day("dataBody", "strt_dy")
		row := `{"dt":"%s","tm":"%s00","opn_prc_p2":"70000","hgh_prc_p2":"70100","lw_prc_p2":"69900","cls_prc_p2":"70050","vlm":"10"}`
		return reply{body: `{"dataHeader":{"resultCode":"200","processFlag":"A"},"dataBody":{"out2":[` +
			fmt.Sprintf(row, d, "0900") + "," + fmt.Sprintf(row, d, "0901") + "]}}"}
	case nhChartURL:
		d := day("Input_0", "edate")
		row := `{"bsop_date":"%s","hhmmss":"%s00","stck_oprc":"70000","stck_hgpr":"70100","stck_lwpr":"69900","stck_prpr":"70050","vol":"10"}`
		return reply{body: `{"rsp_cd":"00000","Output_1":[` + fmt.Sprintf(row, d, "0900") + "," + fmt.Sprintf(row, d, "0901") + "]}"}
	}
	return reply{status: http.StatusNotFound}
}

// selfIssueEnv clears every managed-token setting and sets sentinel app keys.
func selfIssueEnv(t *testing.T) {
	t.Helper()
	t.Setenv("BACKFILL_TOKEN_REDIS_URL", "")
	t.Setenv("KB_CHART_IP_ADDR", "127.0.0.1")
	t.Setenv("KB_CHART_MAC_ADDR", "00-00-00-00-00-00")
	for _, name := range []string{"KIS", "KIWOOM", "NH", "KB", "TOSS"} {
		t.Setenv(name+"_TOKEN_CACHE_KEY", "")
		t.Setenv(name+"_ACCESS_TOKEN", "")
	}
	for _, prefix := range []string{"KIWOOM", "NHPLUG", "KB"} {
		t.Setenv(prefix+"_APP_KEY", sentinelKey)
		t.Setenv(prefix+"_APP_SECRET", sentinelSecret)
	}
}

func TestProbeReportsKBTokenIssuanceFailureStageWithZeroCalls(t *testing.T) {
	selfIssueEnv(t)
	b := fakeBrokers(t, func(target string, _ int, _ string) reply {
		if target == kbTokenURL {
			return reply{status: http.StatusUnauthorized, body: sentinelSecret}
		}
		return healthy(target, 1, "")
	})
	stdout, stderr, err := probeAll(t, "2026-11-30")
	if err == nil {
		t.Fatal("failed KB token issuance succeeded")
	}
	assertNoSecret(t, "failed probe", stdout, stderr, err.Error())
	var row probeRow
	for _, line := range strings.Split(strings.TrimSpace(stdout), "\n") {
		var candidate probeRow
		if json.Unmarshal([]byte(line), &candidate) == nil && candidate.Source == "KB" {
			row = candidate
		}
	}
	if row.Status != "error" || row.Calls != 0 || row.End != "adapter_failed" || row.Stage != "token_acquisition" || row.ErrorClass != "token_unavailable" {
		t.Fatalf("KB probe row = %+v, want adapter failure at token_acquisition/token_unavailable with calls=0; stdout=%s", row, stdout)
	}
	if b.count(kbChartURL) != 0 {
		t.Fatalf("KB chart requests = %d, want zero", b.count(kbChartURL))
	}
}

func TestKBProbeLabelsIncompleteAndOpenDayFailures(t *testing.T) {
	calendar, err := marketminute.LoadCalendar([]byte(`{}`))
	if err != nil {
		t.Fatal(err)
	}
	scope := minutebackfill.Scope{Market: "kr", Venue: "KRX"}
	makeSource := func(result sourcepool.Result) minutebackfill.Source {
		adapter := &gateFixtureSource{name: sourcepool.SourceKB, host: sourcepool.HostLive, pools: []sourcepool.Pool{sourcepool.PoolKRXRegular},
			fetch: func(context.Context, sourcepool.Item) sourcepool.Result { return result }}
		return minutebackfill.Adapter(adapter, 1000, "IVS11560", "UNADJUSTED", "kospi",
			map[minutebackfill.Scope]minutebackfill.Verification{scope: {Evidence: "fixture", OldestDay: "2026-01-01"}})
	}
	probe := func(day string, now time.Time, result sourcepool.Result) probeRow {
		t.Helper()
		var stdout strings.Builder
		env := minutebackfill.Environment{Calendar: calendar, Clock: clockFunc(func() time.Time { return now })}
		job := minutebackfill.Job{Scope: scope, Symbol: "000660", Day: day}
		err := printProbe(t.Context(), &stdout, env, []minutebackfill.Source{makeSource(result)}, []minutebackfill.Job{job})
		if err == nil {
			t.Fatal("failed KB probe returned no error")
		}
		var row probeRow
		if err := json.Unmarshal([]byte(strings.TrimSpace(stdout.String())), &row); err != nil {
			t.Fatalf("probe JSON %q: %v", stdout.String(), err)
		}
		return row
	}
	closedNow := time.Date(2026, 12, 13, 12, 0, 0, 0, kst.Zone)
	incomplete := probe("2026-11-30", closedNow, sourcepool.Result{Incomplete: true})
	if incomplete.End != "adapter_incomplete" || incomplete.Stage != "chart_response" || incomplete.ErrorClass != "incomplete_response" {
		t.Fatalf("incomplete KB probe row %+v", incomplete)
	}
	openDay := probe("2026-12-13", closedNow, sourcepool.Result{})
	if openDay.End != "day_not_closed" || openDay.Stage != "input_validation" || openDay.ErrorClass != "day_not_closed" || openDay.Calls != 0 {
		t.Fatalf("open-day KB probe row %+v", openDay)
	}
}

func TestProbeRejectsMissingKBHeaderEnvBeforeNetwork(t *testing.T) {
	selfIssueEnv(t)
	t.Setenv("KB_CHART_IP_ADDR", " ")
	b := fakeBrokers(t, healthy)
	_, stderr, err := probeAll(t, "2026-11-30")
	if err == nil || !strings.Contains(err.Error()+stderr, "KB_CHART_IP_ADDR") || !strings.Contains(err.Error()+stderr, "KB_CHART_MAC_ADDR") {
		t.Fatalf("missing header error = %v, stderr=%q", err, stderr)
	}
	if len(b.sent) != 0 {
		t.Fatalf("network requests = %d, want none", len(b.sent))
	}
}

func TestProbeNamesMissingKBTokenConfigurationBeforeNetwork(t *testing.T) {
	selfIssueEnv(t)
	t.Setenv("KB_APP_KEY", "")
	t.Setenv("KB_APP_SECRET", "")
	b := fakeBrokers(t, healthy)
	_, stderr, err := probeAll(t, "2026-11-30")
	if err == nil || !strings.Contains(err.Error()+stderr, "stage=token_configuration") || !strings.Contains(err.Error()+stderr, "error_class=token_source_unavailable") || !strings.Contains(err.Error()+stderr, "KB_APP_KEY") || !strings.Contains(err.Error()+stderr, "KB_APP_SECRET") {
		t.Fatalf("missing token configuration error = %v, stderr=%q", err, stderr)
	}
	assertNoSecret(t, "missing KB token config", stderr, err.Error())
	if len(b.sent) != 0 {
		t.Fatalf("network requests = %d, want none", len(b.sent))
	}
}

func probeAll(t *testing.T, days string, extra ...string) (string, string, error) {
	t.Helper()
	calendar := filepath.Join(t.TempDir(), "calendar.json")
	if err := os.WriteFile(calendar, []byte("{}"), 0600); err != nil {
		t.Fatal(err)
	}
	started, base := time.Now(), time.Date(2026, 12, 13, 12, 0, 0, 0, kst.Zone)
	now := func() time.Time { return base.Add(time.Since(started)) }
	args := append([]string{"probe", "--calendar", calendar, "--venues", "KRX", "--sources", "KIWOOM,NH,KB",
		"--days", days, "--nh-minute-time-field", "hhmmss",
		"--kiwoom-rate", "1000", "--nh-rate", "1000", "--kb-rate", "1000"}, extra...)
	var stdout, stderr bytes.Buffer
	err := run(t.Context(), args, &stdout, &stderr, now)
	return stdout.String(), stderr.String(), err
}

func assertNoSecret(t *testing.T, where string, texts ...string) {
	t.Helper()
	for _, text := range texts {
		for _, secret := range []string{sentinelKey, sentinelSecret, sentinelToken} {
			if strings.Contains(text, secret) {
				t.Errorf("%s carries %s: %s", where, secret, text)
			}
		}
	}
}

// The command as the operator runs it: app keys in the environment, no cached
// token. One token per broker serves every request, only the pinned token and
// chart routes are reached, and no credential or token is printed.
func TestProbeSelfIssuesOneTokenPerBrokerAndReusesIt(t *testing.T) {
	selfIssueEnv(t)
	b := fakeBrokers(t, healthy)
	stdout, stderr, err := probeAll(t, "2026-11-27,2026-11-30")
	if err != nil {
		t.Fatalf("probe: %v\n%s", err, stdout)
	}
	t.Log("\n" + stdout)
	assertNoSecret(t, "probe output", stdout, stderr)

	for _, target := range []string{kiwoomTokenURL, kbTokenURL, nhTokenURL} {
		if got := b.count(target); got != 1 {
			t.Errorf("%s: %d issuances, want 1", target, got)
		}
	}
	for target, broker := range map[string]string{kiwoomChartURL: "kiwoom", nhChartURL: "nh", kbChartURL: "kb"} {
		want := "Bearer " + sentinelToken + "-" + broker + "-1"
		if got := b.auths(target); !slices.Equal(got, []string{want, want}) {
			t.Errorf("%s: authorization %v, want the one issued token twice", target, got)
		}
	}
	allowed := []string{kiwoomTokenURL, kiwoomChartURL, kbTokenURL, kbChartURL, nhTokenURL, nhChartURL}
	wantBody := map[string]string{
		kiwoomTokenURL: `{"appkey":"SENTINEL-APP-KEY","grant_type":"client_credentials","secretkey":"SENTINEL-APP-SECRET"}`,
		kbTokenURL:     `{"dataBody":{"appKey":"SENTINEL-APP-KEY","appSecret":"SENTINEL-APP-SECRET","grantType":"client_credentials"},"dataHeader":{}}`,
		nhTokenURL: url.Values{"appkey": {sentinelKey}, "appsecretkey": {sentinelSecret},
			"grant_type": {"client_credentials"}, "scope": {"oob"}}.Encode(),
	}
	wantType := map[string]string{
		kiwoomTokenURL: "application/json;charset=UTF-8",
		kbTokenURL:     "application/json",
		nhTokenURL:     "application/x-www-form-urlencoded",
	}
	for _, s := range b.sent {
		if want, token := wantType[s.target]; token && s.contentType != want {
			t.Errorf("%s content type = %s", s.target, s.contentType)
		}
		if !slices.Contains(allowed, s.target) {
			t.Errorf("unexpected destination %s", s.target)
		}
		if want, token := wantBody[s.target]; token && s.body != want {
			t.Errorf("%s body = %s", s.target, s.body)
		}
	}
	lines := strings.Split(strings.TrimSpace(stdout), "\n")
	if len(lines) != 6 {
		t.Fatalf("probe wrote %d lines, want 6", len(lines))
	}
	for _, line := range lines {
		var row probeRow
		if err := json.Unmarshal([]byte(line), &row); err != nil {
			t.Fatal(err)
		}
		if row.Status != "ok" || row.Rows != 2 || row.Calls != 1 || row.Oldest != row.Day || row.Segments["KRX_REGULAR"] != 2 {
			t.Errorf("probe row %+v", row)
		}
	}
}

// A broker that echoes the request, or a transport error that holds it, must
// not surface.
func TestFailedIssuancePrintsNoCredential(t *testing.T) {
	selfIssueEnv(t)
	echo := sentinelKey + " " + sentinelSecret + " " + sentinelToken
	b := fakeBrokers(t, func(target string, _ int, body string) reply {
		switch target {
		case kiwoomTokenURL:
			return reply{body: fmt.Sprintf(`{"return_code":3,"return_msg":%q,"token":%q}`, echo, echo)}
		case kbTokenURL:
			return reply{status: http.StatusUnauthorized, body: echo + body}
		case nhTokenURL:
			return reply{err: errors.New(echo + body)}
		}
		return reply{status: http.StatusTeapot}
	})
	stdout, stderr, err := probeAll(t, "2026-11-30")
	if err == nil {
		t.Fatal("a probe without any token succeeded")
	}
	assertNoSecret(t, "failed probe", stdout, stderr, err.Error())
	for _, s := range b.sent {
		if s.auth != "" {
			t.Errorf("%s was sent with a token after issuance failed", s.target)
		}
	}
	if len(b.sent) != 3 {
		t.Errorf("sent %d requests, want one issuance per broker: %+v", len(b.sent), b.sent)
	}

}

func probeArgs(t *testing.T, extra ...string) (string, string, error) {
	t.Helper()
	calendar := filepath.Join(t.TempDir(), "calendar.json")
	if err := os.WriteFile(calendar, []byte("{}"), 0600); err != nil {
		t.Fatal(err)
	}
	started, base := time.Now(), time.Date(2026, 12, 13, 12, 0, 0, 0, kst.Zone)
	now := func() time.Time { return base.Add(time.Since(started)) }
	var stdout, stderr bytes.Buffer
	err := run(t.Context(), append([]string{"probe", "--calendar", calendar}, extra...), &stdout, &stderr, now)
	return stdout.String(), stderr.String(), err
}

func TestLiveNHProbeUsesThePinnedLiveKRRoute(t *testing.T) {
	selfIssueEnv(t)
	b := fakeBrokers(t, func(target string, n int, body string) reply {
		switch target {
		case nhTokenURL:
			return reply{body: fmt.Sprintf(`{"access_token":"%s-nh-%d","expires_in":"86400"}`, sentinelToken, n)}
		case nhLiveKRChartURL:
			var request struct {
				Input map[string]string `json:"Input_0"`
			}
			if err := json.Unmarshal([]byte(body), &request); err != nil {
				t.Error(err)
			}
			if request.Input["view_main_yn"] != "Y" || request.Input["gubun"] != "5" {
				t.Errorf("live KR input %v", request.Input)
			}
			d := request.Input["edate"]
			row := `{"bsop_date":"%s","hhmmss":"%s00","stck_oprc":"70000","stck_hgpr":"70100","stck_lwpr":"69900","stck_prpr":"70050","vol":"10"}`
			return reply{body: `{"rsp_cd":"00000","Output_1":[` + fmt.Sprintf(row, d, "0900") + "," + fmt.Sprintf(row, d, "0901") + "]}"}
		}
		return reply{status: http.StatusNotFound}
	})
	stdout, stderr, err := probeArgs(t, "--venues", "KRX", "--sources", "NH", "--days", "2026-11-30",
		"--nh-live", "--nh-minute-time-field", "hhmmss", "--nh-rate", "1000")
	if err != nil {
		t.Fatalf("probe: %v\n%s%s", err, stdout, stderr)
	}
	assertNoSecret(t, "live NH probe", stdout, stderr)
	if b.count(nhLiveKRChartURL) != 1 || b.count(nhChartURL) != 0 || b.count(nhTokenURL) != 1 {
		t.Fatalf("live KR=%d mock=%d token=%d", b.count(nhLiveKRChartURL), b.count(nhChartURL), b.count(nhTokenURL))
	}
	if !strings.Contains(stdout, `"status":"ok"`) {
		t.Fatalf("probe output %s", stdout)
	}
}

func TestLiveNHProbeUsesThePinnedLiveUSRoute(t *testing.T) {
	selfIssueEnv(t)
	b := fakeBrokers(t, func(target string, n int, body string) reply {
		switch target {
		case nhTokenURL:
			return reply{body: fmt.Sprintf(`{"access_token":"%s-nh-%d","expires_in":"86400"}`, sentinelToken, n)}
		case nhLiveUSChartURL:
			var request struct {
				Input map[string]string `json:"Input_0"`
			}
			if err := json.Unmarshal([]byte(body), &request); err != nil {
				t.Error(err)
			}
			if request.Input["gubun"] != "2" || request.Input["xtick"] != "0001" || request.Input["market_cls"] != "1" {
				t.Errorf("live US input %v", request.Input)
			}
			d := request.Input["end_dt"]
			row := `{"trade_date":"%s","trade_time":"%s00","open_prc":"100","high":"101","low":"99","close_prc":"100.5","movolume":"10"}`
			return reply{body: `{"rsp_cd":"00000","Output_1":[` + fmt.Sprintf(row, d, "093000") + "," + fmt.Sprintf(row, d, "093100") + "]}"}
		}
		return reply{status: http.StatusNotFound}
	})
	stdout, stderr, err := probeArgs(t, "--market", "us", "--sources", "NH", "--days", "2026-11-30",
		"--nh-live", "--nh-minute-time-field", "trade_time", "--nh-rate", "1000")
	if err != nil {
		t.Fatalf("probe: %v\n%s%s", err, stdout, stderr)
	}
	assertNoSecret(t, "live NH US probe", stdout, stderr)
	if b.count(nhLiveUSChartURL) != 1 || b.count(nhLiveKRChartURL) != 0 || b.count(nhChartURL) != 0 || b.count(nhTokenURL) != 1 {
		t.Fatalf("live US=%d live KR=%d mock=%d token=%d", b.count(nhLiveUSChartURL), b.count(nhLiveKRChartURL), b.count(nhChartURL), b.count(nhTokenURL))
	}
	if !strings.Contains(stdout, `"status":"ok"`) || !strings.Contains(stdout, `"US_REGULAR":2`) {
		t.Fatalf("probe output %s", stdout)
	}
}

func TestLiveNHProbeValidatesTheTimeFieldBeforeAnyTokenOrRequest(t *testing.T) {
	selfIssueEnv(t)
	b := fakeBrokers(t, func(string, int, string) reply { return reply{status: http.StatusTeapot} })
	_, _, err := probeArgs(t, "--market", "us", "--sources", "NH", "--days", "2026-11-30", "--nh-live")
	if err == nil || !strings.Contains(err.Error(), "NH US requires") {
		t.Fatalf("err %v", err)
	}
	if len(b.sent) != 0 {
		t.Fatalf("sent %+v after the validation refusal", b.sent)
	}
}
