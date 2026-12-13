package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/mgh3326/fillwire/internal/kst"
	"github.com/mgh3326/fillwire/internal/marketminute"
	"github.com/mgh3326/fillwire/internal/sourcepool"
	"github.com/mgh3326/fillwire/internal/sourcepool/kbchart"
	"github.com/mgh3326/fillwire/internal/sourcepool/kiwoomchart"
	"github.com/mgh3326/fillwire/internal/sourcepool/nhchart"
)

// The sentinels stand for credentials: none may reach an error or an output.
const (
	sentinelKey    = "SENTINEL-APP-KEY"
	sentinelSecret = "SENTINEL-APP-SECRET"
	sentinelToken  = "SENTINEL-TOKEN"
)

const (
	kiwoomTokenURL = "POST https://api.kiwoom.com/oauth2/token"
	kiwoomChartURL = "POST https://api.kiwoom.com/api/dostk/chart"
	kbTokenURL     = "POST https://developer.kbsec.com:32484/oauth2/token"
	kbChartURL     = "POST https://developer.kbsec.com:32484/api/v1/ivs11560"
	nhTokenURL     = "POST https://api.nhplug.com:8443/oauth2/token"
	nhChartURL     = "POST " + nhchart.MockURL + nhchart.PeriodPath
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
		return reply{body: fmt.Sprintf(`{"access_token":"%s-kb-%d","token_type":"Bearer","expires_in":86400}`, sentinelToken, n)}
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
	for _, name := range []string{"KIS", "KIWOOM", "NH", "KB", "TOSS"} {
		t.Setenv(name+"_TOKEN_CACHE_KEY", "")
		t.Setenv(name+"_ACCESS_TOKEN", "")
	}
	for _, prefix := range []string{"KIWOOM", "NHPLUG", "KB"} {
		t.Setenv(prefix+"_APP_KEY", sentinelKey)
		t.Setenv(prefix+"_APP_SECRET", sentinelSecret)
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
		kbTokenURL:     `{"appKey":"SENTINEL-APP-KEY","appSecret":"SENTINEL-APP-SECRET","grantType":"client_credentials"}`,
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

	for _, name := range []string{"KIWOOM", "NH", "KB"} {
		token, err := selfIssued(name, time.Now)
		if err != nil {
			t.Fatal(err)
		}
		value, err := token.Token(t.Context())
		if value != "" || !errors.Is(err, marketminute.ErrTokenUnavailable) {
			t.Fatalf("%s: %q, %v", name, value, err)
		}
		assertNoSecret(t, name+" error", err.Error())
	}
}

// Each chart adapter reports a refused token in its own way; each must end up
// with a newly issued one.
func TestRefusedTokenIsReissuedByEachChartAdapter(t *testing.T) {
	selfIssueEnv(t)
	b := fakeBrokers(t, func(target string, n int, body string) reply {
		if n == 1 {
			switch target {
			case kiwoomChartURL:
				return reply{body: `{"return_code":8005,"return_msg":"token"}`}
			case kbChartURL, nhChartURL:
				return reply{status: http.StatusUnauthorized}
			}
		}
		return healthy(target, n, body)
	})
	calendar, err := marketminute.LoadCalendar([]byte(`{}`))
	if err != nil {
		t.Fatal(err)
	}
	clock := func() time.Time { return time.Date(2026, 12, 13, 12, 0, 0, 0, kst.Zone) }
	tokens := map[string]*pacedToken{}
	for _, name := range []string{"KIWOOM", "NH", "KB"} {
		token, err := selfIssued(name, clock)
		if err != nil {
			t.Fatal(err)
		}
		paced := token.(*pacedToken)
		paced.wait = func(context.Context, time.Duration) error { return nil }
		tokens[name] = paced
	}
	sources := map[string]sourcepool.Source{
		"kiwoom": &kiwoomchart.Source{Enabled: true, Tokens: tokens["KIWOOM"], Calendar: calendar, Clock: clock},
		"nh":     &nhchart.Source{Enabled: true, Tokens: tokens["NH"], Calendar: calendar, Clock: clock, MinuteTimeField: "hhmmss"},
		"kb":     &kbchart.Source{Enabled: true, Tokens: tokens["KB"], Calendar: calendar, Clock: clock},
	}
	from := time.Date(2026, 11, 30, 0, 0, 0, 0, kst.Zone)
	for name, source := range sources {
		result := source.Fetch(t.Context(), sourcepool.Item{Symbol: "005930", Venue: "KRX", Class: "kospi",
			Pool: sourcepool.PoolKRXRegular, From: from, To: from.AddDate(0, 0, 1)})
		if result.Err != nil {
			t.Fatalf("%s: %v", name, result.Err)
		}
	}
	for chart, broker := range map[string]string{kiwoomChartURL: "kiwoom", nhChartURL: "nh", kbChartURL: "kb"} {
		prefix := "Bearer " + sentinelToken + "-" + broker + "-"
		if got := b.auths(chart); !slices.Equal(got, []string{prefix + "1", prefix + "2"}) {
			t.Errorf("%s: authorization %v", chart, got)
		}
	}
}

func TestIssuedTokenIsReusedUntilItsExpiry(t *testing.T) {
	now := time.Date(2026, 12, 13, 12, 0, 0, 0, kst.Zone)
	for name, c := range map[string]struct {
		target string
		source func() (*issued, error)
		answer string
	}{
		"kiwoom": {kiwoomTokenURL, func() (*issued, error) {
			return newIssued(kiwoomTokenTarget, jsonType, nil, parseKiwoomToken, func() time.Time { return now })
		}, `{"token":"t%d","expires_dt":"20261213130000","return_code":0}`},
		"kb": {kbTokenURL, func() (*issued, error) {
			return newIssued(kbTokenTarget, jsonType, nil, parseKBToken, func() time.Time { return now })
		}, `{"access_token":"t%d","expires_in":3600}`},
	} {
		now = time.Date(2026, 12, 13, 12, 0, 0, 0, kst.Zone)
		b := fakeBrokers(t, func(_ string, n int, _ string) reply {
			if n == 1 {
				return reply{body: fmt.Sprintf(c.answer, n)}
			}
			// The later answers expire an hour after the second issuance.
			return reply{body: strings.Replace(fmt.Sprintf(c.answer, n), "20261213130000", "20261213140000", 1)}
		})
		source, err := c.source()
		if err != nil {
			t.Fatal(err)
		}
		get := func(want string, issuances int) {
			t.Helper()
			token, err := source.Token(t.Context())
			if err != nil || token != want || b.count(c.target) != issuances {
				t.Fatalf("%s at %s: %q, %d issuances, %v", name, now.Format(time.TimeOnly), token, b.count(c.target), err)
			}
		}
		get("t1", 1)
		now = now.Add(time.Hour - tokenLeeway - time.Second)
		get("t1", 1)
		now = now.Add(time.Second)
		get("t2", 2)
		get("t2", 2)
	}
}

func TestUnusableTokenAnswersAreRefused(t *testing.T) {
	now := time.Date(2026, 12, 13, 12, 0, 0, 0, kst.Zone)
	for name, c := range map[string]struct {
		parse  func([]byte, time.Time) (string, time.Time, bool)
		answer reply
	}{
		"kiwoom return code": {parseKiwoomToken, reply{body: `{"token":"t","expires_dt":"20301231235959","return_code":3}`}},
		"kiwoom expired":     {parseKiwoomToken, reply{body: `{"token":"t","expires_dt":"20261213115959","return_code":0}`}},
		"kiwoom no expiry":   {parseKiwoomToken, reply{body: `{"token":"t","return_code":0}`}},
		"kb no expiry":       {parseKBToken, reply{body: `{"access_token":"t"}`}},
		"kb empty token":     {parseKBToken, reply{body: `{"access_token":" ","expires_in":3600}`}},
		"kb header break":    {parseKBToken, reply{body: `{"access_token":"a\r\nb","expires_in":3600}`}},
		"kb server error":    {parseKBToken, reply{status: 500, body: `{"access_token":"t","expires_in":3600}`}},
	} {
		fakeBrokers(t, func(string, int, string) reply { return c.answer })
		source, err := newIssued(kbTokenTarget, jsonType, nil, c.parse, func() time.Time { return now })
		if err != nil {
			t.Fatal(err)
		}
		if token, err := source.Token(t.Context()); token != "" || err == nil {
			t.Errorf("%s: accepted %q", name, token)
		}
	}
}

// Token routes are pinned like the chart routes: nothing else on a host that
// also serves orders, and no redirect.
func TestTokenTargetsRefuseEverythingElse(t *testing.T) {
	for _, target := range []struct {
		name  string
		check func(string, *url.URL) error
		host  string
	}{{"kiwoom", kiwoomTokenTarget.Check, "api.kiwoom.com"}, {"kb", kbTokenTarget.Check, "developer.kbsec.com:32484"}} {
		allowed, _ := url.Parse("https://" + target.host + "/oauth2/token")
		if err := target.check(http.MethodPost, allowed); err != nil {
			t.Fatalf("%s token route refused: %v", target.name, err)
		}
		for _, raw := range []string{
			"http://" + target.host + "/oauth2/token",
			"https://mockapi.kiwoom.com/oauth2/token",
			"https://" + target.host + "/oauth2/revoke",
			"https://" + target.host + "/api/dostk/ordr",
			"https://" + target.host + "/api/dostk/acnt",
			"https://" + target.host + "/oauth2/token?x=1",
		} {
			u, err := url.Parse(raw)
			if err != nil {
				t.Fatal(err)
			}
			if target.check(http.MethodPost, u) == nil {
				t.Errorf("%s: %s passed", target.name, raw)
			}
		}
	}
	b := fakeBrokers(t, func(string, int, string) reply {
		return reply{status: http.StatusTemporaryRedirect, header: http.Header{"Location": {"https://api.kiwoom.com/api/dostk/ordr"}}}
	})
	source, err := newIssued(kiwoomTokenTarget, jsonType, nil, parseKiwoomToken, time.Now)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := source.Token(t.Context()); err == nil || len(b.sent) != 1 {
		t.Fatalf("redirected issuance: %v after %d requests", err, len(b.sent))
	}
}

type scripted struct {
	tokens      []string
	fail        bool
	calls       int
	invalidated []string
}

func (s *scripted) Token(context.Context) (string, error) {
	s.calls++
	if s.fail {
		return "", errors.New("refused")
	}
	return s.tokens[0], nil
}

func (s *scripted) Invalidate(token string) { s.invalidated = append(s.invalidated, token) }

func TestReissueIsPaced(t *testing.T) {
	now := time.Date(2026, 12, 13, 12, 0, 0, 0, time.UTC)
	var waits []time.Duration
	source := &scripted{tokens: []string{"a"}, fail: true}
	paced := &pacedToken{source: source, now: func() time.Time { return now },
		wait: func(_ context.Context, d time.Duration) error {
			waits = append(waits, d)
			now = now.Add(d)
			return nil
		}}
	get := func(want ...time.Duration) {
		t.Helper()
		waits = nil
		_, _ = paced.Token(t.Context())
		if !slices.Equal(waits, want) {
			t.Fatalf("waited %v, want %v", waits, want)
		}
	}
	get() // the first issuance never waits
	now = now.Add(10 * time.Second)
	get(50 * time.Second) // after a failure
	source.fail = false
	get(issueInterval)
	get() // reuse

	paced.Reject(t.Context(), "other")
	get()
	if len(source.invalidated) != 0 {
		t.Fatalf("invalidated %v for a token it does not hold", source.invalidated)
	}
	paced.Reject(t.Context(), "a")
	get(issueInterval) // a token refused right after issuance
	paced.Invalidate("a")
	get(issueInterval) // the broker answered the same token again
	now = now.Add(2 * issueInterval)
	source.tokens = []string{"b"}
	paced.Invalidate("a")
	get() // an older token refused is reissued at once
	if !slices.Equal(source.invalidated, []string{"a", "a", "a"}) {
		t.Fatalf("invalidated %v", source.invalidated)
	}

	paced.Invalidate("b")
	paced.wait = waitFor
	cancelled, cancel := context.WithCancel(t.Context())
	cancel()
	calls := source.calls
	if _, err := paced.Token(cancelled); !errors.Is(err, context.Canceled) || source.calls != calls {
		t.Fatalf("a cancelled wait issued: %v", err)
	}
}

// fakeRedis answers GET from values and nothing else.
func fakeRedis(t *testing.T, values map[string]string) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { listener.Close() })
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			reader := bufio.NewReader(conn)
			var words []string
			header, err := reader.ReadString('\n')
			count, _ := strconv.Atoi(strings.TrimSpace(strings.TrimPrefix(header, "*")))
			for range count * 2 {
				var line string
				line, err = reader.ReadString('\n')
				if !strings.HasPrefix(line, "$") {
					words = append(words, strings.TrimSpace(line))
				}
			}
			if err == nil && len(words) == 2 && words[0] == "GET" {
				if value, ok := values[words[1]]; ok {
					fmt.Fprintf(conn, "$%d\r\n%s\r\n", len(value), value)
				} else {
					io.WriteString(conn, "$-1\r\n")
				}
			}
			conn.Close()
		}
	}()
	return "redis://" + listener.Addr().String()
}

// A managed token always wins, and a configured cache key never falls through
// to issuance, even with app keys present.
func TestCachedTokenComesBeforeSelfIssue(t *testing.T) {
	cachedValue := fmt.Sprintf(`{"access_token":"cached-token","expires_at":%d}`, time.Now().Add(time.Hour).Unix())
	redisURL := fakeRedis(t, map[string]string{"owner:key": cachedValue})
	b := fakeBrokers(t, healthy)
	open := func(name string) (brokerToken, error) {
		t.Helper()
		client, err := redisFromEnv()
		if err != nil {
			t.Fatal(err)
		}
		return tokenFor(name, client, time.Now)
	}
	for _, name := range []string{"KIWOOM", "NH", "KB"} {
		selfIssueEnv(t)
		t.Setenv(name+"_TOKEN_CACHE_KEY", "owner:key")
		if _, err := open(name); err == nil || !strings.Contains(err.Error(), "BACKFILL_TOKEN_REDIS_URL") {
			t.Errorf("%s: cache key without Redis: %v", name, err)
		}

		t.Setenv("BACKFILL_TOKEN_REDIS_URL", redisURL)
		token, err := open(name)
		if err != nil {
			t.Fatal(err)
		}
		if value, err := token.Token(t.Context()); value != "cached-token" || err != nil {
			t.Errorf("%s: cache hit %q, %v", name, value, err)
		}
		token.Reject(t.Context(), "cached-token")
		token.Invalidate("cached-token")
		if value, _ := token.Token(t.Context()); value != "cached-token" {
			t.Errorf("%s: a refused shared token was replaced", name)
		}

		t.Setenv(name+"_TOKEN_CACHE_KEY", "absent:key")
		token, err = open(name)
		if err != nil {
			t.Fatal(err)
		}
		if value, err := token.Token(t.Context()); value != "" || !errors.Is(err, marketminute.ErrTokenUnavailable) {
			t.Errorf("%s: cache miss %q, %v", name, value, err)
		}

		selfIssueEnv(t)
		t.Setenv(name+"_ACCESS_TOKEN", "given-token")
		token, err = open(name)
		if err != nil {
			t.Fatal(err)
		}
		if value, err := token.Token(t.Context()); value != "given-token" || err != nil {
			t.Errorf("%s: env token %q, %v", name, value, err)
		}
	}
	for _, name := range []string{"KIS", "TOSS"} {
		selfIssueEnv(t)
		for _, suffix := range []string{"_APP_KEY", "_APP_SECRET"} {
			t.Setenv(name+suffix, sentinelSecret)
		}
		if _, err := open(name); err == nil || !strings.Contains(err.Error(), "cached access token is not configured") {
			t.Errorf("%s self-issued: %v", name, err)
		}
	}
	selfIssueEnv(t)
	t.Setenv("BACKFILL_TOKEN_REDIS_URL", "redis://203.0.113.1:6379")
	if _, err := redisFromEnv(); err == nil {
		t.Error("accepted a plaintext Redis URL to another host")
	}
	selfIssueEnv(t)
	t.Setenv("KB_APP_SECRET", "")
	if _, err := open("KB"); err == nil || !strings.Contains(err.Error(), "KB_APP_SECRET") {
		t.Errorf("missing app secret: %v", err)
	}
	if len(b.sent) != 0 {
		t.Errorf("a managed or missing token reached a broker: %+v", b.sent)
	}
}
