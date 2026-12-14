package alpacachart

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/mgh3326/fillwire/internal/marketminute"
	"github.com/mgh3326/fillwire/internal/sourcepool"
	"github.com/mgh3326/fillwire/internal/sourcepool/guard"
)

const (
	testKey    = "paper-key-id-fixture"
	testSecret = "paper-secret-fixture"
)

type roundTrip func(*http.Request) (*http.Response, error)

func (f roundTrip) RoundTrip(request *http.Request) (*http.Response, error) { return f(request) }

func calendar(t *testing.T) *marketminute.Calendar {
	t.Helper()
	c, err := marketminute.LoadCalendar([]byte(`{}`))
	if err != nil {
		t.Fatal(err)
	}
	return c
}

// reply is one canned answer; the fake server records every request.
type reply struct {
	status int
	header http.Header
	body   string
}

type fakeServer struct {
	replies  []reply
	requests []*http.Request
	queries  []url.Values
}

func (f *fakeServer) transport() http.RoundTripper {
	return roundTrip(func(request *http.Request) (*http.Response, error) {
		f.requests = append(f.requests, request)
		f.queries = append(f.queries, request.URL.Query())
		if len(f.replies) == 0 {
			return &http.Response{StatusCode: 500, Body: io.NopCloser(strings.NewReader("")), Request: request}, nil
		}
		next := f.replies[0]
		f.replies = f.replies[1:]
		header := next.header
		if header == nil {
			header = http.Header{}
		}
		return &http.Response{StatusCode: next.status, Header: header, Body: io.NopCloser(bytes.NewBufferString(next.body)), Request: request}, nil
	})
}

// newSource builds an enabled source whose clock returns now and whose HTTP
// client is the fake server.
func newSource(t *testing.T, server *fakeServer, now time.Time) *Source {
	t.Helper()
	source, err := New(Source{Enabled: true, KeyID: testKey, Secret: testSecret, Calendar: calendar(t),
		Clock: func() time.Time { return now }, HTTP: &http.Client{Transport: server.transport()}},
		sourcepool.PoolUSRegular, sourcepool.PoolUSPre, sourcepool.PoolUSPost)
	if err != nil {
		t.Fatal(err)
	}
	return source
}

// The probed shape: two minutes of MSFT SIP bars, RFC 3339 starts.
const specPage = `{"bars":[` +
	`{"t":"2026-12-11T14:30:00Z","o":421.10,"h":421.80,"l":420.95,"c":421.50,"v":15320,"n":211,"vw":421.37},` +
	`{"t":"2026-12-11T14:31:00Z","o":421.50,"h":422.00,"l":421.40,"c":421.90,"v":9120,"n":140,"vw":421.71}` +
	`],"symbol":"MSFT","next_page_token":null}`

func msftItem(from, to time.Time) sourcepool.Item {
	return sourcepool.Item{Pool: sourcepool.PoolUSRegular, Symbol: "MSFT", Venue: "NASD", From: from, To: to}
}

func TestNewRefusesPoolsOutsideTheUSStockPools(t *testing.T) {
	for _, pool := range []sourcepool.Pool{sourcepool.PoolKRXRegular, sourcepool.PoolNXT, sourcepool.PoolUSDay} {
		if _, err := New(Source{}, pool); !errors.Is(err, ErrPool) {
			t.Errorf("New(%s) err = %v, want ErrPool", pool, err)
		}
	}
	source, err := New(Source{}, sourcepool.PoolUSRegular, sourcepool.PoolUSPre, sourcepool.PoolUSPost)
	if err != nil {
		t.Fatal(err)
	}
	if got := source.Pools(); len(got) != 3 || source.Name() != sourcepool.SourceAlpaca {
		t.Fatalf("pools %v name %s", got, source.Name())
	}
}

func TestFetchParsesTheProbedBarShapeWithStartLabelsAndPinnedRequest(t *testing.T) {
	server := &fakeServer{replies: []reply{{status: 200, body: specPage}}}
	now := time.Date(2026, 12, 11, 21, 0, 0, 0, time.UTC)
	source := newSource(t, server, now)
	from, to := time.Date(2026, 12, 11, 14, 30, 0, 0, time.UTC), time.Date(2026, 12, 11, 14, 32, 0, 0, time.UTC)
	result := source.Fetch(context.Background(), msftItem(from, to))
	if result.Err != nil || result.Incomplete {
		t.Fatalf("result %+v", result)
	}
	if len(result.Bars) != 2 {
		t.Fatalf("bars %d, want 2", len(result.Bars))
	}
	first := result.Bars[0]
	if !first.TimeUTC.Equal(from) || first.Open != "421.10" || first.High != "421.80" || first.Low != "420.95" ||
		first.Close != "421.50" || first.Volume != "15320" || first.Source != sourcepool.SourceAlpaca || first.Venue != "NASD" {
		t.Fatalf("first bar %+v", first)
	}
	if first.SessionSegment != marketminute.SegmentUSRegular {
		t.Fatalf("segment %q", first.SessionSegment)
	}
	request := server.requests[0]
	if request.URL.Scheme != "https" || request.URL.Host != Host || request.URL.Path != "/v2/stocks/MSFT/bars" || request.Method != http.MethodGet {
		t.Fatalf("request %s %s", request.Method, request.URL)
	}
	if request.Header.Get(keyHeader) != testKey || request.Header.Get(secretHdr) != testSecret {
		t.Fatal("credential headers missing")
	}
	query := server.queries[0]
	if query.Get("feed") != "sip" || query.Get("adjustment") != "raw" || query.Get("timeframe") != "1Min" ||
		query.Get("start") != "2026-12-11T14:30:00Z" || query.Get("end") != "2026-12-11T14:32:00Z" || query.Get("page_token") != "" {
		t.Fatalf("query %v", query)
	}
}

func TestFetchFollowsNextPageTokenUntilTheTokenIsNull(t *testing.T) {
	first := `{"bars":[{"t":"2026-12-11T14:30:00Z","o":1,"h":1,"l":1,"c":1,"v":1}],"next_page_token":"tok-2"}`
	second := `{"bars":[{"t":"2026-12-11T14:31:00Z","o":2,"h":2,"l":2,"c":2,"v":2}],"next_page_token":null}`
	server := &fakeServer{replies: []reply{{status: 200, body: first}, {status: 200, body: second}}}
	source := newSource(t, server, time.Date(2026, 12, 11, 21, 0, 0, 0, time.UTC))
	result := source.Fetch(context.Background(), msftItem(time.Date(2026, 12, 11, 14, 30, 0, 0, time.UTC), time.Date(2026, 12, 11, 14, 32, 0, 0, time.UTC)))
	if result.Err != nil || result.Incomplete || len(result.Bars) != 2 {
		t.Fatalf("result %+v", result)
	}
	if len(server.queries) != 2 || server.queries[1].Get("page_token") != "tok-2" {
		t.Fatalf("second request query %v", server.queries)
	}
	if !result.Bars[0].TimeUTC.Before(result.Bars[1].TimeUTC) {
		t.Fatal("bars not oldest first")
	}
}

func TestFetchMarksIncompleteWhenThePageLimitStopsWithATokenLeft(t *testing.T) {
	page := `{"bars":[{"t":"2026-12-11T14:30:00Z","o":1,"h":1,"l":1,"c":1,"v":1}],"next_page_token":"more"}`
	server := &fakeServer{replies: []reply{{status: 200, body: page}, {status: 200, body: page}}}
	source := newSource(t, server, time.Date(2026, 12, 11, 21, 0, 0, 0, time.UTC))
	source.MaxPages = 2
	result := source.Fetch(context.Background(), msftItem(time.Date(2026, 12, 11, 14, 30, 0, 0, time.UTC), time.Date(2026, 12, 11, 14, 32, 0, 0, time.UTC)))
	if !result.Incomplete || result.Err != nil || len(server.requests) != 2 {
		t.Fatalf("result %+v, requests %d", result, len(server.requests))
	}
}

// TestFetchNeverReturnsABarThatEndedLessThan15MinutesBeforeTheRequest covers
// both the request window (end clamped to now-15m) and the built bars.
func TestFetchNeverReturnsABarThatEndedLessThan15MinutesBeforeTheRequest(t *testing.T) {
	now := time.Date(2026, 12, 11, 15, 0, 0, 0, time.UTC)
	cut := now.Add(-SafetyDelay) // 14:45
	// The fake ignores end and serves bars right up to now, so only the
	// client-side cut can keep the too-new bars out.
	server := &fakeServer{replies: []reply{{status: 200, body: `{"bars":[` +
		`{"t":"2026-12-11T14:43:00Z","o":1,"h":1,"l":1,"c":1,"v":1},` +
		`{"t":"2026-12-11T14:44:00Z","o":2,"h":2,"l":2,"c":2,"v":2},` +
		`{"t":"2026-12-11T14:45:00Z","o":3,"h":3,"l":3,"c":3,"v":3},` +
		`{"t":"2026-12-11T14:50:00Z","o":4,"h":4,"l":4,"c":4,"v":4},` +
		`{"t":"2026-12-11T14:59:00Z","o":5,"h":5,"l":5,"c":5,"v":5}` +
		`],"next_page_token":null}`}}}
	source := newSource(t, server, now)
	result := source.Fetch(context.Background(), msftItem(time.Date(2026, 12, 11, 14, 30, 0, 0, time.UTC), time.Date(2026, 12, 11, 15, 0, 0, 0, time.UTC)))
	if result.Err != nil {
		t.Fatal(result.Err)
	}
	if got := server.queries[0].Get("end"); got != cut.Format(time.RFC3339) {
		t.Fatalf("request end %s, want %s", got, cut.Format(time.RFC3339))
	}
	if len(result.Bars) == 0 {
		t.Fatal("no bars returned; the settled bars before the cut must come back")
	}
	for _, bar := range result.Bars {
		if bar.TimeUTC.Add(time.Minute).After(cut) {
			t.Fatalf("bar %s ends after the 15-minute cut %s", bar.TimeUTC, cut)
		}
	}
	// 14:44 ends at 14:45, which the closed-minute settle rule keeps out.
	for _, bar := range result.Bars {
		if bar.TimeUTC.Equal(time.Date(2026, 12, 11, 14, 44, 0, 0, time.UTC)) {
			t.Fatal("the bar ending exactly at the cut is inside the settle margin and must be dropped")
		}
	}
}

func TestFetchSendsNothingWhenTheWholeWindowIsInsideTheCut(t *testing.T) {
	server := &fakeServer{}
	now := time.Date(2026, 12, 11, 15, 0, 0, 0, time.UTC)
	source := newSource(t, server, now)
	result := source.Fetch(context.Background(), msftItem(time.Date(2026, 12, 11, 14, 50, 0, 0, time.UTC), time.Date(2026, 12, 11, 15, 0, 0, 0, time.UTC)))
	if result.Err != nil || len(result.Bars) != 0 || len(server.requests) != 0 {
		t.Fatalf("result %+v, requests %d", result, len(server.requests))
	}
}

func TestRedirectIsRefusedAndNeverFollowed(t *testing.T) {
	header := http.Header{"Location": {"https://evil.example/v2/stocks/MSFT/bars"}}
	server := &fakeServer{replies: []reply{{status: 302, header: header}}}
	source := newSource(t, server, time.Date(2026, 12, 11, 21, 0, 0, 0, time.UTC))
	result := source.Fetch(context.Background(), msftItem(time.Date(2026, 12, 11, 14, 30, 0, 0, time.UTC), time.Date(2026, 12, 11, 14, 32, 0, 0, time.UTC)))
	if !errors.Is(result.Err, guard.ErrRefused) || !result.Local || len(result.Bars) != 0 {
		t.Fatalf("result %+v", result)
	}
	if len(server.requests) != 1 {
		t.Fatalf("requests %d: a redirect must not be followed", len(server.requests))
	}
}

func TestSymbolThatWouldChangeThePathSendsNoRequest(t *testing.T) {
	for _, symbol := range []string{"MSFT/../x", "MSFT?x=1", "%2e%2e", "", "1ABC", "A B"} {
		server := &fakeServer{}
		source := newSource(t, server, time.Date(2026, 12, 11, 21, 0, 0, 0, time.UTC))
		item := msftItem(time.Date(2026, 12, 11, 14, 30, 0, 0, time.UTC), time.Date(2026, 12, 11, 14, 32, 0, 0, time.UTC))
		item.Symbol = symbol
		if result := source.Fetch(context.Background(), item); !errors.Is(result.Err, ErrSymbol) || len(server.requests) != 0 {
			t.Errorf("symbol %q: err %v, requests %d", symbol, result.Err, len(server.requests))
		}
	}
}

func TestCredentialsAreRequiredAndNeverEchoed(t *testing.T) {
	server := &fakeServer{replies: []reply{{status: 401}}}
	source := newSource(t, server, time.Date(2026, 12, 11, 21, 0, 0, 0, time.UTC))
	source.Secret = ""
	item := msftItem(time.Date(2026, 12, 11, 14, 30, 0, 0, time.UTC), time.Date(2026, 12, 11, 14, 32, 0, 0, time.UTC))
	if result := source.Fetch(context.Background(), item); !errors.Is(result.Err, ErrCredentials) || len(server.requests) != 0 {
		t.Fatalf("missing secret: %+v", result)
	}
	source.Secret = testSecret + "\r\nX-Injected: 1"
	if result := source.Fetch(context.Background(), item); !errors.Is(result.Err, ErrCredentials) || len(server.requests) != 0 {
		t.Fatalf("CRLF secret: %+v", result)
	}
	source.Secret = testSecret
	result := source.Fetch(context.Background(), item)
	if !errors.Is(result.Err, ErrCredentials) || !result.Local {
		t.Fatalf("401 answer: %+v", result)
	}
	if strings.Contains(result.Err.Error(), testSecret) || strings.Contains(result.Err.Error(), testKey) {
		t.Fatal("an error carries a credential")
	}
}

func TestDisabledSourceSendsNothing(t *testing.T) {
	server := &fakeServer{}
	source := newSource(t, server, time.Date(2026, 12, 11, 21, 0, 0, 0, time.UTC))
	source.Enabled = false
	item := msftItem(time.Date(2026, 12, 11, 14, 30, 0, 0, time.UTC), time.Date(2026, 12, 11, 14, 32, 0, 0, time.UTC))
	if result := source.Fetch(context.Background(), item); !errors.Is(result.Err, ErrDisabled) || len(server.requests) != 0 {
		t.Fatalf("result %+v", result)
	}
}

func TestMalformedBarTimeIsRefused(t *testing.T) {
	server := &fakeServer{replies: []reply{{status: 200, body: `{"bars":[{"t":"2026-12-11T14:30:30Z","o":1,"h":1,"l":1,"c":1,"v":1}]}`}}}
	source := newSource(t, server, time.Date(2026, 12, 11, 21, 0, 0, 0, time.UTC))
	result := source.Fetch(context.Background(), msftItem(time.Date(2026, 12, 11, 14, 30, 0, 0, time.UTC), time.Date(2026, 12, 11, 14, 32, 0, 0, time.UTC)))
	if !errors.Is(result.Err, sourcepool.ErrMalformed) {
		t.Fatalf("result %+v", result)
	}
}

func TestRateLimitIsReportedWithItsRetryAfter(t *testing.T) {
	header := http.Header{"Retry-After": {"7"}}
	server := &fakeServer{replies: []reply{{status: 429, header: header}}}
	source := newSource(t, server, time.Date(2026, 12, 11, 21, 0, 0, 0, time.UTC))
	result := source.Fetch(context.Background(), msftItem(time.Date(2026, 12, 11, 14, 30, 0, 0, time.UTC), time.Date(2026, 12, 11, 14, 32, 0, 0, time.UTC)))
	if !errors.Is(result.Err, ErrRateLimited) || !result.RateLimited || result.RetryAfter != 7*time.Second {
		t.Fatalf("result %+v", result)
	}
}

// A pre-market bar in a us_pre item keeps the US_PRE segment the adapter
// labels; the runner, not this adapter, drops bars outside the pool
// (sourcepool runner, AcceptsSegment).
func TestFetchLabelsPreMarketBarsWithTheirOwnSegment(t *testing.T) {
	server := &fakeServer{replies: []reply{{status: 200, body: `{"bars":[{"t":"2026-12-11T13:00:00Z","o":1,"h":1,"l":1,"c":1,"v":1}],"next_page_token":null}`}}}
	source := newSource(t, server, time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC))
	item := sourcepool.Item{Pool: sourcepool.PoolUSPre, Symbol: "MSFT", Venue: "NASD",
		From: time.Date(2026, 12, 11, 9, 0, 0, 0, time.UTC), To: time.Date(2026, 12, 11, 14, 30, 0, 0, time.UTC)}
	result := source.Fetch(context.Background(), item)
	if result.Err != nil || len(result.Bars) != 1 {
		t.Fatalf("result %+v", result)
	}
	if got := result.Bars[0].SessionSegment; got != marketminute.SegmentUSPre {
		t.Fatalf("segment %q, want %q", got, marketminute.SegmentUSPre)
	}
}

// An empty settled window sends nothing and reports Local, so the budget
// records no broker outcome for a request that never happened.
func TestEmptySettledWindowIsLocalAndSendsNothing(t *testing.T) {
	server := &fakeServer{}
	source := newSource(t, server, time.Date(2026, 12, 11, 15, 0, 0, 0, time.UTC))
	result := source.Fetch(context.Background(), msftItem(time.Date(2026, 12, 11, 14, 50, 0, 0, time.UTC), time.Date(2026, 12, 11, 15, 0, 0, 0, time.UTC)))
	if result.Err != nil || !result.Local || len(server.requests) != 0 {
		t.Fatalf("result %+v, requests %d", result, len(server.requests))
	}
}
