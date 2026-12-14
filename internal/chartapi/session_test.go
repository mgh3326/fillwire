package chartapi

import (
	"context"
	"errors"
	"net/http"
	"sync"
	"testing"
	"time"
)

// seriesFetcher records the series each fetch was asked for.
type seriesFetcher struct {
	mu     sync.Mutex
	series []Series
}

func (f *seriesFetcher) Source() string { return "fake" }

func (f *seriesFetcher) Fetch(_ context.Context, s Series, _ Range) (Fetched, error) {
	f.mu.Lock()
	f.series = append(f.series, s)
	f.mu.Unlock()
	return Fetched{AsOf: minute(10)}, nil
}

func (f *seriesFetcher) asked() []Series {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]Series(nil), f.series...)
}

func usAdapter(f Fetcher, session string) Adapter {
	a := testAdapter(f)
	a.Market, a.Venue, a.Session, a.SessionParam = "us", "NASD", session, session == ""
	return a
}

const usQuery = "/v1/bars?market=us&venue=NASD&symbol=X&interval=1m&from=2026-11-30T03:00:00Z&to=2026-11-30T03:02:00Z"

func TestSessionIsPartOfTheSeriesAndOfItsKey(t *testing.T) {
	f := &seriesFetcher{}
	svc := newService(t, Config{Now: func() time.Time { return minute(10) }},
		usAdapter(f, ""), usAdapter(f, SessionPre), usAdapter(f, SessionPost))
	h := Handler(svc, testToken)
	for target, want := range map[string]string{
		usQuery:                      "",
		usQuery + "&session=regular": "",
		usQuery + "&session=pre":     SessionPre,
		usQuery + "&session=post":    SessionPost,
		usQuery + "&session=":        "", // an empty value is no value
		"/v1/bars?market=us&venue=NASD&symbol=X&interval=1m&session=post&from=2026-11-30T03:00:00Z&to=2026-11-30T03:02:00Z": SessionPost,
	} {
		before := len(f.asked())
		rec, body := get(t, h, target, testToken)
		if rec.Code != http.StatusOK {
			t.Fatalf("%s: %d %v", target, rec.Code, body)
		}
		asked := f.asked()
		if len(asked) != before+1 || asked[before].Session != want {
			t.Fatalf("%s: fetched %+v, want one fetch of session %q", target, asked[before:], want)
		}
		// Only an extended-hours response names its session; the regular
		// response keeps the keys it always had.
		_, named := body["session"]
		if named != (want != "") || (named && body["session"] != want) {
			t.Fatalf("%s: response session %v, want %q (present only for pre and post)", target, body["session"], want)
		}
	}
	keys := map[string]bool{}
	for _, session := range []string{"", SessionPre, SessionPost} {
		keys[Series{Market: "us", Venue: "NASD", Symbol: "X", Interval: Interval1m, Session: session}.Key()] = true
	}
	if len(keys) != 3 {
		t.Fatalf("pre, post and regular share a series key: %v", keys)
	}
	if got := (Series{Market: "us", Venue: "NASD", Symbol: "X", Interval: Interval1m}).Key(); got != "us|NASD|X|1m" {
		t.Fatalf("regular key = %q: the regular series identity must not change", got)
	}
}

func TestSessionOutsideUS1mIsInvalidRequest(t *testing.T) {
	f := &seriesFetcher{}
	kr := testAdapter(f)
	kr.Market, kr.Venue = "kr", "KRX"
	us1d := usAdapter(f, "")
	us1d.Interval = Interval1d
	us1d.Schedule = Continuous{Step: 24 * time.Hour, FinalAfterOpen: time.Hour}
	svc := newService(t, Config{Now: func() time.Time { return minute(10) }}, testAdapter(f), kr, usAdapter(f, ""), usAdapter(f, SessionPre), us1d)
	h := Handler(svc, testToken)
	const tail = "&from=2026-11-30T03:00:00Z&to=2026-11-30T03:02:00Z"
	for name, target := range map[string]string{
		"crypto pre":         "/v1/bars?market=crypto&venue=test&symbol=X&interval=1m&session=pre" + tail,
		"crypto regular":     "/v1/bars?market=crypto&venue=test&symbol=X&interval=1m&session=regular" + tail,
		"crypto post":        "/v1/bars?market=crypto&venue=test&symbol=X&interval=1m&session=post" + tail,
		"kr pre":             "/v1/bars?market=kr&venue=KRX&symbol=X&interval=1m&session=pre" + tail,
		"kr regular":         "/v1/bars?market=kr&venue=KRX&symbol=X&interval=1m&session=regular" + tail,
		"us 1d regular":      "/v1/bars?market=us&venue=NASD&symbol=X&interval=1d&session=regular" + tail,
		"us 1d post":         "/v1/bars?market=us&venue=NASD&symbol=X&interval=1d&session=post" + tail,
		"us unknown value":   "/v1/bars?market=us&venue=NASD&symbol=X&interval=1m&session=overnight" + tail,
		"us wrong case":      "/v1/bars?market=us&venue=NASD&symbol=X&interval=1m&session=PRE" + tail,
		"unknown market too": "/v1/bars?market=jp&venue=NASD&symbol=X&interval=1m&session=pre" + tail,
	} {
		rec, body := get(t, h, target, testToken)
		if rec.Code != http.StatusBadRequest || body["error"] != "invalid_request" {
			t.Errorf("%s: %d %v, want 400 invalid_request", name, rec.Code, body)
		}
	}
	if got := f.asked(); len(got) != 0 {
		t.Fatalf("a refused session reached a fetcher: %+v", got)
	}
	// The same series without a session still answers.
	for _, target := range []string{
		"/v1/bars?market=crypto&venue=test&symbol=X&interval=1m" + tail,
		"/v1/bars?market=kr&venue=KRX&symbol=X&interval=1m" + tail,
	} {
		if rec, body := get(t, h, target, testToken); rec.Code != http.StatusOK {
			t.Errorf("%s: %d %v", target, rec.Code, body)
		}
	}
	// A direct caller gets the same error from the service.
	_, err := svc.Bars(context.Background(), Query{Market: "kr", Venue: "KRX", Symbol: "X", Interval: Interval1m, Session: SessionPre, From: minute(0)})
	if !errors.Is(err, ErrInvalid) {
		t.Fatalf("service.Bars with session on kr: %v, want ErrInvalid", err)
	}
}

func TestSessionRoutesNeedAnAdapterAndStayDistinct(t *testing.T) {
	f := &seriesFetcher{}
	svc := newService(t, Config{Now: func() time.Time { return minute(10) }}, usAdapter(f, ""))
	h := Handler(svc, testToken)
	// A us venue with no extended-hours adapter is unsupported, not a fallback to regular.
	if rec, body := get(t, h, usQuery+"&session=pre", testToken); rec.Code != http.StatusNotFound || body["error"] != "unsupported_series" {
		t.Fatalf("session=pre without a pre adapter: %d %v", rec.Code, body)
	}
	// A route without SessionParam refuses even session=regular.
	plain := usAdapter(f, "")
	plain.SessionParam = false
	svc = newService(t, Config{Now: func() time.Time { return minute(10) }}, plain)
	if rec, _ := get(t, Handler(svc, testToken), usQuery+"&session=regular", testToken); rec.Code != http.StatusNotFound {
		t.Fatalf("session=regular on a route that takes no session: %d, want 404", rec.Code)
	}
	if rec, _ := get(t, Handler(svc, testToken), usQuery, testToken); rec.Code != http.StatusOK {
		t.Fatalf("no session on that route: %d, want 200", rec.Code)
	}

	for name, adapters := range map[string][]Adapter{
		"pre twice":            {usAdapter(f, SessionPre), usAdapter(f, SessionPre)},
		"regular twice":        {usAdapter(f, ""), usAdapter(f, "")},
		"unknown session":      {usAdapter(f, "overnight")},
		"param on a pre route": {func() Adapter { a := usAdapter(f, SessionPre); a.SessionParam = true; return a }()},
	} {
		if _, err := NewRegistry(adapters...); err == nil {
			t.Errorf("%s: the registry accepted it", name)
		}
	}
	if _, err := NewRegistry(usAdapter(f, ""), usAdapter(f, SessionPre), usAdapter(f, SessionPost)); err != nil {
		t.Fatalf("regular, pre and post of one venue must coexist: %v", err)
	}
}
