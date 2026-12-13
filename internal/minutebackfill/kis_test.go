package minutebackfill

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/mgh3326/fillwire/internal/kst"
	"github.com/mgh3326/fillwire/internal/marketminute"
	"github.com/mgh3326/fillwire/internal/sourcepool"
)

type fakeClock struct {
	mu sync.Mutex
	at time.Time
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.at
}

func (c *fakeClock) Sleep(_ context.Context, wait time.Duration) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.at = c.at.Add(wait)
	return nil
}

type transport func(*http.Request) (*http.Response, error)

func (f transport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func testCalendar(t *testing.T) *marketminute.Calendar {
	t.Helper()
	calendar, err := marketminute.LoadCalendar([]byte(`{"kr_closed":["2026-12-25"]}`))
	if err != nil {
		t.Fatal(err)
	}
	return calendar
}

func TestKISDatedPagingAndVenueSplit(t *testing.T) {
	raw, err := os.ReadFile("testdata/kis_dated_pages.json")
	if err != nil {
		t.Fatal(err)
	}
	var pages map[string]json.RawMessage
	if err := json.Unmarshal(raw, &pages); err != nil {
		t.Fatal(err)
	}
	clock := &fakeClock{at: time.Date(2026, 12, 13, 9, 0, 0, 0, kst.Zone)}
	calendar := testCalendar(t)
	var requests []time.Time
	client := &marketminute.Client{AppKey: "fixture", AppSecret: "fixture",
		Token: func(context.Context) (string, error) { return "fixture", nil },
		HTTP: &http.Client{Transport: transport(func(r *http.Request) (*http.Response, error) {
			requests = append(requests, clock.Now())
			q := r.URL.Query()
			key := q.Get("FID_COND_MRKT_DIV_CODE") + " " + q.Get("FID_INPUT_HOUR_1")
			if r.Method != "GET" || r.URL.Path != "/uapi/domestic-stock/v1/quotations/inquire-time-dailychartprice" ||
				r.Header.Get("tr_id") != "FHKST03010230" || q.Get("FID_INPUT_DATE_1") != "20261130" ||
				q.Get("FID_INPUT_ISCD") != "005930" || q.Get("FID_PW_DATA_INCU_YN") != "N" || pages[key] == nil {
				t.Fatalf("unexpected dated request: %s %s %s", r.Method, r.URL.Path, q.Encode())
			}
			return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(string(pages[key])))}, nil
		})},
	}
	env := Environment{Calendar: calendar, Clock: clock, Sleep: clock.Sleep}
	reader, err := env.reader(KIS(client, calendar, 4, clock.Now))
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		venue, first, last, oldest, end string
		other                           int
	}{
		{"KRX", "KRX_REGULAR", "KRX_AFTER", "2026-11-27", "previous_date", 1},
		{"NXT", "NXT_PRE", "NXT_POST", "2026-11-30", "session_start", 0},
	} {
		h, calls := reader.fetch(t.Context(), Job{Scope{"kr", tc.venue}, "005930", "2026-11-30"})
		if h.Err != nil || calls != 2 || h.Pages != 2 || h.Oldest != tc.oldest || h.End != tc.end || h.OtherDate != tc.other || len(h.Bars) != 4 {
			t.Fatalf("%s: %+v, calls=%d", tc.venue, h, calls)
		}
		first, next, last := h.Bars[0], h.Bars[1], h.Bars[3]
		if first.SessionSegment != tc.first || last.SessionSegment != tc.last || last.Venue != tc.venue ||
			first.Value == nil || *first.Value != "1000" || next.Value == nil || last.Value != nil {
			t.Fatalf("unexpected segments or value chain: %+v", h.Bars)
		}
	}
	for i := 1; i < len(requests); i++ {
		if delta := requests[i].Sub(requests[i-1]); delta != 250*time.Millisecond {
			t.Fatalf("KIS J/NX shared cap: requests spaced %s", delta)
		}
	}
}

func TestDaytimeGate(t *testing.T) {
	clock := &fakeClock{}
	e := Environment{Calendar: testCalendar(t), Clock: clock}
	for _, tc := range []struct {
		day, hour, minute int
		blocked           bool
	}{
		{14, 7, 59, false}, {14, 8, 0, true}, {14, 19, 59, true}, {14, 20, 0, false},
		{13, 14, 0, false}, {25, 14, 0, false},
	} {
		clock.at = time.Date(2026, 12, tc.day, tc.hour, tc.minute, 0, 0, kst.Zone)
		if got := errors.Is(e.CheckDaytime(), ErrDaytime); got != tc.blocked {
			t.Errorf("%s daytime block = %v", clock.at, got)
		}
	}
	clock.at = time.Date(2026, 12, 14, 8, 0, 0, 0, kst.Zone)
	e.AllowDaytime = true
	if err := e.CheckDaytime(); err != nil {
		t.Fatal(err)
	}
}

func TestKISSendBoundary(t *testing.T) {
	for _, tc := range []struct {
		name  string
		start time.Time
		delay time.Duration
		rate  float64
		pages int
		block bool
	}{
		{"daytime", time.Date(2026, 12, 14, 7, 59, 59, 900000000, kst.Zone), 100 * time.Millisecond, 4, 2, true},
		{"spacing", time.Date(2026, 12, 14, 21, 0, 0, 0, kst.Zone), 200 * time.Millisecond, 4, 2, false},
		{"slow pacing", time.Date(2026, 12, 14, 21, 0, 0, 0, kst.Zone), 0, 0.1, 8, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			clock := &fakeClock{at: tc.start}
			cal := testCalendar(t)
			tokens := 0
			var sent []time.Time
			client := &marketminute.Client{
				AppKey: "fixture", AppSecret: "fixture",
				Token: func(ctx context.Context) (string, error) {
					if tokens == 0 {
						clock.Sleep(ctx, tc.delay)
					}
					tokens++
					return "fixture", nil
				},
				HTTP: &http.Client{Transport: transport(func(r *http.Request) (*http.Response, error) {
					sent = append(sent, clock.Now())
					body := `{"rt_cd":"0","output2":[]}`
					if len(sent) < tc.pages {
						body = fmt.Sprintf(`{"rt_cd":"0","output2":[{"stck_bsop_date":"20261130","stck_cntg_hour":"10%02d00","stck_oprc":"10","stck_hgpr":"10","stck_lwpr":"10","stck_prpr":"10","cntg_vol":"1"}]}`, 60-len(sent))
					}
					return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(body))}, nil
				})},
			}
			e := Environment{Calendar: cal, Clock: clock, Sleep: clock.Sleep}
			r, err := e.reader(KIS(client, cal, tc.rate, clock.Now))
			if err != nil {
				t.Fatal(err)
			}
			h, calls := r.fetch(t.Context(), Job{Scope{"kr", "KRX"}, "005930", "2026-11-30"})
			if tc.block {
				if !errors.Is(h.Err, ErrDaytime) || len(sent) != 0 || calls != 0 {
					t.Fatalf("token read crossed 08:00: sent=%d calls=%d error=%v", len(sent), calls, h.Err)
				}
				return
			}
			if h.Err != nil || len(sent) != tc.pages || calls != tc.pages {
				t.Fatalf("paced page count: sent=%d calls=%d error=%v", len(sent), calls, h.Err)
			}
			gap := time.Duration(float64(time.Second) / tc.rate)
			for i := 1; i < len(sent); i++ {
				if actual := sent[i].Sub(sent[i-1]); actual < gap {
					t.Fatalf("GETs spaced %s, want at least %s", actual, gap)
				}
			}
		})
	}
}

type datedPagesFunc func(context.Context, time.Time, func(context.Context) error) marketminute.FetchResult

func (f datedPagesFunc) FetchDomesticDatedPage(ctx context.Context, _ marketminute.Target, cursor time.Time, admit func(context.Context) error) marketminute.FetchResult {
	return f(ctx, cursor, admit)
}

func TestDatedKISAdmissionDeadlineAloneKeepsBarsWithoutBudgetRefusal(t *testing.T) {
	calendar := testCalendar(t)
	synctest.Test(t, func(t *testing.T) {
		from := time.Date(2026, 12, 10, 9, 1, 0, 0, kst.Zone)
		item := sourcepool.Item{Pool: sourcepool.PoolKRXRegular, From: from, To: from.Add(4 * time.Minute), Symbol: "005930", Venue: "KRX"}
		now := func() time.Time { return from.Add(time.Hour) }
		ctx, cancel := context.WithTimeout(t.Context(), time.Millisecond)
		defer cancel()
		client := datedPagesFunc(func(ctx context.Context, cursor time.Time, admit func(context.Context) error) marketminute.FetchResult {
			if cursor.Equal(item.To.Add(-time.Minute)) {
				if err := admit(ctx); err != nil {
					return marketminute.FetchResult{Err: err}
				}
				price := "1"
				var rows []marketminute.FrameRow
				for i, value := range []string{"9", "13", "17"} {
					rows = append(rows, marketminute.FrameRow{DateTime: from.Add(time.Duration(i+1) * time.Minute).Format("2006-01-02 15:04"),
						Open: &price, High: &price, Low: &price, Close: &price, Volume: &price, Value: &value})
				}
				return marketminute.FetchResult{Rows: rows}
			}
			<-ctx.Done()
			return marketminute.FetchResult{Err: admit(ctx)}
		})
		result := ReadKISWindow(ctx, client, calendar, item, now, func(ctx context.Context) error { return ctx.Err() })
		if result.RateLimited || !errors.Is(result.Err, context.DeadlineExceeded) || len(result.Bars) != 3 {
			t.Fatalf("read returned %+v, want verified bars and a deadline", result)
		}
	})
}
