package krmarketdaily

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/mgh3326/fillwire/internal/kst"
	"github.com/mgh3326/fillwire/internal/marketminute"
)

type transport func(*http.Request) (*http.Response, error)

func (f transport) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }

func response(status int, contentType, body string) *http.Response {
	return &http.Response{
		StatusCode: status, Header: http.Header{"Content-Type": {contentType}},
		Body: io.NopCloser(strings.NewReader(body)),
	}
}
func fixtureClient(t *testing.T, route func(*http.Request) string) *Client {
	t.Helper()
	client := NewClient()
	client.acquire = func(context.Context) (func(), error) { return func() {}, nil }
	client.http.Transport = transport(func(req *http.Request) (*http.Response, error) {
		name := route(req)
		if name == "" {
			return response(404, "application/json", `{}`), nil
		}
		data, err := os.ReadFile("testdata/" + name + ".json")
		if err != nil {
			t.Fatal(err)
		}
		return response(200, "application/json; charset=utf-8", string(data)), nil
	})
	return client
}
func kstAt(t *testing.T, value string) time.Time {
	t.Helper()
	at, err := time.ParseInLocation("2006-01-02 15:04:05", value, kst.Zone)
	if err != nil {
		t.Fatal(err)
	}
	return at
}
func testCalendar(t *testing.T) Calendar {
	t.Helper()
	calendar, err := marketminute.LoadCalendar([]byte(`{"kr_closed":["2026-12-25"]}`))
	if err != nil {
		t.Fatal(err)
	}
	return Calendar{Calendar: calendar, From: kstAt(t, "2026-11-01 00:00:00"), To: kstAt(t, "2026-12-31 00:00:00")}
}

type captureWriter struct{ saved []Capture }

func (w *captureWriter) Save(_ context.Context, capture Capture) error {
	w.saved = append(w.saved, capture)
	return nil
}

func TestDailyFixtureParity(t *testing.T) {
	client := fixtureClient(t, func(req *http.Request) string {
		q := req.URL.Query()
		switch {
		case req.URL.Host == mobileHost && strings.HasPrefix(req.URL.Path, "/api/stocks/marketValue/") && q.Get("pageSize") == "100":
			return "breadth_page_" + q.Get("page")
		case req.URL.Host == stockHost && req.URL.Path == trendPath+"/daily" &&
			q.Get("tradeType") == "KRX" && q.Get("bizdate") == "20261125" && q.Get("pageSize") == "30":
			return "investor_groups"
		case req.URL.Host == stockHost && req.URL.Path == trendPath+"Deposit" && q.Get("pageSize") == "20":
			return "deposit_credit"
		}
		return ""
	})
	now := kstAt(t, "2026-11-25 15:40:00")
	writer := &captureWriter{}
	source := Source{Mode: Daily, Calendar: testCalendar(t), Provider: client, Enabled: true, Writer: writer, Clock: func() time.Time { return now }}
	early, err := source.Collect(context.Background(), now, time.Time{})
	if err != nil || len(early.Breadth) != 0 || len(early.Investors) != 4 {
		t.Fatalf("15:40 KRX gap parity: %+v, %v", early, err)
	}
	now = kstAt(t, "2026-11-25 18:30:00")
	out, err := source.Collect(context.Background(), now, time.Time{})
	if err != nil || len(out.Breadth) != 2 || len(out.Investors) != 4 || len(out.Deposits) != 1 {
		t.Fatalf("daily result: %+v, %v", out, err)
	}
	row := out.Breadth[0]
	if row.Label != "after_close" || row.Up != 1 || row.Down != 1 || row.Flat != 1 || row.Total != 3 ||
		row.Fetched != 3 || !row.Complete || !row.ObservedAt.Equal(now) || !row.ReceivedAt.Equal(row.ObservedAt) {
		t.Fatalf("breadth %+v", row)
	}
	if out.Investors[0].Net != "1200" || out.Investors[1].Net != "-2.50" || out.Investors[1].Name != nil ||
		out.Deposits[0].Bizdate != "2026-11-24" || out.Deposits[0].Customer != "62500.25" ||
		out.Deposits[0].AmountUnit != "억원" || len(writer.saved) != 0 {
		t.Fatalf("daily rows %+v", out)
	}
	source.Enabled, source.Write = false, true
	disabled, err := source.Collect(context.Background(), now, time.Time{})
	if err != nil || disabled.Status != "disabled" || len(writer.saved) != 0 {
		t.Fatalf("disabled source reached writer: %+v %v", disabled, err)
	}
}

func TestDailyWriteSkipsBreadthWithoutGrant(t *testing.T) {
	client := fixtureClient(t, func(req *http.Request) string {
		switch req.URL.Path {
		case trendPath + "/daily":
			return "investor_groups"
		case trendPath + "Deposit":
			return "deposit_credit"
		default:
			t.Fatalf("unexpected provider request: %s", req.URL)
			return ""
		}
	})
	now := kstAt(t, "2026-11-25 18:30:00")
	writer := &captureWriter{}
	source := Source{
		Mode: Daily, Calendar: testCalendar(t), Provider: client,
		Enabled: true, Write: true, Writer: writer, SkipBreadth: true,
		Clock: func() time.Time { return now },
	}
	if _, err := source.Collect(context.Background(), now, time.Time{}); err != nil {
		t.Fatal(err)
	}
	if len(writer.saved) != 1 {
		t.Fatalf("Save calls = %d, want 1", len(writer.saved))
	}
	saved := writer.saved[0]
	if len(saved.Breadth) != 0 || len(saved.Investors) != 4 || len(saved.Deposits) != 1 {
		t.Fatalf("unexpected rows sent to writer: %+v", saved)
	}
}

type receiptWriter struct {
	captureWriter
	collected bool
	err       error
	asked     []time.Time
}

func (w *receiptWriter) HasSlotBreadth(_ context.Context, slot time.Time, day string) (bool, error) {
	if day != "2026-11-25" {
		return false, fmt.Errorf("receipt lookup for day %q", day)
	}
	w.asked = append(w.asked, slot)
	return w.collected, w.err
}

func TestDailySlotWithBreadthReceiptsIsNotCollectedAgain(t *testing.T) {
	slot := kstAt(t, "2026-11-25 18:30:00")
	now := slot.Add(5 * time.Minute)
	for _, tc := range []struct {
		name      string
		collected bool
		err       error
		skip      bool
		slotBound bool
		wantAsked int
		wantCalls bool
		wantSaves int
		wantErr   bool
	}{
		{name: "receipts_complete", collected: true, slotBound: true, wantAsked: 1},
		{name: "receipts_missing", slotBound: true, wantAsked: 1, wantCalls: true, wantSaves: 1},
		{name: "lookup_fails", err: fmt.Errorf("denied"), slotBound: true, wantAsked: 1, wantErr: true},
		{name: "run_without_breadth_grant", collected: true, skip: true, slotBound: true, wantCalls: true, wantSaves: 1},
		{name: "manual_collect_not_slot_bound", collected: true, wantCalls: true, wantSaves: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calls := 0
			client := fixtureClient(t, func(req *http.Request) string {
				calls++
				switch {
				case req.URL.Host == mobileHost:
					return "breadth_page_" + req.URL.Query().Get("page")
				case req.URL.Path == trendPath+"/daily":
					return "investor_groups"
				case req.URL.Path == trendPath+"Deposit":
					return "deposit_credit"
				}
				return ""
			})
			writer := &receiptWriter{collected: tc.collected, err: tc.err}
			source := Source{
				Mode: Daily, Calendar: testCalendar(t), Provider: client, Enabled: true, Write: true,
				Writer: writer, SkipBreadth: tc.skip, Clock: func() time.Time { return now },
			}
			var capture Capture
			var err error
			if tc.slotBound {
				// CollectSlot's context deadline is real time, so run its body
				// directly with the same slot end.
				capture, err = source.collect(context.Background(), slot, time.Time{}, slot.Add(source.RecoveryWindow()))
			} else {
				capture, err = source.Collect(context.Background(), slot, time.Time{})
			}
			if (err != nil) != tc.wantErr || len(writer.asked) != tc.wantAsked || (calls != 0) != tc.wantCalls || len(writer.saved) != tc.wantSaves {
				t.Fatalf("err=%v asked=%v provider requests=%d saves=%d capture=%+v", err, writer.asked, calls, len(writer.saved), capture)
			}
			if tc.collected && tc.slotBound && !tc.skip && capture.Status != "already_collected" {
				t.Fatalf("status = %q", capture.Status)
			}
		})
	}
}

func TestConfirmFixtureParity(t *testing.T) {
	name := "daily_tentative_krx_kospi"
	client := fixtureClient(t, func(req *http.Request) string {
		if req.URL.Query().Get("bizdate") != "20261201" {
			t.Fatalf("unexpected target: %s", req.URL)
		}
		return name
	})
	now := kstAt(t, "2026-12-02 09:59:59")
	writer := &captureWriter{}
	source := Source{Mode: Confirm, Enabled: true, Write: true, Writer: writer, Provider: client, Calendar: testCalendar(t), Clock: func() time.Time { return now }}
	tentative, err := source.Collect(context.Background(), now, time.Time{})
	if err == nil || tentative.Status != "tentative" || len(writer.saved) != 1 {
		t.Fatalf("tentative values must be saved but fail the run: %+v %v", tentative, err)
	}
	known := map[string]knownValue{}
	for _, row := range tentative.Confirmations[0].Observed {
		known[row.Code] = knownValue{values: row.values()}
	}
	if len(known) != 12 || len(planRevisions(known, tentative.Confirmations[0])) != 0 {
		t.Fatal("expected unchanged tentative values for twelve groups")
	}
	name, now = "daily_confirmed_krx_kospi", kstAt(t, "2026-12-02 10:00:00")
	confirmed, err := source.Collect(context.Background(), now, time.Time{})
	if err != nil || confirmed.Status != "ok" || len(writer.saved) != 2 {
		t.Fatalf("%+v %v", confirmed, err)
	}
	planned := planRevisions(known, confirmed.Confirmations[0])
	if len(planned) != 12 {
		t.Fatalf("first confirmation must retain all groups: %d", len(planned))
	}
	var changed []string
	for _, row := range planned {
		if row.Seq != 1 || row.Basis != "confirmed" {
			t.Fatalf("revision %+v", row)
		}
		if !sameValues(known[row.Code].values, row.values()) {
			changed = append(changed, row.Code)
		}
		known[row.Code] = knownValue{values: row.values(), seq: row.Seq, confirmed: true}
	}
	slices.Sort(changed)
	if !slices.Equal(changed, []string{"1000", "5000", "7100", "8000", "9000", "9001"}) {
		t.Fatalf("fixture changed groups: %v", changed)
	}
	if len(planRevisions(known, confirmed.Confirmations[0])) != 0 || len(planRevisions(known, tentative.Confirmations[0])) != 0 {
		t.Fatal("repeat confirmation or later tentative produced a revision")
	}
	now = kstAt(t, "2026-12-25 10:05:00")
	holiday, err := source.Collect(context.Background(), now, time.Time{})
	if err != nil || holiday.Status != "not_a_session" || len(writer.saved) != 2 {
		t.Fatalf("holiday %v %+v", err, holiday)
	}
}

func TestIntradayFixtureParity(t *testing.T) {
	client := fixtureClient(t, func(req *http.Request) string {
		q := req.URL.Query()
		if req.URL.Path != trendPath+"/time" || q.Get("pageSize") != "100" || q.Get("startIdx") != "0" || q.Has("bizdate") {
			t.Fatalf("unexpected trend/time request: %s", req.URL)
		}
		if q.Get("tradeType") == "NXT" && q.Get("marketType") == "KOSDAQ" {
			return ""
		}
		return "trend_time_krx_kospi"
	})
	now := kstAt(t, "2026-12-01 18:30:00")
	writer := &captureWriter{}
	source := Source{Mode: Intraday, Enabled: true, Write: true, Writer: writer, Calendar: testCalendar(t), Provider: client, Clock: func() time.Time { return now }}
	out, err := source.Collect(context.Background(), now, time.Time{})
	if err == nil || out.Status != "partial" || len(out.Errors) != 1 || len(out.Snapshots) != 3*4*12 || len(writer.saved) != 1 {
		t.Fatalf("partial run: %s, %d rows, %v", out.Status, len(out.Snapshots), err)
	}
	row := out.Snapshots[0]
	if row.RawTime != "124500" || row.Day != "2026-12-01" || row.Market != "KOSPI" || row.Venue != "KRX" ||
		!row.ProviderAt.Equal(kstAt(t, "2026-12-01 12:45:00")) || !row.ReceivedAt.Equal(now) {
		t.Fatalf("snapshot %+v", row)
	}
}

func TestRejectedNaverResponses(t *testing.T) {
	for _, tc := range []struct {
		status               int
		contentType, payload string
	}{
		{302, "application/json", `{}`},
		{404, "application/json", `{}`},
		{200, "text/html", `{}`},
		{200, "application/json", `{"content":[]}{ }`},
		{200, "application/json", `{"content":null}`},
		{200, "application/json", `{"content":[null]}`},
	} {
		t.Run(fmt.Sprintf("%d/%s/%s", tc.status, tc.contentType, tc.payload), func(t *testing.T) {
			client := NewClient()
			client.acquire = func(context.Context) (func(), error) { return func() {}, nil }
			calls := 0
			client.http.Transport = transport(func(req *http.Request) (*http.Response, error) {
				calls++
				resp := response(tc.status, tc.contentType, tc.payload)
				resp.Header.Set("Location", "https://stock.naver.com/elsewhere")
				return resp, nil
			})
			if _, err := client.Deposits(context.Background()); err == nil || calls != 1 {
				t.Fatalf("calls %d err %v", calls, err)
			}
			if _, err := client.get(context.Background(), "evil.invalid", "/", nil); err == nil || calls != 1 {
				t.Fatal("host allowlist failed")
			}
		})
	}
}

func TestSchedule(t *testing.T) {
	for _, tc := range []struct{ mode, after, want string }{
		{Daily, "2026-12-21 15:40:00", "2026-12-21 18:30:00"},
		{Daily, "2026-12-18 18:30:00", "2026-12-21 15:40:00"},
		{Confirm, "2026-12-18 10:05:00", "2026-12-21 10:05:00"},
		{Intraday, "2026-12-21 07:59:59", "2026-12-21 08:00:00"},
		{Intraday, "2026-12-21 19:58:00", "2026-12-21 20:00:00"},
		{Intraday, "2026-12-21 20:00:00", "2026-12-22 08:00:00"},
	} {
		source := Source{Mode: tc.mode}
		if got := source.NextPoll(kstAt(t, tc.after)); !got.Equal(kstAt(t, tc.want)) {
			t.Errorf("%s next after %s = %s, want %s", tc.mode, tc.after, got, tc.want)
		}
	}
}

func TestDailyRecordedMarketValuePages(t *testing.T) {
	raw, err := os.ReadFile("testdata/market_snapshot_pages.json")
	if err != nil {
		t.Fatal(err)
	}
	var pages map[string]json.RawMessage
	if err := json.Unmarshal(raw, &pages); err != nil {
		t.Fatal(err)
	}
	client := fixtureClient(t, func(req *http.Request) string {
		if req.URL.Path == trendPath+"/daily" {
			return "investor_groups"
		}
		if req.URL.Path == trendPath+"Deposit" {
			return "deposit_credit"
		}
		return ""
	})
	fallback := client.http.Transport
	client.http.Transport = transport(func(req *http.Request) (*http.Response, error) {
		market, ok := strings.CutPrefix(req.URL.Path, "/api/stocks/marketValue/")
		if !ok {
			return fallback.RoundTrip(req)
		}
		if req.URL.Host != mobileHost || req.URL.Query().Get("pageSize") != "100" {
			t.Fatalf("unexpected request: %s", req.URL)
		}
		page := pages[market+"/"+req.URL.Query().Get("page")]
		if page == nil {
			t.Fatalf("unexpected page: %s", req.URL)
		}
		return response(200, "application/json", string(page)), nil
	})
	now := kstAt(t, "2026-11-25 18:30:00")
	source := Source{Enabled: true, Mode: Daily, Calendar: testCalendar(t), Provider: client, Clock: func() time.Time { return now }}
	capture, err := source.Collect(context.Background(), now, time.Time{})
	if err != nil || len(capture.Breadth) != 2 || len(capture.Deposits) != 1 || len(capture.Investors) != 4 {
		t.Fatalf("recorded daily capture: %+v: %v", capture, err)
	}
	kospi, kosdaq := capture.Breadth[0], capture.Breadth[1]
	if kospi.Market != "KOSPI" || !kospi.Complete || kospi.Total != 3 || kospi.Down != 2 || kospi.Flat != 1 || kospi.Up != 0 {
		t.Fatalf("KOSPI breadth: %+v", kospi)
	}
	if kosdaq.Market != "KOSDAQ" || !kosdaq.Complete || kosdaq.Total != 1 || kosdaq.Up != 1 || kosdaq.Down != 0 || kosdaq.Flat != 0 {
		t.Fatalf("KOSDAQ breadth: %+v", kosdaq)
	}
}

type intradayProviderFunc func(context.Context, string, string) ([]Snapshot, error)

func (fn intradayProviderFunc) Intraday(ctx context.Context, venue, market string) ([]Snapshot, error) {
	return fn(ctx, venue, market)
}

type intradayOnly struct {
	Provider
	intradayProviderFunc
}

func (p intradayOnly) Intraday(ctx context.Context, venue, market string) ([]Snapshot, error) {
	return p.intradayProviderFunc(ctx, venue, market)
}

func TestIntradayProviderTimeoutReservesWriteBudget(t *testing.T) {
	now := kstAt(t, "2026-12-01 18:30:00")
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	writeDeadline, _ := ctx.Deadline()
	provider := intradayOnly{intradayProviderFunc: func(fetch context.Context, venue, market string) ([]Snapshot, error) {
		deadline, ok := fetch.Deadline()
		if !ok || !deadline.Before(writeDeadline) {
			return nil, fmt.Errorf("no separate provider deadline")
		}
		if venue == "KRX" && market == "KOSPI" {
			return []Snapshot{{Day: "2026-12-01"}}, nil
		}
		return nil, context.DeadlineExceeded
	}}
	writer := &captureWriter{}
	source := Source{Mode: Intraday, Enabled: true, Write: true, Writer: writer, Calendar: testCalendar(t), Provider: provider, Clock: func() time.Time { return now }}
	out, err := source.Collect(ctx, now, time.Time{})
	if err == nil || len(out.Errors) != 3 || len(writer.saved) != 1 || len(writer.saved[0].Snapshots) != 1 {
		t.Fatalf("partial write after a provider deadline: %+v, %v, writer=%+v", out, err, writer.saved)
	}
}

func TestScheduledCaptureRejectsLateReceipt(t *testing.T) {
	calendar := testCalendar(t)
	day := dayOf(time.Now().Add(48 * time.Hour))
	for !calendar.KRTradingDay(day) {
		day = day.AddDate(0, 0, 1)
	}
	calendar.From, calendar.To = day, day
	slot := day.Add(20 * time.Hour)
	end := slot.Add(2 * time.Minute)
	for _, late := range []bool{false, true} {
		t.Run(fmt.Sprintf("late=%t", late), func(t *testing.T) {
			now := end.Add(-time.Second)
			source := Source{Mode: Intraday, Enabled: true, Calendar: calendar, Clock: func() time.Time { return now },
				Provider: intradayOnly{intradayProviderFunc: func(ctx context.Context, venue, market string) ([]Snapshot, error) {
					deadline, ok := ctx.Deadline()
					if !ok || !deadline.Before(end) {
						t.Errorf("provider deadline=%v, want before %v", deadline, end)
					}
					if late {
						now = end
					}
					return []Snapshot{{Day: day.Format(time.DateOnly)}}, nil
				}}}
			capture, err := source.CollectSlot(context.Background(), slot)
			if late {
				if err == nil || capture.Status != "outside_slot" {
					t.Fatalf("late receipt accepted: %+v %v", capture, err)
				}
			} else if err != nil || capture.Status != "ok" || len(capture.Snapshots) != 4 {
				t.Fatalf("valid capture rejected: %+v %v", capture, err)
			}
		})
	}
}

func TestScheduledIntradayDryRunUsesWriteProviderBudget(t *testing.T) {
	calendar := testCalendar(t)
	day := dayOf(time.Now().Add(48 * time.Hour))
	for !calendar.KRTradingDay(day) {
		day = day.AddDate(0, 0, 1)
	}
	calendar.From, calendar.To = day, day
	slot := day.Add(20 * time.Hour)
	now := slot.Add(108 * time.Second)
	parentDeadline := time.Now().Add(12 * time.Second)
	ctx, cancel := context.WithDeadline(context.Background(), parentDeadline)
	defer cancel()
	var deadlines []time.Time
	provider := intradayOnly{intradayProviderFunc: func(ctx context.Context, venue, market string) ([]Snapshot, error) {
		deadline, ok := ctx.Deadline()
		if !ok {
			t.Fatal("provider has no cutoff")
		}
		deadlines = append(deadlines, deadline)
		return nil, nil
	}}
	for _, write := range []bool{false, true} {
		writer := &captureWriter{}
		source := Source{Mode: Intraday, Enabled: true, Write: write, Writer: writer,
			Calendar: calendar, Provider: provider, Clock: func() time.Time { return now }}
		if _, err := source.CollectSlot(ctx, slot); err != nil {
			t.Fatal(err)
		}
		if write && len(writer.saved) != 1 {
			t.Fatal("scheduled write did not reach writer")
		}
	}
	if len(deadlines) != 8 || !deadlines[0].Before(parentDeadline) ||
		!deadlines[4].Before(parentDeadline) || deadlines[0].Sub(deadlines[4]).Abs() > time.Second {
		t.Fatalf("dry-run cutoff %v and write cutoff %v must both reserve time before %v", deadlines[0], deadlines[4], parentDeadline)
	}
}
