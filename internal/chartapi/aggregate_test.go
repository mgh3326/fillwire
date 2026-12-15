package chartapi

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestAggregateHTTPCombinesMinuteStoresAndREST(t *testing.T) {
	start := t0.Truncate(4 * time.Hour)
	now := start.Add(12 * time.Hour)
	candle := func(offset int, price, volume, source string) Bar {
		b := bar(start.Add(time.Duration(offset)*time.Minute), price, source)
		b.Volume = volume
		return b
	}
	operational := &fakeStore{read: StoredRead{Bars: []Bar{candle(0, "10", "0.1", "pi")}}}
	history := &fakeStore{read: StoredRead{Bars: []Bar{candle(5, "2.5", "2e-1", "research")}}}
	fetch := &fakeFetcher{result: Fetched{AsOf: now, Bars: []Bar{candle(239, "13", "0.000000000000000001", "rest")}}}
	a := testAdapter(fetch)
	a.MaxBars = 1440
	svc := newService(t, Config{Store: operational, History: history, Now: func() time.Time { return now }}, a)
	req := httptest.NewRequest(http.MethodGet,
		"/v1/bars?market=crypto&venue=test&symbol=X&interval=4h&from=2026-11-30T00:00:00Z&to=2026-11-30T04:01:00Z", nil)
	req.Header.Set("Authorization", "Bearer test-token")
	rec := httptest.NewRecorder()
	Handler(svc, "test-token").ServeHTTP(rec, req)
	var resp wireResponse
	if rec.Code != http.StatusOK || json.Unmarshal(rec.Body.Bytes(), &resp) != nil || resp.Interval != Interval4h || len(resp.Bars) != 2 {
		t.Fatalf("HTTP %d %s", rec.Code, rec.Body.String())
	}
	b := resp.Bars[0]
	if b.Time != stamp(start) || b.Status != StatusIncomplete || b.MinutesExpected != 240 || b.MinutesPresent == nil || *b.MinutesPresent != 3 ||
		b.Open == nil || *b.Open != "10" || b.High == nil || *b.High != "13" || b.Low == nil || *b.Low != "2.5" ||
		b.Close == nil || *b.Close != "13" || b.Volume == nil || *b.Volume != "0.300000000000000001" ||
		b.Value == nil || *b.Value != "25.5" || b.Stored || b.Source != nil || b.Store != nil {
		t.Fatalf("unexpected aggregate: %s", rec.Body.String())
	}
	empty := resp.Bars[1]
	if empty.Time != stamp(start.Add(4*time.Hour)) || empty.Status != StatusIncomplete || empty.MinutesExpected != 240 ||
		empty.MinutesPresent == nil || *empty.MinutesPresent != 0 || empty.Open != nil {
		t.Fatalf("unexpected empty aggregate: %s", rec.Body.String())
	}
}

func TestAggregateUsesSameMinuteBudgetForBothWidths(t *testing.T) {
	start := t0.Truncate(24 * time.Hour)
	now := start.Add(48 * time.Hour)
	a := testAdapter(nil)
	a.MaxBars = 1440
	svc := newService(t, Config{Now: func() time.Time { return now }}, a)
	for _, tc := range []struct {
		interval Interval
		want     int
	}{{Interval1h, 24}, {Interval4h, 6}} {
		q := query(start, start.Add(24*time.Hour))
		q.Interval = tc.interval
		resp, err := svc.Bars(t.Context(), q)
		if err != nil || len(resp.Bars) != tc.want {
			t.Fatalf("%s: %+v, %v", tc.interval, resp, err)
		}
		q.To = q.To.Add(time.Second)
		if _, err := svc.Bars(t.Context(), q); !errors.Is(err, ErrInvalid) {
			t.Fatalf("%s: wanted budget rejection, got %v", tc.interval, err)
		}
		q.From = start.Add(time.Second)
		if resp, err := svc.Bars(t.Context(), q); err != nil || !resp.Bars[0].Time.Equal(start.Add(aggregateWidth(tc.interval))) {
			t.Fatalf("%s: bucket start outside [from, to): %+v, %v", tc.interval, resp, err)
		}
	}
}

func TestAggregateCompleteAndLiveCounts(t *testing.T) {
	start := t0.Truncate(time.Hour)
	rows := make([]Bar, 60)
	for i := range rows {
		rows[i] = bar(start.Add(time.Duration(i)*time.Minute), "2", "research")
	}
	rows[25].Value = ""
	history := &fakeStore{read: StoredRead{Bars: rows}}
	now := start.Add(2 * time.Hour)
	svc := newService(t, Config{History: history, Now: func() time.Time { return now }}, testAdapter(nil))
	q := query(start, start.Add(time.Minute))
	q.Interval = Interval1h
	resp, err := svc.Bars(t.Context(), q)
	if err != nil || len(resp.Bars) != 1 {
		t.Fatalf("got %+v, %v", resp, err)
	}
	b := resp.Bars[0]
	if b.Status != StatusConfirmed || b.MinutesPresent != 60 || b.MinutesExpected != 60 || b.Bar.Volume != "60" || b.Bar.Value != "" {
		t.Fatalf("complete bucket: %+v (%+v)", b, b.Bar)
	}
	now = start.Add(5 * time.Minute)
	resp, err = svc.Bars(t.Context(), q)
	if err != nil || len(resp.Bars) != 1 || resp.Bars[0].Status != StatusIncomplete ||
		resp.Bars[0].MinutesPresent != 4 || resp.Bars[0].MinutesExpected != 60 {
		t.Fatalf("live bucket: %+v, %v", resp, err)
	}
}
