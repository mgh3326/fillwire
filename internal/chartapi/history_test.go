package chartapi

import (
	"strings"
	"testing"
	"time"
)

func TestMinuteHistoryPrecedesREST(t *testing.T) {
	now := minute(10)
	operational := &fakeStore{read: StoredRead{Bars: []Bar{bar(minute(0), "10", "pi")}}}
	historical := bar(minute(2), "20", "archive_vendor")
	historical.Closed = false // the history contract treats returned rows as confirmed
	history := &fakeStore{read: StoredRead{Bars: []Bar{bar(minute(0), "99", "duplicate"), historical}}}
	fetch := &fakeFetcher{result: Fetched{AsOf: now, Bars: []Bar{
		bar(minute(1), "11", "rest_vendor"), bar(minute(2), "99", "duplicate"), bar(minute(3), "13", "rest_vendor"),
	}}}
	writer := &fakeWriter{mode: WriteShadow}
	svc := newService(t, Config{Store: operational, History: history, Writer: writer, Now: func() time.Time { return now }}, testAdapter(fetch))
	resp, err := svc.Bars(t.Context(), query(minute(0), minute(4)))
	if err != nil {
		t.Fatal(err)
	}
	got := encodeResponse(resp).Bars
	for i, want := range []struct{ store, source, close string }{
		{"operational", "pi", "10"}, {"rest", "rest_vendor", "11"}, {"history", "archive_vendor", "20"}, {"rest", "rest_vendor", "13"},
	} {
		row := got[i]
		if row.Status != StatusConfirmed || row.Store == nil || *row.Store != want.store ||
			row.Stored != (want.store != "rest") || row.Source == nil || *row.Source != want.source || row.Close == nil || *row.Close != want.close {
			t.Fatalf("minute %d = %+v, want %+v", i, row, want)
		}
	}
	wrote := writer.bars()
	if history.reads != 1 || fetch.calls.Load() != 1 || len(wrote) != 2 || !wrote[0].Time.Equal(minute(1)) || !wrote[1].Time.Equal(minute(3)) {
		t.Fatalf("history reads=%d REST calls=%d writer=%+v", history.reads, fetch.calls.Load(), wrote)
	}
}

func TestHistoryFullHitSkipsRESTAndDailySkipsHistory(t *testing.T) {
	now := minute(1440)
	history := &fakeStore{read: StoredRead{Bars: []Bar{bar(minute(0), "21", "research")}}}
	fetch := &fakeFetcher{result: Fetched{AsOf: now}}
	daily := testAdapter(fetch)
	daily.Interval = Interval1d
	daily.Schedule = Continuous{Step: 24 * time.Hour, FinalAfterOpen: 24 * time.Hour}
	svc := newService(t, Config{History: history, Now: func() time.Time { return now }}, testAdapter(fetch), daily)
	resp, err := svc.Bars(t.Context(), query(minute(0), minute(1)))
	if err != nil || resp.Fill.State != FillNone || fetch.calls.Load() != 0 || resp.Bars[0].Store != "history" {
		t.Fatalf("history hit: %+v, %v", resp, err)
	}
	q := query(t0.Truncate(24*time.Hour), minute(1))
	q.Interval = Interval1d
	if _, err := svc.Bars(t.Context(), q); err != nil || history.reads != 1 || fetch.calls.Load() != 1 {
		t.Fatalf("daily: history reads=%d REST calls=%d, %v", history.reads, fetch.calls.Load(), err)
	}
}

func TestHistoryFailureDoesNotStartREST(t *testing.T) {
	now := minute(10)
	fetch := &fakeFetcher{}
	history := &fakeStore{err: ErrStore}
	svc := newService(t, Config{History: history, Now: func() time.Time { return now }}, testAdapter(fetch))
	_, err := svc.Bars(t.Context(), query(minute(0), minute(1)))
	if err == nil || !strings.Contains(err.Error(), "history") || fetch.calls.Load() != 0 {
		t.Fatalf("got %v and %d REST calls", err, fetch.calls.Load())
	}
}

func TestOperationalNoTradeDoesNotDependOnHistory(t *testing.T) {
	now := minute(10)
	history := &fakeStore{err: ErrStore}
	fetch := &fakeFetcher{}
	op := &fakeStore{read: StoredRead{NoTrade: []Range{{From: minute(0), Until: minute(1)}}}}
	svc := newService(t, Config{Store: op, History: history, Now: func() time.Time { return now }}, testAdapter(fetch))
	resp, err := svc.Bars(t.Context(), query(minute(0), minute(1)))
	if err != nil || len(resp.Bars) != 1 || resp.Bars[0].Status != StatusNoTrade ||
		history.reads != 0 || fetch.calls.Load() != 0 {
		t.Fatalf("got %+v, %v, history calls=%d REST calls=%d", resp, err, history.reads, fetch.calls.Load())
	}
}
