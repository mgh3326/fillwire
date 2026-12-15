package ussrc_test

import (
	"testing"
	"time"

	"github.com/mgh3326/fillwire/internal/chartapi"
	"github.com/mgh3326/fillwire/internal/chartapi/ussrc"
)

func TestAggregateUSAnchorsAtSessionStartOnEarlyClose(t *testing.T) {
	adapter := func(session string) chartapi.Adapter {
		return chartapi.Adapter{
			Market: "us", Venue: "NASD", Interval: chartapi.Interval1m,
			Session: session, SessionParam: session == "", MaxBars: 1440, Symbol: ussrc.Symbol,
			Schedule: ussrc.MinuteSchedule{Calendar: mustCalendar(t), Session: session},
		}
	}
	reg, err := chartapi.NewRegistry(adapter(""), adapter(chartapi.SessionPost))
	if err != nil {
		t.Fatal(err)
	}
	svc, err := chartapi.New(chartapi.Config{Registry: reg, Now: func() time.Time {
		return at(t, "2026-12-26T00:00:00Z")
	}})
	if err != nil {
		t.Fatal(err)
	}
	q := chartapi.Query{
		Market: "us", Venue: "NASD", Symbol: "AAPL", Interval: chartapi.Interval4h,
		From: at(t, "2026-12-24T12:00:00Z"), To: at(t, "2026-12-25T00:00:00Z"),
	}
	for _, tc := range []struct {
		session, start string
		want           int
	}{
		{chartapi.SessionRegular, "2026-12-24T14:30:00Z", 210},
		{chartapi.SessionPost, "2026-12-24T18:00:00Z", 240},
	} {
		q.Session = tc.session
		resp, err := svc.Bars(t.Context(), q)
		if err != nil || len(resp.Bars) != 1 {
			t.Fatalf("%s: %+v, %v", tc.session, resp, err)
		}
		b := resp.Bars[0]
		if !b.Time.Equal(at(t, tc.start)) || b.MinutesExpected != tc.want || b.Status != chartapi.StatusIncomplete {
			t.Fatalf("%s: %+v", tc.session, b)
		}
	}
}
