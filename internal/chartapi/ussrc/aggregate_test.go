package ussrc_test

import (
	"errors"
	"strings"

	"testing"
	"time"

	"github.com/mgh3326/fillwire/internal/chartapi"
	"github.com/mgh3326/fillwire/internal/chartapi/ussrc"
	"github.com/mgh3326/fillwire/internal/marketminute"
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

func TestDayMarketAggregateCountsMinuteStartsInPartialTail(t *testing.T) {
	cal, err := marketminute.LoadCalendar([]byte(`{"us_day_market":[{"start":"2026-12-11T01:00:00Z","end":"2026-12-11T02:00:30Z"}]}`))
	if err != nil {
		t.Fatal(err)
	}
	for _, budget := range []int{61, 60} {
		reg, err := chartapi.NewRegistry(chartapi.Adapter{
			Market: "us", Venue: "BAQ", Interval: chartapi.Interval1m, MaxBars: budget, Symbol: ussrc.Symbol,
			Schedule: ussrc.MinuteSchedule{Calendar: cal, Day: true},
		})
		if err != nil {
			t.Fatal(err)
		}
		svc, err := chartapi.New(chartapi.Config{Registry: reg, Now: func() time.Time {
			return at(t, "2026-12-11T04:00:00Z")
		}})
		if err != nil {
			t.Fatal(err)
		}
		resp, err := svc.Bars(t.Context(), chartapi.Query{
			Market: "us", Venue: "BAQ", Symbol: "AAPL", Interval: chartapi.Interval1h,
			From: at(t, "2026-12-11T01:00:00Z"), To: at(t, "2026-12-11T03:00:00Z"),
		})
		if budget == 60 {
			if !errors.Is(err, chartapi.ErrInvalid) || !strings.Contains(err.Error(), "aggregated range") {
				t.Fatalf("wanted aggregate budget rejection, got %v", err)
			}
			continue
		}
		if err != nil || len(resp.Bars) != 2 || resp.Bars[0].MinutesExpected != 60 ||
			resp.Bars[1].MinutesExpected != 1 || resp.Bars[1].Status != chartapi.StatusIncomplete {
			t.Fatalf("wanted 60 starts and a one-minute incomplete tail, got %+v, %v", resp, err)
		}
	}
}
