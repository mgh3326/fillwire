package main

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/mgh3326/fillwire/internal/bracketexec"
	"github.com/mgh3326/fillwire/internal/bracketjournal"
	"github.com/mgh3326/fillwire/internal/bracketplan"
	"github.com/mgh3326/fillwire/internal/kisread"
	"github.com/mgh3326/fillwire/internal/marketminute"
)

func previewFixture(t *testing.T, calendarJSON string) (bracketplan.Plan, *marketminute.Calendar) {
	t.Helper()
	list, _, err := planSource("testdata/plans.json", "")
	if err != nil {
		t.Fatal(err)
	}
	response, err := list(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	calendar, err := marketminute.LoadCalendar([]byte(calendarJSON))
	if err != nil {
		t.Fatal(err)
	}
	return response.Plans[0], calendar
}

func TestDryRunPreviewsOnlyActiveSymbolsAndRefreshesOnNextTick(t *testing.T) {
	p, calendar := previewFixture(t, `{}`)
	another := p
	another.ID = "f00c0012-7a48-4471-8c6a-783af9890784"
	superseded := p
	superseded.Version = p.Version - 1
	refused := another
	refused.ID, refused.Account, refused.Symbol = "f00c0012-7a48-4471-8c6a-783af9890785", "kis_live", "000660"
	rows, _ := bracketexec.Evaluate([]bracketplan.Plan{superseded, p, another, refused}, nil, fixtureTime())
	calls := 0
	read := func(_ context.Context, symbol string, now func() time.Time) (kisread.Orderbook, error) {
		calls++
		if symbol != "005930" {
			t.Fatalf("quoted refused symbol %s", symbol)
		}
		if calls > 1 {
			return kisread.Orderbook{}, errors.New("broker unavailable")
		}
		return kisread.Orderbook{Bid: 70900, Ask: 71000, At: now()}, nil
	}
	for i, want := range []string{"would_enter", "wait"} {
		previews, err := previewPlans(t.Context(), rows, read, calendar, fixtureTime)
		if err != nil || len(previews) != 2 || previews[0].Kind != want || previews[1].Kind != want || calls != i+1 {
			t.Fatalf("tick %d: %+v, calls %d, %v", i, previews, calls, err)
		}
		if i == 1 && (previews[0].Reason != "quote_read_failed" || previews[0].QuoteAt != nil) {
			t.Fatalf("failed read reused a previous tick's book: %+v", previews[0])
		}
		var output bytes.Buffer
		printDecisions(&output, rows, nil, previews)
		if strings.Count(output.String(), want+" plan_id") != 2 || strings.Count(output.String(), "refused plan_id") != 2 {
			t.Fatalf("wrong printed decisions: %s", &output)
		}
	}
}

func TestDryRunRechecksExpiryAfterQuoteAndSkipsClosedDays(t *testing.T) {
	p, calendar := previewFixture(t, `{}`)
	p.Entry.Trigger = "none"
	p.ValidUntil = fixtureTime().Add(3 * time.Second).Format(time.RFC3339)
	rows, _ := bracketexec.Evaluate([]bracketplan.Plan{p}, nil, fixtureTime())
	now := fixtureTime()
	read := func(context.Context, string, func() time.Time) (kisread.Orderbook, error) {
		now = now.Add(3 * time.Second)
		return kisread.Orderbook{Bid: 70900, Ask: 71000, At: now}, nil
	}
	previews, err := previewPlans(t.Context(), rows, read, calendar, func() time.Time { return now })
	if err != nil || len(previews) != 1 || previews[0].Kind != "wait" || previews[0].Reason != "entry_expired" {
		t.Fatalf("quote completed at exact expiry: %+v, %v", previews, err)
	}
	_, calendar = previewFixture(t, `{"kr_closed":["2026-12-21"]}`)
	now = fixtureTime()
	previews, err = previewPlans(t.Context(), rows, read, calendar, func() time.Time { return now })
	if err != nil || len(previews) != 1 || !now.Equal(fixtureTime()) || previews[0].Reason != "krx_session_closed" {
		t.Fatalf("closed day preview: %+v, current %s, %v", previews, now, err)
	}
}

func TestDryRunPreviewsExitsOnlyFromRecordedOrders(t *testing.T) {
	p, calendar := previewFixture(t, `{}`)
	plan, err := bracketexec.ParsePlan(p)
	if err != nil {
		t.Fatal(err)
	}
	hash, err := p.SHA256()
	if err != nil {
		t.Fatal(err)
	}
	rows, _ := bracketexec.Evaluate([]bracketplan.Plan{p}, []bracketjournal.PlanRecord{
		{Key: plan.Key, SHA256: hash, Claimed: true},
	}, fixtureTime())
	if len(rows) != 1 || !rows[0].Claimed || rows[0].Refusal == nil {
		t.Fatalf("claimed plan lost its entry refusal: %+v", rows)
	}
	rows[0].Orders, err = previewOrders([]bracketjournal.OrderEvidence{
		{Leg: bracketjournal.Entry, Status: bracketjournal.Filled, Filled: "1.00"},
	}, plan)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		bid  int64
		kind string
	}{
		{70900, "would_place_target"},
		{69000, "would_stop"},
	} {
		read := func(_ context.Context, _ string, now func() time.Time) (kisread.Orderbook, error) {
			return kisread.Orderbook{Bid: tc.bid, Ask: tc.bid + 100, At: now()}, nil
		}
		previews, err := previewPlans(t.Context(), rows, read, calendar, fixtureTime)
		if err != nil || len(previews) != 1 || previews[0].Kind != tc.kind || previews[0].Quantity != 1 {
			t.Fatalf("exit preview: %+v, %v", previews, err)
		}
	}
}
