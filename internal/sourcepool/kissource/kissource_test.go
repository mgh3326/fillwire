package kissource

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/mgh3326/fillwire/internal/marketminute"
	"github.com/mgh3326/fillwire/internal/sourcepool"
)

type reader func(marketminute.Target) marketminute.FetchResult

func (r reader) Fetch(_ context.Context, target marketminute.Target) marketminute.FetchResult {
	return r(target)
}

// KISHost makes the test reader stand for the live host.
func (reader) KISHost() string { return marketminute.DefaultHost }

func TestFetchKeepsKISRowsInsideTheWindowAndMarksLocalFailures(t *testing.T) {
	calendar, err := marketminute.LoadCalendar([]byte(`{}`))
	if err != nil {
		t.Fatal(err)
	}
	s := func(v string) *string { return &v }
	var asked marketminute.Target
	source := &Source{Calendar: calendar, Clock: func() time.Time { return time.Date(2026, 11, 30, 1, 0, 0, 0, time.UTC) },
		Reader: reader(func(target marketminute.Target) marketminute.FetchResult {
			asked = target
			return marketminute.FetchResult{StatusCode: 200, Rows: []marketminute.FrameRow{
				{DateTime: "2026-11-30 09:01", Open: s("2"), High: s("2"), Low: s("2"), Close: s("2"), Volume: s("2"), Value: s("20")},
				{DateTime: "2026-11-30 09:00", Open: s("1"), High: s("1"), Low: s("1"), Close: s("1"), Volume: s("1"), Value: s("10")},
			}}
		})}
	item := sourcepool.Item{Pool: sourcepool.PoolNXT, Symbol: "005930", Venue: "NTX",
		From: time.Date(2026, 11, 30, 0, 1, 0, 0, time.UTC), To: time.Date(2026, 11, 30, 0, 30, 0, 0, time.UTC)}
	result := source.Fetch(context.Background(), item)
	if result.Err != nil {
		t.Fatal(result.Err)
	}
	if asked != (marketminute.Target{Market: "kr", Symbol: "005930", Venue: "NTX"}) {
		t.Fatalf("asked %+v", asked)
	}
	if len(result.Bars) != 1 || result.Bars[0].Close != "2" || result.Bars[0].Source != sourcepool.SourceKIS {
		t.Fatalf("bars %+v, want only the 09:01 bar", result.Bars)
	}
	source.Reader = reader(func(marketminute.Target) marketminute.FetchResult {
		return marketminute.FetchResult{Err: marketminute.ErrTokenUnavailable}
	})
	if result := source.Fetch(context.Background(), item); !result.Local {
		t.Fatalf("a missing token must be a local failure: %+v", result)
	}
	if source.Host() != sourcepool.HostLive || len(source.Pools()) != 6 {
		t.Fatal("KIS must be the live reference for every pool")
	}
}

func TestFetchMarksWindowsTheTrailingPageCannotCover(t *testing.T) {
	calendar, _ := marketminute.LoadCalendar([]byte(`{}`))
	s := func(v string) *string { return &v }
	now := time.Date(2026, 11, 30, 2, 0, 0, 0, time.UTC) // 11:00 KST
	full := make([]marketminute.FrameRow, 30)
	for index := range full {
		label := time.Date(2026, 11, 30, 10, 30+index%30, 0, 0, time.FixedZone("KST", 9*3600)).Format("2006-01-02 15:04")
		full[index] = marketminute.FrameRow{DateTime: label, Open: s("1"), High: s("1"), Low: s("1"), Close: s("1"), Volume: s("1"), Value: s("1")}
	}
	source := &Source{Calendar: calendar, Clock: func() time.Time { return now },
		Reader: reader(func(marketminute.Target) marketminute.FetchResult {
			return marketminute.FetchResult{StatusCode: 200, Rows: full}
		})}
	cases := map[string]struct {
		from time.Time
		want bool
	}{
		"yesterday":               {now.Add(-24 * time.Hour), true},
		"full page starts later":  {time.Date(2026, 11, 30, 0, 0, 0, 0, time.UTC), true},
		"page reaches the window": {time.Date(2026, 11, 30, 1, 30, 0, 0, time.UTC), false},
	}
	for name, tc := range cases {
		item := sourcepool.Item{Pool: sourcepool.PoolKRXRegular, Symbol: "005930", Venue: "KRX", From: tc.from, To: now}
		if got := source.Fetch(context.Background(), item).Incomplete; got != tc.want {
			t.Errorf("%s: Incomplete = %v, want %v", name, got, tc.want)
		}
	}
}

func TestHostComesFromTheReadersDestination(t *testing.T) {
	cases := map[string]struct {
		reader marketminute.Reader
		want   sourcepool.Host
	}{
		"live client":           {&marketminute.Client{}, sourcepool.HostLive},
		"explicit live client":  {&marketminute.Client{Host: marketminute.DefaultHost}, sourcepool.HostLive},
		"paper client":          {&marketminute.Client{Host: marketminute.MockHost}, sourcepool.HostMock},
		"loopback client":       {&marketminute.Client{Host: "http://127.0.0.1:9"}, sourcepool.HostMock},
		"reader without a host": {silentReader{}, sourcepool.HostMock},
	}
	for name, tc := range cases {
		source := &Source{Reader: tc.reader}
		if got := source.Host(); got != tc.want {
			t.Errorf("%s: Host = %s, want %s", name, got, tc.want)
		}
	}
	paper := &Source{Reader: &marketminute.Client{Host: marketminute.MockHost}}
	gate, err := sourcepool.NewGate(nil, []sourcepool.Source{paper}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if gate.Admitted(paper, sourcepool.PoolKRXRegular) {
		t.Fatal("a paper-host KIS reader was admitted as the reference")
	}
	calendar, _ := marketminute.LoadCalendar([]byte(`{}`))
	paper.Calendar = calendar
	item := sourcepool.Item{Pool: sourcepool.PoolKRXRegular, Symbol: "005930", Venue: "KRX", From: time.Unix(0, 0), To: time.Unix(60, 0)}
	if result := paper.Fetch(context.Background(), item); !errors.Is(result.Err, ErrNotLive) {
		t.Fatalf("a paper-host Fetch: %+v", result)
	}
}

type silentReader struct{}

func (silentReader) Fetch(context.Context, marketminute.Target) marketminute.FetchResult {
	return marketminute.FetchResult{}
}

func TestAHistoricalUSWindowAShortTrailingPageCannotProveIsIncomplete(t *testing.T) {
	calendar, _ := marketminute.LoadCalendar([]byte(`{}`))
	s := func(v string) *string { return &v }
	now := time.Date(2026, 11, 30, 15, 0, 0, 0, time.UTC) // 10:00 ET Monday
	// Today's short page: 20 rows from 09:40 ET.
	rows := make([]marketminute.FrameRow, 20)
	for index := range rows {
		label := time.Date(2026, 11, 30, 9, 40+index, 0, 0, marketminute.Eastern).Format("2006-01-02 15:04")
		rows[index] = marketminute.FrameRow{DateTime: label, Open: s("1"), High: s("1"), Low: s("1"), Close: s("1"), Volume: s("1"), Value: s("1")}
	}
	source := &Source{Calendar: calendar, Clock: func() time.Time { return now },
		Reader: reader(func(marketminute.Target) marketminute.FetchResult {
			return marketminute.FetchResult{StatusCode: 200, Rows: rows}
		})}
	friday := sourcepool.Item{Pool: sourcepool.PoolUSRegular, Symbol: "AAPL", Venue: "NASD",
		From: time.Date(2026, 11, 27, 14, 30, 0, 0, time.UTC), To: time.Date(2026, 11, 27, 21, 0, 0, 0, time.UTC)}
	if result := source.Fetch(context.Background(), friday); !result.Incomplete || len(result.Bars) != 0 {
		t.Fatalf("a Friday backfill from Monday's short page: %+v", result)
	}
	today := sourcepool.Item{Pool: sourcepool.PoolUSRegular, Symbol: "AAPL", Venue: "NASD",
		From: time.Date(2026, 11, 30, 14, 30, 0, 0, time.UTC), To: now}
	if result := source.Fetch(context.Background(), today); result.Incomplete {
		t.Fatalf("today's window from a short page is complete: %+v", result)
	}
}

func TestFetchStampsEveryBarWithThePageReceipt(t *testing.T) {
	calendar, err := marketminute.LoadCalendar([]byte(`{}`))
	if err != nil {
		t.Fatal(err)
	}
	s := func(v string) *string { return &v }
	// The first clock read closes bars (before the request); the second is the
	// page receipt, which the bars carry as their first-receipt evidence.
	before := time.Date(2026, 11, 30, 1, 0, 0, 0, time.UTC)
	reads := []time.Time{before, before.Add(2 * time.Second)}
	next := 0
	source := &Source{Calendar: calendar,
		Clock: func() time.Time { at := reads[min(next, len(reads)-1)]; next++; return at },
		Reader: reader(func(marketminute.Target) marketminute.FetchResult {
			return marketminute.FetchResult{StatusCode: 200, Rows: []marketminute.FrameRow{
				{DateTime: "2026-11-30 09:00", Open: s("1"), High: s("1"), Low: s("1"), Close: s("1"), Volume: s("1"), Value: s("10")},
			}}
		})}
	item := sourcepool.Item{Pool: sourcepool.PoolKRXRegular, Symbol: "005930", Venue: "KRX",
		From: time.Date(2026, 11, 30, 0, 0, 0, 0, time.UTC), To: time.Date(2026, 11, 30, 0, 30, 0, 0, time.UTC)}
	result := source.Fetch(context.Background(), item)
	if result.Err != nil || len(result.Bars) != 1 {
		t.Fatalf("result %+v", result)
	}
	if got := result.Bars[0].ReceivedAt; !got.Equal(before.Add(2 * time.Second)) {
		t.Fatalf("ReceivedAt = %v, want the clock read after the page came back", got)
	}
}
