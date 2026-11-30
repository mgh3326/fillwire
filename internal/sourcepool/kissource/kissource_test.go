package kissource

import (
	"context"
	"testing"
	"time"

	"github.com/mgh3326/fillwire/internal/marketminute"
	"github.com/mgh3326/fillwire/internal/sourcepool"
)

type reader func(marketminute.Target) marketminute.FetchResult

func (r reader) Fetch(_ context.Context, target marketminute.Target) marketminute.FetchResult {
	return r(target)
}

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
	if source.Host() != sourcepool.HostLive || len(source.Pools()) != 4 {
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
