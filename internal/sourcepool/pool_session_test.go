package sourcepool

import (
	"context"
	"strconv"
	"testing"
	"time"

	"github.com/mgh3326/fillwire/internal/marketminute"
)

func TestUSPreAndPostPoolsAcceptOnlyTheirVenuesAndSegments(t *testing.T) {
	if got := Pools(); len(got) != 6 || got[4] != PoolUSPre || got[5] != PoolUSPost {
		t.Fatalf("Pools() = %v, want the six pools with us_pre and us_post last", got)
	}
	for _, tc := range []struct {
		pool    Pool
		segment string
	}{{PoolUSPre, marketminute.SegmentUSPre}, {PoolUSPost, marketminute.SegmentUSPost}} {
		if tc.pool.Market() != "us" || !tc.pool.Valid() {
			t.Errorf("%s: market %q valid %v", tc.pool, tc.pool.Market(), tc.pool.Valid())
		}
		for _, venue := range []string{"NASD", "NYSE", "AMEX"} {
			if !tc.pool.AcceptsVenue(venue) {
				t.Errorf("%s refuses %s", tc.pool, venue)
			}
		}
		for _, venue := range []string{"BAQ", "BAY", "BAA", "KRX", "NTX", "KIS_DAY"} {
			if tc.pool.AcceptsVenue(venue) {
				t.Errorf("%s accepts %s", tc.pool, venue)
			}
		}
		for _, segment := range []string{
			marketminute.SegmentUSPre, marketminute.SegmentUSRegular, marketminute.SegmentUSPost,
			marketminute.SegmentUSDay, marketminute.SegmentUnknown,
		} {
			if got, want := tc.pool.AcceptsSegment(segment), segment == tc.segment; got != want {
				t.Errorf("%s.AcceptsSegment(%s) = %v, want %v", tc.pool, segment, got, want)
			}
		}
	}
	// The regular pool still refuses the extended-hours segments.
	for _, segment := range []string{marketminute.SegmentUSPre, marketminute.SegmentUSPost} {
		if PoolUSRegular.AcceptsSegment(segment) {
			t.Errorf("us_regular accepts %s", segment)
		}
	}
	item := Item{Pool: PoolUSPre, Symbol: "AAPL", Venue: "BAQ", From: day0, To: day0.Add(time.Minute)}
	if item.Validate() == nil {
		t.Error("a day-market venue in the us_pre pool validated")
	}
}

func TestRunnerKeepsOnlyThePoolsSegmentOfAUSVenue(t *testing.T) {
	from := time.Date(2026, 12, 11, 20, 58, 0, 0, time.UTC) // 15:58 ET: two regular minutes, then post
	for _, tc := range []struct {
		pool    Pool
		segment string
		wantAt  []time.Time
	}{
		{PoolUSPost, marketminute.SegmentUSPost, []time.Time{from.Add(2 * time.Minute), from.Add(3 * time.Minute)}},
		{PoolUSPre, marketminute.SegmentUSPre, nil},
	} {
		kis := &fakeSource{name: SourceKIS, pools: Pools(), fetch: func(_ context.Context, item Item) Result {
			var bars []marketminute.Bar
			for i := range 4 {
				at := from.Add(time.Duration(i) * time.Minute)
				segment := marketminute.SegmentUSRegular
				if i >= 2 {
					segment = marketminute.SegmentUSPost
				}
				price := strconv.Itoa(100 + i)
				bars = append(bars, marketminute.Bar{TimeUTC: at, SessionDate: marketminute.SessionDate("us", at), Symbol: item.Symbol, Venue: item.Venue,
					SessionSegment: segment, Source: SourceKIS, Open: price, High: price, Low: price, Close: price, Volume: "1"})
			}
			return Result{StatusCode: 200, Bars: bars}
		}}
		sink := &memorySink{}
		runner := newRunner(t, admitAll(t, kis), sink, kis)
		items := []Item{{Pool: tc.pool, Symbol: "AAPL", Venue: "NASD", From: from, To: from.Add(4 * time.Minute)}}
		if _, err := runner.Run(context.Background(), tc.pool, items); err != nil {
			t.Fatalf("%s: %v", tc.pool, err)
		}
		if len(sink.bars) != len(tc.wantAt) {
			t.Fatalf("%s kept %d bars, want %d", tc.pool, len(sink.bars), len(tc.wantAt))
		}
		for i, bar := range sink.bars {
			if !bar.TimeUTC.Equal(tc.wantAt[i]) || bar.SessionSegment != tc.segment {
				t.Errorf("%s bar %d = %v %s, want %v %s", tc.pool, i, bar.TimeUTC, bar.SessionSegment, tc.wantAt[i], tc.segment)
			}
		}
	}
}
