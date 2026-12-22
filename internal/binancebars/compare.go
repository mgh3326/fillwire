package binancebars

import (
	"context"
	"fmt"
	"math/big"
	"sort"
	"time"
)

// RefRow is one stored crypto_candles_1m row of the reference writer.
type RefRow struct {
	Time        time.Time
	Open        string
	High        string
	Low         string
	Close       string
	BaseVolume  string
	QuoteVolume *string
	TradeCount  *int64
	Source      string
	IngestedAt  time.Time
}

// RefRows reads stored rows of one instrument in [from, to), optionally only
// from the given sources.
func RefRows(ctx context.Context, q Querier, instrumentID int64, from, to time.Time, sources []string) ([]RefRow, error) {
	if sources == nil {
		sources = []string{}
	}
	var out []RefRow
	err := q.Query(ctx, sqlRefRows, []any{instrumentID, from.UTC(), queryEnd(to), sources}, func(scan func(...any) error) error {
		var r RefRow
		if err := scan(&r.Time, &r.Open, &r.High, &r.Low, &r.Close, &r.BaseVolume, &r.QuoteVolume, &r.TradeCount, &r.Source, &r.IngestedAt); err != nil {
			return err
		}
		r.Time, r.IngestedAt = r.Time.UTC(), r.IngestedAt.UTC()
		out = append(out, r)
		return nil
	})
	return out, err
}

// queryEnd rounds the exclusive window end up to the next microsecond, the
// precision the driver sends. Cutting it down would drop a row at the boundary
// (time < end) that CompareSeries keeps on the fillwire side.
func queryEnd(t time.Time) time.Time {
	t = t.UTC()
	if r := t.Nanosecond() % 1000; r != 0 {
		t = t.Add(time.Duration(1000 - r))
	}
	return t
}

// RefFromBar turns a bar into a reference row (for a shadow-vs-shadow run or a
// fixture); IngestedAt is the bar's receipt time.
func RefFromBar(b Bar) RefRow {
	q, n := b.QuoteVolume, b.TradeCount
	return RefRow{Time: b.OpenTime, Open: b.Open, High: b.High, Low: b.Low, Close: b.Close,
		BaseVolume: b.BaseVolume, QuoteVolume: &q, TradeCount: &n, Source: b.Source, IngestedAt: b.ReceivedAt}
}

// Latency summarises receipt time minus bar close (open + 1 minute).
type Latency struct {
	Count int   `json:"count"`
	P50ms int64 `json:"p50_ms"`
	P95ms int64 `json:"p95_ms"`
	MaxMs int64 `json:"max_ms"`
}

func latencyOf(d []time.Duration) Latency {
	if len(d) == 0 {
		return Latency{}
	}
	sort.Slice(d, func(i, j int) bool { return d[i] < d[j] })
	at := func(p float64) int64 { return d[int(p*float64(len(d)-1)+0.5)].Milliseconds() }
	return Latency{Count: len(d), P50ms: at(0.5), P95ms: at(0.95), MaxMs: d[len(d)-1].Milliseconds()}
}

// Gap is a run of minutes [From, To] with no row.
type Gap struct {
	From    string `json:"from"`
	To      string `json:"to"`
	Minutes int    `json:"minutes"`
}

// Mismatch is one minute where both sides have a row that differs.
type Mismatch struct {
	Time   string   `json:"time"`
	Fields []string `json:"fields"`
	Fill   []string `json:"fillwire"`
	Ref    []string `json:"reference"`
}

// SeriesReport compares one (venue, symbol) series over the window.
type SeriesReport struct {
	Venue        Venue      `json:"venue"`
	Symbol       string     `json:"symbol"`
	Minutes      int        `json:"minutes"`
	FillRows     int        `json:"fillwire_rows"`
	RefRows      int        `json:"reference_rows"`
	Matched      int        `json:"matched"`
	Mismatched   int        `json:"mismatched"`
	OnlyFill     int        `json:"only_fillwire"`
	OnlyRef      int        `json:"only_reference"`
	FillGaps     []Gap      `json:"fillwire_gaps"`
	RefGaps      []Gap      `json:"reference_gaps"`
	FillLatency  Latency    `json:"fillwire_latency_after_close"`
	RefLatency   Latency    `json:"reference_latency_after_close"`
	Mismatches   []Mismatch `json:"mismatches,omitempty"`
	FillSources  []string   `json:"fillwire_sources"`
	RefSources   []string   `json:"reference_sources"`
	OHLCVEqual   bool       `json:"ohlcv_equal"`
	NoMissingRow bool       `json:"no_missing_rows"`
	// Inconclusive is set when no minute had a row on both sides, so
	// OHLCVEqual proves nothing for this series.
	Inconclusive bool `json:"inconclusive"`
}

// maxMismatches bounds the detail kept per series.
const maxMismatches = 20

func numEqual(a, b string) bool {
	x, ok1 := new(big.Rat).SetString(a)
	y, ok2 := new(big.Rat).SetString(b)
	return ok1 && ok2 && x.Cmp(y) == 0
}

// CompareSeries compares fillwire bars with reference rows of one series over
// [from, to) exactly as given. Decimals are compared by value, so "1.50"
// equals "1.5". Rows outside the window or of another fillwire series are
// ignored. On either side the first row of a minute counts and later
// duplicates (re-appended shadow rows) are dropped. Gaps are counted on the
// minute grid starting at the first minute open at or after from.
func CompareSeries(venue Venue, symbol string, fill []Bar, ref []RefRow, from, to time.Time) SeriesReport {
	from, to = from.UTC(), to.UTC()
	gridFrom := from.Truncate(time.Minute)
	if gridFrom.Before(from) {
		gridFrom = gridFrom.Add(time.Minute)
	}
	rep := SeriesReport{Venue: venue, Symbol: symbol}
	for t := gridFrom; t.Before(to); t = t.Add(time.Minute) {
		rep.Minutes++
	}
	fills := map[time.Time]Bar{}
	sources := map[string]bool{}
	var fillLat, refLat []time.Duration
	for _, b := range fill {
		if b.Venue != venue || b.Symbol != symbol || b.OpenTime.Before(from) || !b.OpenTime.Before(to) {
			continue
		}
		if _, dup := fills[b.OpenTime]; dup {
			continue
		}
		fills[b.OpenTime] = b
		sources[b.Source] = true
		fillLat = append(fillLat, b.ReceivedAt.Sub(b.OpenTime.Add(time.Minute)))
	}
	refs := map[time.Time]RefRow{}
	refSources := map[string]bool{}
	for _, r := range ref {
		if r.Time.Before(from) || !r.Time.Before(to) {
			continue
		}
		if _, dup := refs[r.Time]; dup {
			continue
		}
		refs[r.Time] = r
		refSources[r.Source] = true
		refLat = append(refLat, r.IngestedAt.Sub(r.Time.Add(time.Minute)))
	}
	rep.FillRows, rep.RefRows = len(fills), len(refs)
	for t, b := range fills {
		r, ok := refs[t]
		if !ok {
			rep.OnlyFill++
			continue
		}
		var fields, fv, rv []string
		check := func(name, a, b string) {
			if !numEqual(a, b) {
				fields, fv, rv = append(fields, name), append(fv, a), append(rv, b)
			}
		}
		check("open", b.Open, r.Open)
		check("high", b.High, r.High)
		check("low", b.Low, r.Low)
		check("close", b.Close, r.Close)
		check("base_volume", b.BaseVolume, r.BaseVolume)
		if r.QuoteVolume != nil {
			check("quote_volume", b.QuoteVolume, *r.QuoteVolume)
		}
		if r.TradeCount != nil && *r.TradeCount != b.TradeCount {
			fields = append(fields, "trade_count")
			fv, rv = append(fv, fmt.Sprint(b.TradeCount)), append(rv, fmt.Sprint(*r.TradeCount))
		}
		if len(fields) == 0 {
			rep.Matched++
			continue
		}
		rep.Mismatched++
		if len(rep.Mismatches) < maxMismatches {
			rep.Mismatches = append(rep.Mismatches, Mismatch{Time: t.Format(time.RFC3339), Fields: fields, Fill: fv, Ref: rv})
		}
	}
	for t := range refs {
		if _, ok := fills[t]; !ok {
			rep.OnlyRef++
		}
	}
	sort.Slice(rep.Mismatches, func(i, j int) bool { return rep.Mismatches[i].Time < rep.Mismatches[j].Time })
	rep.FillGaps = gaps(gridFrom, to, func(t time.Time) bool { _, ok := fills[t]; return ok })
	rep.RefGaps = gaps(gridFrom, to, func(t time.Time) bool { _, ok := refs[t]; return ok })
	rep.FillLatency, rep.RefLatency = latencyOf(fillLat), latencyOf(refLat)
	rep.FillSources, rep.RefSources = keys(sources), keys(refSources)
	rep.OHLCVEqual = rep.Mismatched == 0
	rep.NoMissingRow = rep.OnlyFill == 0 && rep.OnlyRef == 0
	rep.Inconclusive = rep.Matched+rep.Mismatched == 0
	return rep
}

func gaps(from, to time.Time, present func(time.Time) bool) []Gap {
	out := []Gap{}
	for t := from; t.Before(to); t = t.Add(time.Minute) {
		if present(t) {
			continue
		}
		start := t
		for t.Add(time.Minute).Before(to) && !present(t.Add(time.Minute)) {
			t = t.Add(time.Minute)
		}
		out = append(out, Gap{From: start.Format(time.RFC3339), To: t.Format(time.RFC3339), Minutes: int(t.Sub(start)/time.Minute) + 1})
	}
	return out
}

func keys(m map[string]bool) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}
