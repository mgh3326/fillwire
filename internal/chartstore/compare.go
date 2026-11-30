package chartstore

import (
	"fmt"
	"math/big"
	"sort"
	"time"

	"github.com/mgh3326/fillwire/internal/chartapi"
)

// ReferenceSources are the Python writers' source values per route, the rows
// a shadow run is compared against.
var ReferenceSources = map[string][]string{
	"crypto|upbit|1m": {"upbit_rest_1m"},
	"crypto|upbit|1d": {"upbit"},
}

// listCap bounds each list in a report; the counts stay exact.
const listCap = 50

// Mismatch is one bar where shadow and reference disagree.
type Mismatch struct {
	Time   string   `json:"time"`
	Fields []string `json:"fields"`
}

// Latency summarizes first receipt minus bar close, in seconds.
type Latency struct {
	N   int     `json:"n"`
	P50 float64 `json:"p50_s"`
	P95 float64 `json:"p95_s"`
	Max float64 `json:"max_s"`
}

// CompareReport compares one series' shadow rows with the reference rows the
// Python writer stored for the same bars.
type CompareReport struct {
	Series string `json:"series"`
	From   string `json:"from"`
	Until  string `json:"until"`

	ShadowRows      int `json:"shadow_rows"`
	ReferenceRows   int `json:"reference_rows"`
	OtherSourceRows int `json:"other_source_rows"`
	Matched         int `json:"matched"`

	MismatchCount int        `json:"mismatch_count"`
	Mismatches    []Mismatch `json:"mismatches"`
	// ShadowOnly are bars the shadow run has and the reference lacks (a
	// reference gap); ReferenceOnly the reverse.
	ShadowOnlyCount    int      `json:"shadow_only_count"`
	ShadowOnly         []string `json:"shadow_only"`
	ReferenceOnlyCount int      `json:"reference_only_count"`
	ReferenceOnly      []string `json:"reference_only"`

	ShadowLatency    Latency `json:"shadow_latency_after_close"`
	ReferenceLatency Latency `json:"reference_latency_after_close"`
}

// OK reports a clean comparison: no mismatch and no gap on either side.
func (r CompareReport) OK() bool {
	return r.MismatchCount == 0 && r.ShadowOnlyCount == 0 && r.ReferenceOnlyCount == 0
}

// SeriesOf returns the series a shadow row belongs to.
func SeriesOf(row ShadowRow) chartapi.Series {
	return chartapi.Series{Market: row.Market, Venue: row.Venue, Symbol: row.Symbol, Interval: chartapi.Interval(row.Interval)}
}

// GroupShadow groups rows by series and parses them into bars, keeping the
// first row per bar time (a bar filled twice keeps its first receipt).
func GroupShadow(rows []ShadowRow) (map[chartapi.Series][]chartapi.Bar, error) {
	out := make(map[chartapi.Series][]chartapi.Bar)
	seen := make(map[chartapi.Series]map[int64]bool)
	for i, row := range rows {
		s := SeriesOf(row)
		t, err := time.Parse(time.RFC3339, row.Time)
		if err != nil {
			return nil, fmt.Errorf("shadow row %d: time %q", i+1, row.Time)
		}
		received, err := time.Parse(time.RFC3339Nano, row.FirstReceivedAt)
		if err != nil {
			return nil, fmt.Errorf("shadow row %d: first_received_at %q", i+1, row.FirstReceivedAt)
		}
		if seen[s] == nil {
			seen[s] = make(map[int64]bool)
		}
		if seen[s][t.UnixNano()] {
			continue
		}
		seen[s][t.UnixNano()] = true
		bar := chartapi.Bar{Time: t.UTC(), Open: row.Open, High: row.High, Low: row.Low, Close: row.Close, Volume: row.Volume, Source: row.Source, FirstReceivedAt: received.UTC(), Closed: true}
		if row.Value != nil {
			bar.Value = *row.Value
		}
		out[s] = append(out[s], bar)
	}
	for s := range out {
		sort.Slice(out[s], func(i, j int) bool { return out[s][i].Time.Before(out[s][j].Time) })
	}
	return out, nil
}

// Compare builds the report for one series. shadow is sorted ascending and
// non-empty; stored is what the store holds for [shadow[0].Time, span end);
// step is the bar width (latency is measured from the bar close).
func Compare(s chartapi.Series, shadow []chartapi.Bar, stored []chartapi.Bar, step time.Duration) CompareReport {
	refSources := make(map[string]bool)
	for _, src := range ReferenceSources[s.Market+"|"+s.Venue+"|"+string(s.Interval)] {
		refSources[src] = true
	}
	report := CompareReport{
		Series:     s.Key(),
		From:       shadow[0].Time.Format(time.RFC3339),
		Until:      shadow[len(shadow)-1].Time.Add(step).Format(time.RFC3339),
		ShadowRows: len(shadow),
	}
	reference := make(map[int64]chartapi.Bar)
	for _, b := range stored {
		if refSources[b.Source] {
			reference[b.Time.UnixNano()] = b
			report.ReferenceRows++
		} else {
			report.OtherSourceRows++
		}
	}
	shadowAt := make(map[int64]bool, len(shadow))
	var shadowLat, refLat []float64
	for _, sb := range shadow {
		key := sb.Time.UnixNano()
		shadowAt[key] = true
		rb, ok := reference[key]
		if !ok {
			report.ShadowOnlyCount++
			if len(report.ShadowOnly) < listCap {
				report.ShadowOnly = append(report.ShadowOnly, sb.Time.Format(time.RFC3339))
			}
			continue
		}
		if fields := differingFields(sb, rb); len(fields) > 0 {
			report.MismatchCount++
			if len(report.Mismatches) < listCap {
				report.Mismatches = append(report.Mismatches, Mismatch{Time: sb.Time.Format(time.RFC3339), Fields: fields})
			}
		} else {
			report.Matched++
		}
		closeAt := sb.Time.Add(step)
		shadowLat = append(shadowLat, sb.FirstReceivedAt.Sub(closeAt).Seconds())
		if !rb.FirstReceivedAt.IsZero() {
			refLat = append(refLat, rb.FirstReceivedAt.Sub(closeAt).Seconds())
		}
	}
	var refOnly []time.Time
	for key, rb := range reference {
		if !shadowAt[key] {
			refOnly = append(refOnly, rb.Time)
		}
	}
	sort.Slice(refOnly, func(i, j int) bool { return refOnly[i].Before(refOnly[j]) })
	report.ReferenceOnlyCount = len(refOnly)
	for _, t := range refOnly {
		if len(report.ReferenceOnly) >= listCap {
			break
		}
		report.ReferenceOnly = append(report.ReferenceOnly, t.Format(time.RFC3339))
	}
	report.ShadowLatency = summarize(shadowLat)
	report.ReferenceLatency = summarize(refLat)
	return report
}

// differingFields compares OHLCV and value numerically, so "81769000.0" and
// "81769000" (the numeric column's text) are equal.
func differingFields(a, b chartapi.Bar) []string {
	pairs := []struct {
		name string
		x, y string
	}{
		{"open", a.Open, b.Open}, {"high", a.High, b.High}, {"low", a.Low, b.Low},
		{"close", a.Close, b.Close}, {"volume", a.Volume, b.Volume}, {"value", a.Value, b.Value},
	}
	var out []string
	for _, p := range pairs {
		if !sameNumber(p.x, p.y) {
			out = append(out, p.name)
		}
	}
	return out
}

func sameNumber(x, y string) bool {
	if x == "" || y == "" {
		return x == y
	}
	a, okA := new(big.Rat).SetString(x)
	b, okB := new(big.Rat).SetString(y)
	if !okA || !okB {
		return x == y
	}
	return a.Cmp(b) == 0
}

func summarize(values []float64) Latency {
	if len(values) == 0 {
		return Latency{}
	}
	sort.Float64s(values)
	at := func(q float64) float64 {
		i := int(q*float64(len(values)-1) + 0.5)
		return values[i]
	}
	return Latency{N: len(values), P50: at(0.5), P95: at(0.95), Max: values[len(values)-1]}
}
