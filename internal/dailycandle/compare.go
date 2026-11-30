package dailycandle

import (
	"math/big"
	"sort"
	"strconv"
	"time"

	"github.com/mgh3326/fillwire/internal/kst"
)

// Settle is when a stored bar can no longer move, as the Python repository
// defines it: KR 20:00 KST of the bar date, US the 16:00 ET regular close
// (early closes are not modelled), crypto the next UTC midnight.
func Settle(market Market, date string) (time.Time, bool) {
	day, err := time.Parse("2006-01-02", date)
	if err != nil {
		return time.Time{}, false
	}
	switch market {
	case MarketKR:
		return time.Date(day.Year(), day.Month(), day.Day(), 20, 0, 0, 0, kst.Zone), true
	case MarketUS:
		return time.Date(day.Year(), day.Month(), day.Day(), 16, 0, 0, 0, Eastern), true
	case MarketCrypto:
		return day.AddDate(0, 0, 1).UTC(), true
	}
	return time.Time{}, false
}

// Latency summarises seconds after Settle.
type Latency struct {
	Count      int     `json:"count"`
	MinSeconds float64 `json:"min_seconds"`
	P50Seconds float64 `json:"p50_seconds"`
	P95Seconds float64 `json:"p95_seconds"`
	MaxSeconds float64 `json:"max_seconds"`
}

func summarise(values []float64) Latency {
	if len(values) == 0 {
		return Latency{}
	}
	sort.Float64s(values)
	at := func(q float64) float64 {
		return values[int(q*float64(len(values)-1)+0.5)]
	}
	return Latency{Count: len(values), MinSeconds: values[0], P50Seconds: at(0.5), P95Seconds: at(0.95), MaxSeconds: values[len(values)-1]}
}

// Difference is one compared bar that is not equal, or one-sided.
type Difference struct {
	Key            string   `json:"key"`
	Kind           string   `json:"kind"`
	Fields         []string `json:"fields,omitempty"`
	FillwireSource string   `json:"fillwire_source,omitempty"`
	StoredSource   string   `json:"stored_source,omitempty"`
}

// CompareReport compares fillwire's bars with the rows the Python writer
// stored for the same symbols and dates.
type CompareReport struct {
	Market Market `json:"market"`
	From   string `json:"from"`
	To     string `json:"to"`
	// The compared sync run: its status, every target it attempted, the ones
	// that failed and the ones that produced no bar in [From, To].
	RunID              string    `json:"run_id"`
	RunStatus          string    `json:"run_status"`
	TargetsTotal       int       `json:"targets_total"`
	FailedTargets      []Failure `json:"failed_targets"`
	TargetsWithoutBars []string  `json:"targets_without_bars"`
	FillwireRows       int       `json:"fillwire_rows"`
	StoredRows         int       `json:"stored_rows"`
	Matched            int       `json:"matched"`
	// ExactText bars carry the same numeric text (value and scale).
	ExactText int `json:"exact_text"`
	// NumericEqual bars are equal as numbers with another scale.
	NumericEqual int `json:"numeric_equal"`
	// FloatEqual bars differ as numbers but round to the same float64: a row
	// written before numeric_bind stored the float's binary expansion.
	FloatEqual int `json:"float_equal"`
	// ValueMismatch bars differ in at least one OHLCV value.
	ValueMismatch  int            `json:"value_mismatch"`
	MismatchFields map[string]int `json:"mismatch_fields"`
	SourceMismatch int            `json:"source_mismatch"`
	// OnlyFillwire are bars the Python writer has not stored (its gaps);
	// OnlyStored are stored bars fillwire did not produce (fillwire's gaps).
	OnlyFillwire int `json:"only_fillwire"`
	OnlyStored   int `json:"only_stored"`
	// LatencyStored is first_received_at (ingested_at for older rows) after
	// Settle; LatencyFillwire is fillwire's fetch start after Settle.
	LatencyStored   Latency      `json:"latency_stored"`
	LatencyFillwire Latency      `json:"latency_fillwire"`
	Differences     []Difference `json:"differences"`
}

// MaxDifferences bounds the listed differences; the counts stay complete.
const MaxDifferences = 50

// Equal reports whether the run completed with every target synced, every
// bar matched with equal values and source, and neither side has a gap.
func (r CompareReport) Equal() bool {
	return r.RunStatus == "ok" && len(r.FailedTargets) == 0 &&
		r.ValueMismatch == 0 && r.SourceMismatch == 0 && r.OnlyFillwire == 0 && r.OnlyStored == 0
}

// Compare matches one run's bars with the stored rows by (symbol, partition,
// date). stored must cover every target of run over [from, to]; bars of
// another market or outside the range are ignored.
func Compare(market Market, from, to string, run RunRecord, fillwire []Bar, stored []StoredBar) CompareReport {
	report := CompareReport{
		Market: market, From: from, To: to, RunID: run.RunID, RunStatus: run.Status,
		TargetsTotal: len(run.Targets), FailedTargets: append([]Failure{}, run.FailedSymbols...),
		TargetsWithoutBars: []string{}, MismatchFields: map[string]int{}, Differences: []Difference{},
	}
	if run.JobError != "" {
		report.RunStatus = "failed"
	}
	withBars := map[string]bool{}
	for _, bar := range fillwire {
		if bar.Market == market && bar.Date >= from && bar.Date <= to {
			withBars[bar.Symbol+"|"+bar.Partition] = true
		}
	}
	for _, target := range run.Targets {
		if !withBars[target.Symbol+"|"+target.Partition] {
			report.TargetsWithoutBars = append(report.TargetsWithoutBars, target.Symbol)
		}
	}
	sort.Strings(report.TargetsWithoutBars)
	byKey := map[string]StoredBar{}
	for _, row := range stored {
		if row.Market != market || row.Date < from || row.Date > to {
			continue
		}
		byKey[row.Key()] = row
		report.StoredRows++
	}
	seen := map[string]bool{}
	var storedLatency, fillwireLatency []float64
	note := func(diff Difference) {
		if len(report.Differences) < MaxDifferences {
			report.Differences = append(report.Differences, diff)
		}
	}
	for _, bar := range fillwire {
		if bar.Market != market || bar.Date < from || bar.Date > to || seen[bar.Key()] {
			continue
		}
		seen[bar.Key()] = true
		report.FillwireRows++
		if settle, ok := Settle(market, bar.Date); ok && !bar.FetchStartedAt.IsZero() {
			fillwireLatency = append(fillwireLatency, bar.FetchStartedAt.Sub(settle).Seconds())
		}
		row, ok := byKey[bar.Key()]
		if !ok {
			report.OnlyFillwire++
			note(Difference{Key: bar.Key(), Kind: "only_fillwire", FillwireSource: bar.Source})
			continue
		}
		report.Matched++
		kind, fields := compareValues(bar, row.Bar)
		switch kind {
		case "exact":
			report.ExactText++
		case "numeric":
			report.NumericEqual++
		case "float":
			report.FloatEqual++
		default:
			report.ValueMismatch++
			for _, field := range fields {
				report.MismatchFields[field]++
			}
		}
		if bar.Source != row.Source {
			report.SourceMismatch++
		}
		if kind == "mismatch" || bar.Source != row.Source {
			label := kind
			if kind != "mismatch" {
				label = "source_mismatch"
			}
			note(Difference{Key: bar.Key(), Kind: label, Fields: fields, FillwireSource: bar.Source, StoredSource: row.Source})
		}
	}
	keys := make([]string, 0, len(byKey))
	for key := range byKey {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	for _, key := range keys {
		row := byKey[key]
		received := row.IngestedAt
		if row.FirstReceivedAt != nil {
			received = *row.FirstReceivedAt
		}
		if settle, ok := Settle(market, row.Date); ok && !received.IsZero() {
			storedLatency = append(storedLatency, received.Sub(settle).Seconds())
		}
		if !seen[key] {
			report.OnlyStored++
			note(Difference{Key: key, Kind: "only_stored", StoredSource: row.Source})
		}
	}
	report.LatencyStored = summarise(storedLatency)
	report.LatencyFillwire = summarise(fillwireLatency)
	return report
}

// compareValues returns the weakest equality that holds for every value:
// "exact", "numeric", "float" or "mismatch" with the differing fields.
func compareValues(left, right Bar) (string, []string) {
	pairs := []struct {
		name        string
		left, right *string
	}{
		{"open", &left.Open, &right.Open}, {"high", &left.High, &right.High},
		{"low", &left.Low, &right.Low}, {"close", &left.Close, &right.Close},
		{"adj_close", left.AdjClose, right.AdjClose},
		{"volume", &left.Volume, &right.Volume}, {"value", &left.Value, &right.Value},
	}
	rank := 0 // 0 exact, 1 numeric, 2 float
	var mismatched []string
	for _, pair := range pairs {
		switch {
		case pair.left == nil && pair.right == nil:
			continue
		case pair.left == nil || pair.right == nil:
			mismatched = append(mismatched, pair.name)
			continue
		case *pair.left == *pair.right:
			continue
		}
		a, okA := new(big.Rat).SetString(*pair.left)
		b, okB := new(big.Rat).SetString(*pair.right)
		if okA && okB && a.Cmp(b) == 0 {
			rank = max(rank, 1)
			continue
		}
		fa, errA := strconv.ParseFloat(*pair.left, 64)
		fb, errB := strconv.ParseFloat(*pair.right, 64)
		if errA == nil && errB == nil && fa == fb {
			rank = max(rank, 2)
			continue
		}
		mismatched = append(mismatched, pair.name)
	}
	if len(mismatched) > 0 {
		return "mismatch", mismatched
	}
	return []string{"exact", "numeric", "float"}[rank], nil
}
