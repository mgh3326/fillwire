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

// ExpectedLastSession is the newest session a run started at should hold,
// derived from the clock and the market rules, independent of what either side
// returned: KR the last weekday before the run's KST date (the same-day
// cutoff), US the last closed NYSE weekday, crypto the last closed Upbit day.
// Holidays are not modelled here; a date neither side has is reported as a
// non-session date instead.
func ExpectedLastSession(market Market, startedAt time.Time) string {
	switch market {
	case MarketKR:
		local := startedAt.In(kst.Zone)
		day := time.Date(local.Year(), local.Month(), local.Day(), 0, 0, 0, 0, time.UTC).AddDate(0, 0, -1)
		for day.Weekday() == time.Saturday || day.Weekday() == time.Sunday {
			day = day.AddDate(0, 0, -1)
		}
		return day.Format("2006-01-02")
	case MarketUS:
		return LastClosedNYSEDay(startedAt)
	default:
		return LastClosedUpbitDay(startedAt)
	}
}

// Difference is one bar that is not equal on both sides, or one-sided.
type Difference struct {
	Key            string   `json:"key"`
	Kind           string   `json:"kind"`
	Fields         []string `json:"fields,omitempty"`
	FillwireSource string   `json:"fillwire_source,omitempty"`
	StoredSource   string   `json:"stored_source,omitempty"`
	// Confirmed says which side observed the bar after it settled
	// ("fillwire", "stored", "both", "neither"): the confirmed observation is
	// the reference for an accuracy difference.
	Confirmed string `json:"confirmed,omitempty"`
}

// Coverage counts expected bars: every attempted target on every session date
// in [From, To].
type Coverage struct {
	Expected int `json:"expected"`
	Fillwire int `json:"fillwire"`
	Stored   int `json:"stored"`
	// FillwireMissing and StoredMissing count expected bars a side lacks,
	// with the count per date so a whole missing session stands out.
	FillwireMissing       int            `json:"fillwire_missing"`
	FillwireMissingByDate map[string]int `json:"fillwire_missing_by_date"`
	StoredMissing         int            `json:"stored_missing"`
	StoredMissingByDate   map[string]int `json:"stored_missing_by_date"`
	// RecoveredByFillwire are expected bars fillwire has and the stored
	// table lacks: the gaps a fillwire write would fill.
	RecoveredByFillwire int `json:"recovered_by_fillwire"`
}

// CompareReport is the per-market quality report of one fillwire sync run
// (decision/2026-11-30/at-market-data-to-fillwire §9): coverage against the
// expected bars, post-close latency, agreement with the stored rows and which
// side was confirmed after settle, and gap recovery. A difference from the
// Python-written rows is reported, not a failure by itself.
type CompareReport struct {
	Market              Market `json:"market"`
	From                string `json:"from"`
	To                  string `json:"to"`
	ExpectedLastSession string `json:"expected_last_session"`
	// The compared sync run: its status, every target it attempted, the ones
	// that failed and the ones that produced no bar in [From, To].
	RunID              string    `json:"run_id"`
	RunStatus          string    `json:"run_status"`
	TargetsTotal       int       `json:"targets_total"`
	FailedTargets      []Failure `json:"failed_targets"`
	TargetsWithoutBars []string  `json:"targets_without_bars"`
	ExpectEmpty        []string  `json:"expect_empty"`
	// SessionDates are the dates counted as sessions; NonSessionDates are
	// weekdays (any day for crypto) in range with no bar on either side for
	// any target, taken as holidays.
	SessionDates    []string `json:"session_dates"`
	NonSessionDates []string `json:"non_session_dates"`
	Coverage        Coverage `json:"coverage"`
	FillwireRows    int      `json:"fillwire_rows"`
	StoredRows      int      `json:"stored_rows"`
	// Agreement on bars both sides hold.
	Matched        int            `json:"matched"`
	ExactText      int            `json:"exact_text"`
	NumericEqual   int            `json:"numeric_equal"`
	FloatEqual     int            `json:"float_equal"`
	ValueMismatch  int            `json:"value_mismatch"`
	MismatchFields map[string]int `json:"mismatch_fields"`
	SourceDiffers  int            `json:"source_differs"`
	// Confirmation: bars observed after they settled.
	FillwireConfirmed int `json:"fillwire_confirmed"`
	StoredConfirmed   int `json:"stored_confirmed"`
	// LatencyStored is first_received_at (ingested_at for older rows) after
	// Settle; LatencyFillwire is fillwire's fetch start after Settle.
	LatencyStored   Latency      `json:"latency_stored"`
	LatencyFillwire Latency      `json:"latency_fillwire"`
	Differences     []Difference `json:"differences"`
	// QualityOK is fillwire's own result for the run: it completed, no target
	// failed, and every expected bar of every target not in ExpectEmpty is
	// present. Problems says why not.
	QualityOK bool     `json:"quality_ok"`
	Problems  []string `json:"problems"`
}

// MaxDifferences bounds the listed differences; the counts stay complete.
const MaxDifferences = 50

// sessionDay reports whether date can be a session of market: weekdays for KR
// and US, every day for crypto.
func sessionDay(market Market, date time.Time) bool {
	if market == MarketCrypto {
		return true
	}
	return date.Weekday() != time.Saturday && date.Weekday() != time.Sunday
}

// Compare reports one run's quality against the stored rows over [from, to].
// stored must cover every target of run over that range; bars of another
// market or outside the range are ignored. expectEmpty names targets
// expected to have no closed bar (a new listing), exempt from coverage.
func Compare(market Market, from, to string, run RunRecord, fillwire []Bar, stored []StoredBar, expectEmpty []string) CompareReport {
	report := CompareReport{
		Market: market, From: from, To: to, ExpectedLastSession: ExpectedLastSession(market, run.StartedAt),
		RunID: run.RunID, RunStatus: run.Status, TargetsTotal: len(run.Targets),
		FailedTargets: append([]Failure{}, run.FailedSymbols...), TargetsWithoutBars: []string{},
		ExpectEmpty: append([]string{}, expectEmpty...), SessionDates: []string{}, NonSessionDates: []string{},
		Coverage:       Coverage{FillwireMissingByDate: map[string]int{}, StoredMissingByDate: map[string]int{}},
		MismatchFields: map[string]int{}, Differences: []Difference{}, Problems: []string{},
	}
	if run.JobError != "" {
		report.RunStatus = "failed"
	}
	note := func(diff Difference) {
		if len(report.Differences) < MaxDifferences {
			report.Differences = append(report.Differences, diff)
		}
	}
	mine := map[string]Bar{}
	for _, bar := range fillwire {
		if bar.Market == market && bar.Date >= from && bar.Date <= to {
			if _, dup := mine[bar.Key()]; !dup {
				mine[bar.Key()] = bar
			}
		}
	}
	theirs := map[string]StoredBar{}
	for _, row := range stored {
		if row.Market == market && row.Date >= from && row.Date <= to {
			theirs[row.Key()] = row
		}
	}
	report.FillwireRows, report.StoredRows = len(mine), len(theirs)
	datesWithBars := map[string]bool{}
	for _, bar := range mine {
		datesWithBars[bar.Date] = true
	}
	for _, row := range theirs {
		datesWithBars[row.Date] = true
	}

	// Session dates: candidate days in range that some side holds.
	start, errStart := time.Parse("2006-01-02", from)
	end, errEnd := time.Parse("2006-01-02", to)
	if errStart == nil && errEnd == nil {
		for day := start; !day.After(end); day = day.AddDate(0, 0, 1) {
			if !sessionDay(market, day) {
				continue
			}
			date := day.Format("2006-01-02")
			if datesWithBars[date] {
				report.SessionDates = append(report.SessionDates, date)
			} else {
				report.NonSessionDates = append(report.NonSessionDates, date)
			}
		}
	}

	exempt := map[string]bool{}
	for _, symbol := range expectEmpty {
		exempt[symbol] = true
	}
	withBars := map[string]bool{}
	for _, bar := range mine {
		withBars[bar.Symbol+"|"+bar.Partition] = true
	}
	for _, target := range run.Targets {
		if !withBars[target.Symbol+"|"+target.Partition] {
			report.TargetsWithoutBars = append(report.TargetsWithoutBars, target.Symbol)
		}
		if exempt[target.Symbol] {
			continue
		}
		for _, date := range report.SessionDates {
			key := target.Symbol + "|" + target.Partition + "|" + date
			report.Coverage.Expected++
			_, have := mine[key]
			_, held := theirs[key]
			if have {
				report.Coverage.Fillwire++
			} else {
				report.Coverage.FillwireMissing++
				report.Coverage.FillwireMissingByDate[date]++
				note(Difference{Key: key, Kind: "fillwire_missing"})
			}
			if held {
				report.Coverage.Stored++
			} else {
				report.Coverage.StoredMissing++
				report.Coverage.StoredMissingByDate[date]++
				if have {
					report.Coverage.RecoveredByFillwire++
				}
			}
		}
	}
	sort.Strings(report.TargetsWithoutBars)

	var storedLatency, fillwireLatency []float64
	keys := make([]string, 0, len(mine))
	for key := range mine {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	for _, key := range keys {
		bar := mine[key]
		settle, settleOK := Settle(market, bar.Date)
		mineConfirmed := settleOK && !bar.FetchStartedAt.IsZero() && !bar.FetchStartedAt.Before(settle)
		if mineConfirmed {
			report.FillwireConfirmed++
		}
		if settleOK && !bar.FetchStartedAt.IsZero() {
			fillwireLatency = append(fillwireLatency, bar.FetchStartedAt.Sub(settle).Seconds())
		}
		row, ok := theirs[key]
		if !ok {
			note(Difference{Key: key, Kind: "only_fillwire", FillwireSource: bar.Source, Confirmed: confirmedSide(mineConfirmed, false)})
			continue
		}
		report.Matched++
		received := row.IngestedAt
		if row.FirstReceivedAt != nil {
			received = *row.FirstReceivedAt
		}
		storedConfirmed := settleOK && !received.IsZero() && !received.Before(settle)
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
			report.SourceDiffers++
		}
		if kind == "mismatch" || bar.Source != row.Source {
			label := kind
			if kind != "mismatch" {
				label = "source_differs"
			}
			note(Difference{Key: key, Kind: label, Fields: fields, FillwireSource: bar.Source, StoredSource: row.Source,
				Confirmed: confirmedSide(mineConfirmed, storedConfirmed)})
		}
	}
	storedKeys := make([]string, 0, len(theirs))
	for key := range theirs {
		storedKeys = append(storedKeys, key)
	}
	sort.Strings(storedKeys)
	for _, key := range storedKeys {
		row := theirs[key]
		received := row.IngestedAt
		if row.FirstReceivedAt != nil {
			received = *row.FirstReceivedAt
		}
		if settle, ok := Settle(market, row.Date); ok && !received.IsZero() {
			storedLatency = append(storedLatency, received.Sub(settle).Seconds())
			if !received.Before(settle) {
				report.StoredConfirmed++
			}
		}
		if _, ok := mine[key]; !ok {
			note(Difference{Key: key, Kind: "only_stored", StoredSource: row.Source})
		}
	}
	report.LatencyStored = summarise(storedLatency)
	report.LatencyFillwire = summarise(fillwireLatency)

	if report.RunStatus != "ok" {
		report.Problems = append(report.Problems, "run status "+report.RunStatus)
	}
	if len(report.FailedTargets) > 0 {
		report.Problems = append(report.Problems, strconv.Itoa(len(report.FailedTargets))+" target(s) failed")
	}
	if report.Coverage.FillwireMissing > 0 {
		report.Problems = append(report.Problems, strconv.Itoa(report.Coverage.FillwireMissing)+" expected bar(s) missing from fillwire")
	}
	if report.Coverage.Expected == 0 {
		report.Problems = append(report.Problems, "no expected bar in range: nothing was compared")
	}
	if !containsString(report.SessionDates, report.ExpectedLastSession) && report.ExpectedLastSession >= from && report.ExpectedLastSession <= to {
		report.Problems = append(report.Problems, "expected last session "+report.ExpectedLastSession+" has no bar on either side (holiday?)")
	}
	report.QualityOK = report.RunStatus == "ok" && len(report.FailedTargets) == 0 &&
		report.Coverage.FillwireMissing == 0 && report.Coverage.Expected > 0
	return report
}

func confirmedSide(fillwire, stored bool) string {
	switch {
	case fillwire && stored:
		return "both"
	case fillwire:
		return "fillwire"
	case stored:
		return "stored"
	}
	return "neither"
}

func containsString(values []string, want string) bool {
	for _, value := range values {
		if value == want {
			return true
		}
	}
	return false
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
