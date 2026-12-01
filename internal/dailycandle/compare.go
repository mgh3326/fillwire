package dailycandle

import (
	"errors"
	"math/big"
	"sort"
	"strconv"
	"time"

	"github.com/mgh3326/fillwire/internal/kst"
)

// Calendar is the operator-supplied exchange calendar (the market-tap file:
// kr_closed, us_closed, us_early_close), as marketminute.Calendar exposes it.
type Calendar interface {
	KRTradingDay(at time.Time) bool
	USRegularClose(date string) (time.Time, bool)
}

// Sessions answers the session questions of one market from the calendar,
// never from which rows exist. Crypto trades every day and needs no
// calendar; KR and US need one.
type Sessions struct {
	Market   Market
	Calendar Calendar
}

// ErrNoCalendar refuses a KR or US session question without a calendar.
var ErrNoCalendar = errors.New("dailycandle: KR and US sessions need the exchange calendar")

// Validate reports a missing calendar for KR or US.
func (s Sessions) Validate() error {
	if !s.Market.EveryDay() && s.Calendar == nil {
		return ErrNoCalendar
	}
	return nil
}

// TradingDay reports whether date is a session of the market.
func (s Sessions) TradingDay(date string) bool {
	switch s.Market {
	case MarketKR:
		day, err := time.Parse("2006-01-02", date)
		return err == nil && s.Calendar != nil &&
			s.Calendar.KRTradingDay(time.Date(day.Year(), day.Month(), day.Day(), 12, 0, 0, 0, kst.Zone))
	case MarketUS:
		if s.Calendar == nil {
			return false
		}
		_, ok := s.Calendar.USRegularClose(date)
		return ok
	case MarketCrypto, MarketBinanceUSDM:
		_, err := time.Parse("2006-01-02", date)
		return err == nil
	}
	return false
}

// Settle is when a bar of date can no longer move: KR 20:00 KST of the bar
// date (the Python repository's settle), US that date's regular close from
// the calendar (13:00 ET on an early-close day), crypto the next UTC
// midnight. ok is false on a non-session date.
func (s Sessions) Settle(date string) (time.Time, bool) {
	if !s.TradingDay(date) {
		return time.Time{}, false
	}
	day, _ := time.Parse("2006-01-02", date)
	switch s.Market {
	case MarketKR:
		return time.Date(day.Year(), day.Month(), day.Day(), 20, 0, 0, 0, kst.Zone), true
	case MarketUS:
		return s.Calendar.USRegularClose(date)
	default:
		return day.AddDate(0, 0, 1).UTC(), true
	}
}

// ExpectedLastSession is the newest session a run started at should hold:
// KR the last trading day before the run's KST date (the same-day cutoff),
// US the last session whose regular close is at or before the start, crypto
// the last closed Upbit day.
func (s Sessions) ExpectedLastSession(startedAt time.Time) string {
	if s.Market == MarketCrypto {
		return LastClosedUpbitDay(startedAt)
	}
	if s.Market == MarketBinanceUSDM {
		// The Binance day closes at 00:00 UTC: the last closed day is the
		// UTC date before the run's.
		return startedAt.UTC().AddDate(0, 0, -1).Format("2006-01-02")
	}
	var day time.Time
	if s.Market == MarketKR {
		local := startedAt.In(kst.Zone)
		day = time.Date(local.Year(), local.Month(), local.Day(), 0, 0, 0, 0, time.UTC).AddDate(0, 0, -1)
	} else {
		local := startedAt.In(Eastern)
		day = time.Date(local.Year(), local.Month(), local.Day(), 0, 0, 0, 0, time.UTC)
	}
	for range 40 {
		date := day.Format("2006-01-02")
		if s.Market == MarketKR && s.TradingDay(date) {
			return date
		}
		if s.Market == MarketUS {
			if closeAt, ok := s.Calendar.USRegularClose(date); ok && !closeAt.After(startedAt) {
				return date
			}
		}
		day = day.AddDate(0, 0, -1)
	}
	return day.Format("2006-01-02")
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

// Difference is one bar that is not equal on both sides, or one-sided.
type Difference struct {
	Key            string   `json:"key"`
	Kind           string   `json:"kind"`
	Fields         []string `json:"fields,omitempty"`
	FillwireSource string   `json:"fillwire_source,omitempty"`
	StoredSource   string   `json:"stored_source,omitempty"`
	// FillwireConfirmed is true when fillwire fetched the bar at or after it
	// settled. StoredConfirmed is "unknown": first_received_at cannot show a
	// later Python confirmation (that needs *_candles_1d_revisions, a
	// follow-up on the hk 7488 grants).
	FillwireConfirmed bool   `json:"fillwire_confirmed"`
	StoredConfirmed   string `json:"stored_confirmed,omitempty"`
}

// Coverage counts expected bars: every attempted target on every calendar
// session in [From, To], up to the expected last session.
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
	// table lacks with a free key: gaps a fillwire INSERT would fill.
	RecoveredByFillwire int `json:"recovered_by_fillwire"`
	// BlockedByOpenRow are expected bars whose key holds an open crypto row
	// (is_closed = false). They are stored gaps, but INSERT ... DO NOTHING
	// cannot fill them: they need repair before the Python updater retires.
	BlockedByOpenRow     int      `json:"blocked_by_open_row"`
	BlockedByOpenRowKeys []string `json:"blocked_by_open_row_keys"`
}

// CompareReport is the per-market quality report of one fillwire sync run
// (decision/2026-11-30/at-market-data-to-fillwire §9): coverage against the
// calendar's expected bars, post-close latency, agreement with the stored
// rows, and gap recovery. A difference from the Python-written rows is
// reported, not a failure by itself.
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
	// SessionDates are the calendar sessions counted.
	SessionDates []string `json:"session_dates"`
	Coverage     Coverage `json:"coverage"`
	FillwireRows int      `json:"fillwire_rows"`
	StoredRows   int      `json:"stored_rows"`
	// Agreement on bars both sides hold (closed stored rows only).
	Matched        int            `json:"matched"`
	ExactText      int            `json:"exact_text"`
	NumericEqual   int            `json:"numeric_equal"`
	FloatEqual     int            `json:"float_equal"`
	ValueMismatch  int            `json:"value_mismatch"`
	MismatchFields map[string]int `json:"mismatch_fields"`
	SourceDiffers  int            `json:"source_differs"`
	// FillwireConfirmed counts bars fillwire fetched at or after settle.
	// StoredReceivedAfterSettle is a latency fact only: first_received_at at
	// or after settle. It does not show a stored value's confirmation.
	FillwireConfirmed         int `json:"fillwire_confirmed"`
	StoredReceivedAfterSettle int `json:"stored_received_after_settle"`
	// LatencyStored is first_received_at (ingested_at for older rows) after
	// settle; LatencyFillwire is fillwire's fetch start after settle.
	LatencyStored   Latency      `json:"latency_stored"`
	LatencyFillwire Latency      `json:"latency_fillwire"`
	Differences     []Difference `json:"differences"`
	// QualityOK is fillwire's own result for the run: it completed, no target
	// failed, and every expected bar of every target not in ExpectEmpty is
	// present. Problems says why not.
	QualityOK bool     `json:"quality_ok"`
	Problems  []string `json:"problems"`
}

// MaxDifferences bounds the listed differences and keys; counts stay complete.
const MaxDifferences = 50

// Compare reports one run's quality against the stored rows over [from, to].
// Sessions come from the calendar, so a session neither side holds is still
// expected. stored must cover every target of run over that range (open
// crypto rows included); bars of another market or outside the range are
// ignored. expectEmpty names targets expected to have no closed bar (a new
// listing), exempt from coverage.
func Compare(sessions Sessions, from, to string, run RunRecord, fillwire []Bar, stored []StoredBar, expectEmpty []string) CompareReport {
	market := sessions.Market
	report := CompareReport{
		Market: market, From: from, To: to, ExpectedLastSession: sessions.ExpectedLastSession(run.StartedAt),
		RunID: run.RunID, RunStatus: run.Status, TargetsTotal: len(run.Targets),
		FailedTargets: append([]Failure{}, run.FailedSymbols...), TargetsWithoutBars: []string{},
		ExpectEmpty: append([]string{}, expectEmpty...), SessionDates: []string{},
		Coverage: Coverage{FillwireMissingByDate: map[string]int{}, StoredMissingByDate: map[string]int{},
			BlockedByOpenRowKeys: []string{}},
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
	theirs := map[string]StoredBar{} // closed stored rows
	open := map[string]bool{}        // keys held by an open crypto row
	for _, row := range stored {
		if row.Market != market || row.Date < from || row.Date > to {
			continue
		}
		if !row.IsClosed() {
			open[row.Key()] = true
			continue
		}
		theirs[row.Key()] = row
	}
	report.FillwireRows, report.StoredRows = len(mine), len(theirs)

	// Calendar sessions in range, never after the expected last session.
	end := min(to, report.ExpectedLastSession)
	start, errStart := time.Parse("2006-01-02", from)
	stop, errStop := time.Parse("2006-01-02", end)
	if errStart == nil && errStop == nil {
		for day := start; !day.After(stop); day = day.AddDate(0, 0, 1) {
			if date := day.Format("2006-01-02"); sessions.TradingDay(date) {
				report.SessionDates = append(report.SessionDates, date)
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
	// blocked counts a key held by an open crypto row once. Keys come from the
	// expected sessions of every attempted target and from every bar fillwire
	// fetched in range: a bucket that closed during the run lies after the
	// run-start cutoff but is still a candle an INSERT would skip.
	blockedSeen := map[string]bool{}
	blocked := func(key string) {
		if !open[key] || blockedSeen[key] {
			return
		}
		blockedSeen[key] = true
		report.Coverage.BlockedByOpenRow++
		if len(report.Coverage.BlockedByOpenRowKeys) < MaxDifferences {
			report.Coverage.BlockedByOpenRowKeys = append(report.Coverage.BlockedByOpenRowKeys, key)
		}
	}
	for key := range mine {
		blocked(key)
	}
	for _, target := range run.Targets {
		if !withBars[target.Symbol+"|"+target.Partition] {
			report.TargetsWithoutBars = append(report.TargetsWithoutBars, target.Symbol)
		}
		// Open rows block a key for every attempted target, an exempt one
		// included: -expect-empty only relaxes missing-bar coverage, and the
		// cutover check on blocked keys must see every key an INSERT would
		// skip.
		for _, date := range report.SessionDates {
			blocked(target.Symbol + "|" + target.Partition + "|" + date)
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
			switch {
			case held:
				report.Coverage.Stored++
			case open[key]:
				// Counted as blocked above; a stored gap no INSERT can fill.
				report.Coverage.StoredMissing++
				report.Coverage.StoredMissingByDate[date]++
			default:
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
		settle, settleOK := sessions.Settle(bar.Date)
		mineConfirmed := settleOK && !bar.FetchStartedAt.IsZero() && !bar.FetchStartedAt.Before(settle)
		if mineConfirmed {
			report.FillwireConfirmed++
		}
		if settleOK && !bar.FetchStartedAt.IsZero() {
			fillwireLatency = append(fillwireLatency, bar.FetchStartedAt.Sub(settle).Seconds())
		}
		row, ok := theirs[key]
		if !ok {
			kind := "only_fillwire"
			if open[key] {
				kind = "blocked_by_open_row"
			}
			note(Difference{Key: key, Kind: kind, FillwireSource: bar.Source, FillwireConfirmed: mineConfirmed})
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
			report.SourceDiffers++
		}
		if kind == "mismatch" || bar.Source != row.Source {
			label := kind
			if kind != "mismatch" {
				label = "source_differs"
			}
			note(Difference{Key: key, Kind: label, Fields: fields, FillwireSource: bar.Source, StoredSource: row.Source,
				FillwireConfirmed: mineConfirmed, StoredConfirmed: "unknown"})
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
		if settle, ok := sessions.Settle(row.Date); ok && !received.IsZero() {
			storedLatency = append(storedLatency, received.Sub(settle).Seconds())
			if !received.Before(settle) {
				report.StoredReceivedAfterSettle++
			}
		}
		if _, ok := mine[key]; !ok {
			note(Difference{Key: key, Kind: "only_stored", StoredSource: row.Source, StoredConfirmed: "unknown"})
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
	report.QualityOK = report.RunStatus == "ok" && len(report.FailedTargets) == 0 &&
		report.Coverage.FillwireMissing == 0 && report.Coverage.Expected > 0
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
