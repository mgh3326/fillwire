// Package krcompare reports the quality of fillwire's KR minute rows (hk
// 7492; decision/2026-11-30/at-market-data-to-fillwire §9): coverage of the
// expected labelled minutes, receipt latency after each bar closed, accuracy
// against a REST-confirmed reference (OHLCV, value and label per matched
// minute), and gap recovery (expected minutes still missing, minutes first
// received only by a late poll).
//
// The reference is any set of KIS REST-confirmed rows: auto_trader's Python
// collector rows, or fillwire's own REST writer rows when the subject is the
// websocket writer. A difference from the reference is reported, never a
// failure by itself: fillwire does not have to match Python. It is pure: rows
// come in already read (JSONL or a read-only SELECT, see
// internal/krcomparecmd).
package krcompare

import (
	"encoding/json"
	"fmt"
	"math/big"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/mgh3326/fillwire/internal/kst"
	"github.com/mgh3326/fillwire/internal/marketminute"
)

// Row is one public.kr_candles_1m row, both sides in the same shape. The
// JSON keys are the table's columns (the krcandles shadow line).
type Row struct {
	TimeUTC        time.Time `json:"time_utc"`
	SessionDateKST string    `json:"session_date_kst"`
	Symbol         string    `json:"symbol"`
	Venue          string    `json:"venue"`
	SessionSegment string    `json:"session_segment"`
	Source         string    `json:"source"`
	Open           string    `json:"open"`
	High           string    `json:"high"`
	Low            string    `json:"low"`
	Close          string    `json:"close"`
	Volume         string    `json:"volume"`
	Value          *string   `json:"value"`
	RetrievedAt    time.Time `json:"retrieved_at"`
	BatchID        string    `json:"batch_id"`
}

// Verdicts. REPORTED: the quality figures were computed. INCONCLUSIVE: there
// is nothing to measure (no subject rows, or neither a reference overlap nor
// a calendar for coverage).
const (
	Reported     = "REPORTED"
	Inconclusive = "INCONCLUSIVE"
)

// DefaultLateAfter is the post-close latency past which a first receipt
// counts as recovered by a later poll rather than taken on time (two 5-minute
// REST polls).
const DefaultLateAfter = 10 * time.Minute

// Options tune a comparison. A nil Calendar skips coverage and the expected
// minutes; LateAfter zero takes DefaultLateAfter.
//
// With a calendar, From and To (KST dates, inclusive) and the scope seed the
// expected sessions, so a day that both sides lost entirely still counts its
// expected minutes as missing. The scope is Symbols x Venues when both are
// given; otherwise every (symbol, venue) pair seen on either side on any day
// of the range (CoverageScope "observed_pairs": a pair absent on every day of
// the range cannot be seen as missing).
type Options struct {
	Calendar  *marketminute.Calendar
	LateAfter time.Duration
	From, To  string
	Symbols   []string
	Venues    []string
}

// Coverage is rows against the expected labelled minutes of one venue and
// session segment.
type Coverage struct {
	Venue          string  `json:"venue"`
	Segment        string  `json:"session_segment"`
	Expected       int     `json:"expected"`
	Fillwire       int     `json:"fillwire"`
	Python         int     `json:"python"`
	FillwireRatio  float64 `json:"fillwire_ratio"`
	ReferenceRatio float64 `json:"python_ratio"`
}

// maxListed caps the minutes listed per session and per kind.
const maxListed = 20

// Latency summarises retrieved_at - (time_utc + 1 min), in seconds.
type Latency struct {
	Count int     `json:"count"`
	P50   float64 `json:"p50_s"`
	P95   float64 `json:"p95_s"`
	Max   float64 `json:"max_s"`
}

// Mismatch is one minute present on both sides with different content.
type Mismatch struct {
	TimeUTC  string   `json:"time_utc"`
	Fields   []string `json:"fields"`
	Fillwire string   `json:"fillwire"`
	Python   string   `json:"python"`
}

// Session is one (symbol, venue, session_date_kst).
type Session struct {
	Symbol      string `json:"symbol"`
	Venue       string `json:"venue"`
	SessionDate string `json:"session_date_kst"`

	FillwireRows int `json:"fillwire_rows"`
	PythonRows   int `json:"python_rows"`
	Matched      int `json:"matched"`
	// OHLCVMismatch counts matched minutes whose open/high/low/close/volume
	// or session_segment differ. ValueMismatch counts matched minutes whose
	// value differs, NULL against a number included. A minute with both
	// counts in both.
	OHLCVMismatch int        `json:"ohlcv_mismatch"`
	ValueMismatch int        `json:"value_mismatch"`
	Mismatches    []Mismatch `json:"mismatches,omitempty"`
	// OnlyFillwire and OnlyPython are minutes one side has and the other
	// lacks (listed up to a cap; the counts are exact).
	OnlyFillwireCount int      `json:"only_fillwire"`
	OnlyPythonCount   int      `json:"only_python"`
	OnlyFillwire      []string `json:"only_fillwire_minutes,omitempty"`
	OnlyPython        []string `json:"only_python_minutes,omitempty"`
	// Gaps are holes inside one side's own run of minutes (labelled
	// segments only): count of missing minutes and the longest hole.
	FillwireGapMinutes int `json:"fillwire_gap_minutes"`
	PythonGapMinutes   int `json:"python_gap_minutes"`
	FillwireLongestGap int `json:"fillwire_longest_gap"`
	PythonLongestGap   int `json:"python_longest_gap"`
	// Missing names the side that has no row at all for this session.
	Missing string `json:"missing,omitempty"`
	// With a calendar: expected labelled minutes of this session and how
	// many of them each side lacks (gaps never recovered).
	Expected                int `json:"expected,omitempty"`
	FillwireMissingExpected int `json:"fillwire_missing_expected,omitempty"`
	PythonMissingExpected   int `json:"python_missing_expected,omitempty"`
	// Late receipts: first receipt more than LateAfter after the bar closed,
	// i.e. a gap a later poll recovered.
	FillwireLateReceipts int `json:"fillwire_late_receipts"`
	PythonLateReceipts   int `json:"python_late_receipts"`
}

// Report is the whole comparison.
type Report struct {
	Verdict       string    `json:"verdict"`
	Reasons       []string  `json:"reasons,omitempty"`
	Sessions      []Session `json:"sessions"`
	TruncatedTail int       `json:"truncated_tail,omitempty"`
	// Latency over every row of each side, and over matched minutes only
	// (fillwire minus python, positive when fillwire was later).
	FillwireLatency Latency `json:"fillwire_latency"`
	PythonLatency   Latency `json:"python_latency"`
	MatchedDelta    Latency `json:"matched_receipt_delta"`
	Matched         int     `json:"matched"`
	// FillwireDuplicates and PythonDuplicates count repeated lines of an
	// already seen minute that were dropped before comparing.
	FillwireDuplicates int `json:"fillwire_duplicates"`
	PythonDuplicates   int `json:"python_duplicates"`
	// Coverage per venue and segment; empty without a calendar.
	Coverage []Coverage `json:"coverage,omitempty"`
	// CoverageScope says which sessions coverage expected: "requested"
	// (symbols x venues given) or "observed_pairs" (pairs seen in the range).
	CoverageScope        string `json:"coverage_scope,omitempty"`
	FillwireLateReceipts int    `json:"fillwire_late_receipts"`
	PythonLateReceipts   int    `json:"python_late_receipts"`
	OHLCVMismatch        int    `json:"ohlcv_mismatch"`
	ValueMismatch        int    `json:"value_mismatch"`
}

type sessionKey struct{ symbol, venue, date string }

// firstReceipts keeps, per (time_utc, symbol, venue), the row with the
// earliest retrieved_at (the first line on a tie), in input order.
func firstReceipts(rows []Row) ([]Row, int) {
	type key struct {
		at            int64
		symbol, venue string
	}
	best := make(map[key]int, len(rows))
	for i, r := range rows {
		k := key{r.TimeUTC.Unix(), r.Symbol, r.Venue}
		if j, seen := best[k]; !seen || r.RetrievedAt.Before(rows[j].RetrievedAt) {
			best[k] = i
		}
	}
	out := make([]Row, 0, len(best))
	for i, r := range rows {
		if best[key{r.TimeUTC.Unix(), r.Symbol, r.Venue}] == i {
			out = append(out, r)
		}
	}
	return out, len(rows) - len(out)
}

func keyOf(r Row) sessionKey { return sessionKey{r.Symbol, r.Venue, r.SessionDateKST} }

// Compare matches rows by (time_utc, symbol, venue) inside each session.
// BLOCK: any matched minute differs in OHLCV, value or label, or a session
// exists on one side only. INCONCLUSIVE: a side is empty or nothing matched.
// Otherwise PASS; gaps and one-sided minutes are listed, not blocking (the
// two writers poll on their own clocks).
//
// Each side is first reduced to one row per (time_utc, symbol, venue): the
// earliest retrieved_at. A REST shadow file repeats a minute on every poll
// that re-reads it; only the first line is the receipt the table would keep,
// so rows, latency and matches all use it. Report.*Duplicates count the
// dropped repeats.
func Compare(fillwire, python []Row, options Options) Report {
	if options.LateAfter <= 0 {
		options.LateAfter = DefaultLateAfter
	}
	report := Report{}
	fillwire, report.FillwireDuplicates = firstReceipts(fillwire)
	python, report.PythonDuplicates = firstReceipts(python)
	sides := map[sessionKey][2][]Row{}
	for _, r := range fillwire {
		s := sides[keyOf(r)]
		s[0] = append(s[0], r)
		sides[keyOf(r)] = s
	}
	for _, r := range python {
		s := sides[keyOf(r)]
		s[1] = append(s[1], r)
		sides[keyOf(r)] = s
	}
	if options.Calendar != nil {
		report.CoverageScope = seedSessions(sides, options)
	}
	keys := make([]sessionKey, 0, len(sides))
	for k := range sides {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool {
		a, b := keys[i], keys[j]
		if a.date != b.date {
			return a.date < b.date
		}
		if a.symbol != b.symbol {
			return a.symbol < b.symbol
		}
		return a.venue < b.venue
	})
	var fwLatency, pyLatency, delta []float64
	for _, r := range fillwire {
		fwLatency = append(fwLatency, latency(r))
	}
	for _, r := range python {
		pyLatency = append(pyLatency, latency(r))
	}
	missingSessions := 0
	coverage := map[[2]string]*Coverage{}
	var coverageOrder [][2]string
	for _, k := range keys {
		pair := sides[k]
		session := compareSession(k, pair[0], pair[1], &delta)
		session.FillwireLateReceipts = late(pair[0], options.LateAfter)
		session.PythonLateReceipts = late(pair[1], options.LateAfter)
		report.FillwireLateReceipts += session.FillwireLateReceipts
		report.PythonLateReceipts += session.PythonLateReceipts
		if options.Calendar != nil {
			expected := expectedMinutes(options.Calendar, k.venue, k.date)
			session.Expected = len(expected)
			fwHave, pyHave := minuteSet(pair[0]), minuteSet(pair[1])
			for minute, segment := range expected {
				key := [2]string{k.venue, segment}
				c := coverage[key]
				if c == nil {
					c = &Coverage{Venue: k.venue, Segment: segment}
					coverage[key] = c
					coverageOrder = append(coverageOrder, key)
				}
				c.Expected++
				if fwHave[minute] {
					c.Fillwire++
				} else {
					session.FillwireMissingExpected++
				}
				if pyHave[minute] {
					c.Python++
				} else {
					session.PythonMissingExpected++
				}
			}
		}
		if session.Missing != "" {
			missingSessions++
		}
		report.Matched += session.Matched
		report.OHLCVMismatch += session.OHLCVMismatch
		report.ValueMismatch += session.ValueMismatch
		report.Sessions = append(report.Sessions, session)
	}
	sort.Slice(coverageOrder, func(i, j int) bool {
		if coverageOrder[i][0] != coverageOrder[j][0] {
			return coverageOrder[i][0] < coverageOrder[j][0]
		}
		return coverageOrder[i][1] < coverageOrder[j][1]
	})
	for _, key := range coverageOrder {
		c := coverage[key]
		if c.Expected > 0 {
			c.FillwireRatio = float64(c.Fillwire) / float64(c.Expected)
			c.ReferenceRatio = float64(c.Python) / float64(c.Expected)
		}
		report.Coverage = append(report.Coverage, *c)
	}
	report.FillwireLatency = summarize(fwLatency)
	report.PythonLatency = summarize(pyLatency)
	report.MatchedDelta = summarize(delta)
	// Reasons list what to look at; none of them is a failure by itself.
	switch {
	case len(fillwire) == 0:
		report.Verdict, report.Reasons = Inconclusive, []string{"fillwire_rows_empty"}
	case report.Matched == 0 && options.Calendar == nil:
		reason := "no_matched_minutes"
		if len(python) == 0 {
			reason = "python_rows_empty"
		}
		report.Verdict, report.Reasons = Inconclusive, []string{reason}
	default:
		report.Verdict = Reported
		if report.OHLCVMismatch > 0 {
			report.Reasons = append(report.Reasons, fmt.Sprintf("ohlcv_mismatch=%d", report.OHLCVMismatch))
		}
		if report.ValueMismatch > 0 {
			report.Reasons = append(report.Reasons, fmt.Sprintf("value_mismatch=%d", report.ValueMismatch))
		}
		if missingSessions > 0 {
			report.Reasons = append(report.Reasons, fmt.Sprintf("missing_sessions=%d", missingSessions))
		}
		if report.FillwireLateReceipts > 0 {
			report.Reasons = append(report.Reasons, fmt.Sprintf("fillwire_late_receipts=%d", report.FillwireLateReceipts))
		}
	}
	return report
}

// seedSessions adds an empty session for every requested date and scope pair
// that has expected minutes, and returns the scope it used.
func seedSessions(sides map[sessionKey][2][]Row, options Options) string {
	type pair struct{ symbol, venue string }
	var pairs []pair
	scope := "requested"
	if len(options.Symbols) > 0 && len(options.Venues) > 0 {
		for _, symbol := range options.Symbols {
			for _, venue := range options.Venues {
				pairs = append(pairs, pair{symbol, venue})
			}
		}
	} else {
		scope = "observed_pairs"
		seen := map[pair]bool{}
		for k := range sides {
			if p := (pair{k.symbol, k.venue}); !seen[p] {
				seen[p] = true
				pairs = append(pairs, p)
			}
		}
	}
	from, errFrom := time.Parse("2006-01-02", options.From)
	to, errTo := time.Parse("2006-01-02", options.To)
	if errFrom != nil || errTo != nil {
		return scope
	}
	for day := from; !day.After(to); day = day.AddDate(0, 0, 1) {
		date := day.Format("2006-01-02")
		for _, p := range pairs {
			k := sessionKey{p.symbol, p.venue, date}
			if _, ok := sides[k]; ok {
				continue
			}
			if len(expectedMinutes(options.Calendar, p.venue, date)) > 0 {
				sides[k] = [2][]Row{}
			}
		}
	}
	return scope
}

// expectedMinutes maps every minute start (Unix seconds) of the KST date
// whose session_segment_of label for venue is not UNKNOWN to that label: the
// bars a complete writer could store. A closed day has none.
func expectedMinutes(calendar *marketminute.Calendar, venue, date string) map[int64]string {
	day, err := time.ParseInLocation("2006-01-02", date, kst.Zone)
	out := map[int64]string{}
	if err != nil {
		return out
	}
	for minute := 0; minute < 24*60; minute++ {
		at := day.Add(time.Duration(minute) * time.Minute)
		if segment := calendar.Segment("kr", venue, at); segment != marketminute.SegmentUnknown {
			out[at.Unix()] = segment
		}
	}
	return out
}

func minuteSet(rows []Row) map[int64]bool {
	out := make(map[int64]bool, len(rows))
	for _, r := range rows {
		out[r.TimeUTC.Unix()] = true
	}
	return out
}

// late counts first receipts more than after past the bar's close.
func late(rows []Row, after time.Duration) int {
	n := 0
	for _, r := range rows {
		if r.RetrievedAt.Sub(r.TimeUTC.Add(time.Minute)) > after {
			n++
		}
	}
	return n
}

func compareSession(k sessionKey, fw, py []Row, delta *[]float64) Session {
	session := Session{Symbol: k.symbol, Venue: k.venue, SessionDate: k.date, FillwireRows: len(fw), PythonRows: len(py)}
	switch {
	case len(fw) == 0 && len(py) == 0:
		session.Missing = "both"
	case len(fw) == 0:
		session.Missing = "fillwire"
	case len(py) == 0:
		session.Missing = "python"
	}
	byTime := func(rows []Row) map[int64]Row {
		out := make(map[int64]Row, len(rows))
		for _, r := range rows {
			if _, dup := out[r.TimeUTC.Unix()]; !dup {
				out[r.TimeUTC.Unix()] = r
			}
		}
		return out
	}
	fwBy, pyBy := byTime(fw), byTime(py)
	var minutes []int64
	for t := range fwBy {
		minutes = append(minutes, t)
	}
	for t := range pyBy {
		if _, ok := fwBy[t]; !ok {
			minutes = append(minutes, t)
		}
	}
	slices.Sort(minutes)
	for _, t := range minutes {
		a, inFW := fwBy[t]
		b, inPY := pyBy[t]
		stamp := time.Unix(t, 0).UTC().Format("2006-01-02T15:04:05Z")
		switch {
		case inFW && inPY:
			session.Matched++
			*delta = append(*delta, a.RetrievedAt.Sub(b.RetrievedAt).Seconds())
			fields, ohlcv, value := differ(a, b)
			if len(fields) == 0 {
				continue
			}
			if ohlcv {
				session.OHLCVMismatch++
			}
			if value {
				session.ValueMismatch++
			}
			if len(session.Mismatches) < maxListed {
				session.Mismatches = append(session.Mismatches, Mismatch{TimeUTC: stamp, Fields: fields, Fillwire: brief(a), Python: brief(b)})
			}
		case inFW:
			session.OnlyFillwireCount++
			if len(session.OnlyFillwire) < maxListed {
				session.OnlyFillwire = append(session.OnlyFillwire, stamp)
			}
		default:
			session.OnlyPythonCount++
			if len(session.OnlyPython) < maxListed {
				session.OnlyPython = append(session.OnlyPython, stamp)
			}
		}
	}
	session.FillwireGapMinutes, session.FillwireLongestGap = gaps(fw)
	session.PythonGapMinutes, session.PythonLongestGap = gaps(py)
	return session
}

// differ lists the differing fields, whether any is an OHLCV or label field,
// and whether value differs. The two are counted independently: one minute
// can count in both totals.
func differ(a, b Row) ([]string, bool, bool) {
	var fields []string
	ohlcv, valueDiffers := false, false
	pairs := []struct {
		name string
		x, y string
	}{{"open", a.Open, b.Open}, {"high", a.High, b.High}, {"low", a.Low, b.Low}, {"close", a.Close, b.Close}, {"volume", a.Volume, b.Volume}}
	for _, p := range pairs {
		if !decimalEqual(p.x, p.y) {
			fields = append(fields, p.name)
			ohlcv = true
		}
	}
	if a.SessionSegment != b.SessionSegment {
		fields = append(fields, "session_segment")
		ohlcv = true
	}
	switch {
	case a.Value == nil && b.Value == nil:
	case a.Value == nil || b.Value == nil || !decimalEqual(*a.Value, *b.Value):
		fields = append(fields, "value")
		valueDiffers = true
	}
	return fields, ohlcv, valueDiffers
}

func decimalEqual(x, y string) bool {
	a, okA := new(big.Rat).SetString(strings.TrimSpace(x))
	b, okB := new(big.Rat).SetString(strings.TrimSpace(y))
	if !okA || !okB {
		return x == y
	}
	return a.Cmp(b) == 0
}

func brief(r Row) string {
	value := "null"
	if r.Value != nil {
		value = *r.Value
	}
	return fmt.Sprintf("%s %s/%s/%s/%s v=%s val=%s", r.SessionSegment, r.Open, r.High, r.Low, r.Close, r.Volume, value)
}

// gaps counts missing minutes between consecutive rows of the same labelled
// segment (UNKNOWN rows are not a continuous session and are skipped).
func gaps(rows []Row) (missing, longest int) {
	bySegment := map[string][]int64{}
	for _, r := range rows {
		if r.SessionSegment == "UNKNOWN" {
			continue
		}
		bySegment[r.SessionSegment] = append(bySegment[r.SessionSegment], r.TimeUTC.Unix()/60)
	}
	for _, list := range bySegment {
		slices.Sort(list)
		list = slices.Compact(list)
		for i := 1; i < len(list); i++ {
			if hole := int(list[i]-list[i-1]) - 1; hole > 0 {
				missing += hole
				longest = max(longest, hole)
			}
		}
	}
	return missing, longest
}

func latency(r Row) float64 {
	return r.RetrievedAt.Sub(r.TimeUTC.Add(time.Minute)).Seconds()
}

func summarize(values []float64) Latency {
	if len(values) == 0 {
		return Latency{}
	}
	sorted := slices.Clone(values)
	slices.Sort(sorted)
	at := func(q float64) float64 {
		index := int(q*float64(len(sorted)-1) + 0.5)
		return sorted[index]
	}
	return Latency{Count: len(sorted), P50: at(0.5), P95: at(0.95), Max: sorted[len(sorted)-1]}
}

// DecodeJSONL reads rows, one JSON object per line; blank lines are skipped.
func DecodeJSONL(data []byte) ([]Row, error) {
	rows, _, err := decodeJSONL(data, false)
	return rows, err
}

// DecodeCompareJSONL accepts an unterminated last record if it decodes and
// counts it as truncated only when decoding fails.
func DecodeCompareJSONL(data []byte) ([]Row, int, error) {
	return decodeJSONL(data, true)
}

func decodeJSONL(data []byte, allowTruncatedTail bool) ([]Row, int, error) {
	var rows []Row
	lines := strings.Split(string(data), "\n")
	for number, line := range lines {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		var row Row
		if err := json.Unmarshal([]byte(line), &row); err != nil {
			if allowTruncatedTail && number == len(lines)-1 {
				return rows, 1, nil
			}
			return nil, 0, fmt.Errorf("krcompare: line %d is not a row", number+1)
		}
		if row.TimeUTC.IsZero() || row.RetrievedAt.IsZero() || row.Symbol == "" || row.Venue == "" || row.SessionDateKST == "" {
			return nil, 0, fmt.Errorf("krcompare: line %d lacks time_utc, retrieved_at, symbol, venue or session_date_kst", number+1)
		}
		rows = append(rows, row)
	}
	return rows, 0, nil
}

// Filter keeps rows of the given KST dates (inclusive range) and, when
// symbols or venues is non-empty, of those symbols and venues.
func Filter(rows []Row, from, to string, symbols, venues map[string]bool) []Row {
	out := rows[:0:0]
	for _, r := range rows {
		if r.SessionDateKST < from || r.SessionDateKST > to {
			continue
		}
		if len(symbols) > 0 && !symbols[r.Symbol] {
			continue
		}
		if len(venues) > 0 && !venues[r.Venue] {
			continue
		}
		out = append(out, r)
	}
	return out
}

// FilterBatch keeps rows whose batch_id starts with prefix. The table filter
// does the same in SQL (starts_with).
func FilterBatch(rows []Row, prefix string) []Row {
	out := rows[:0:0]
	for _, r := range rows {
		if strings.HasPrefix(r.BatchID, prefix) {
			out = append(out, r)
		}
	}
	return out
}
