// Package krcompare compares fillwire's KR minute rows with the rows
// auto_trader's Python session-minutes collector wrote for the same minutes
// and days (hk 7492): OHLCV, value and label equality per minute, the receipt
// latency after each bar closed, and the minutes one side has and the other
// lacks. It is pure: rows come in already read (JSONL or a read-only SELECT,
// see internal/krcomparecmd).
package krcompare

import (
	"encoding/json"
	"fmt"
	"math/big"
	"slices"
	"sort"
	"strings"
	"time"
)

// Row is one research.kr_candles_1m row, both sides in the same shape. The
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

// Verdicts and exit codes.
const (
	Pass         = "PASS"
	Block        = "BLOCK"
	Inconclusive = "INCONCLUSIVE"
)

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
}

// Report is the whole comparison.
type Report struct {
	Verdict  string    `json:"verdict"`
	Reasons  []string  `json:"reasons,omitempty"`
	Sessions []Session `json:"sessions"`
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
	OHLCVMismatch      int `json:"ohlcv_mismatch"`
	ValueMismatch      int `json:"value_mismatch"`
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
func Compare(fillwire, python []Row) Report {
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
	for _, k := range keys {
		pair := sides[k]
		session := compareSession(k, pair[0], pair[1], &delta)
		if session.Missing != "" {
			missingSessions++
		}
		report.Matched += session.Matched
		report.OHLCVMismatch += session.OHLCVMismatch
		report.ValueMismatch += session.ValueMismatch
		report.Sessions = append(report.Sessions, session)
	}
	report.FillwireLatency = summarize(fwLatency)
	report.PythonLatency = summarize(pyLatency)
	report.MatchedDelta = summarize(delta)
	switch {
	case len(fillwire) == 0:
		report.Verdict, report.Reasons = Inconclusive, []string{"fillwire_rows_empty"}
	case len(python) == 0:
		report.Verdict, report.Reasons = Inconclusive, []string{"python_rows_empty"}
	case report.Matched == 0:
		report.Verdict, report.Reasons = Inconclusive, []string{"no_matched_minutes"}
	default:
		report.Verdict = Pass
		if report.OHLCVMismatch > 0 {
			report.Reasons = append(report.Reasons, fmt.Sprintf("ohlcv_mismatch=%d", report.OHLCVMismatch))
		}
		if report.ValueMismatch > 0 {
			report.Reasons = append(report.Reasons, fmt.Sprintf("value_mismatch=%d", report.ValueMismatch))
		}
		if missingSessions > 0 {
			report.Reasons = append(report.Reasons, fmt.Sprintf("one_sided_sessions=%d", missingSessions))
		}
		if len(report.Reasons) > 0 {
			report.Verdict = Block
		}
	}
	return report
}

func compareSession(k sessionKey, fw, py []Row, delta *[]float64) Session {
	session := Session{Symbol: k.symbol, Venue: k.venue, SessionDate: k.date, FillwireRows: len(fw), PythonRows: len(py)}
	switch {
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
	var rows []Row
	for number, line := range strings.Split(string(data), "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		var row Row
		if err := json.Unmarshal([]byte(line), &row); err != nil {
			return nil, fmt.Errorf("krcompare: line %d is not a row", number+1)
		}
		if row.TimeUTC.IsZero() || row.RetrievedAt.IsZero() || row.Symbol == "" || row.Venue == "" || row.SessionDateKST == "" {
			return nil, fmt.Errorf("krcompare: line %d lacks time_utc, retrieved_at, symbol, venue or session_date_kst", number+1)
		}
		rows = append(rows, row)
	}
	return rows, nil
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
