package usminute

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math/big"
	"sort"
	"strings"
	"time"
)

// PythonBatchPrefixes are the batch_id prefixes of auto_trader's writers: the
// session-minutes collector (new_batch_id) and the HTTP ingest
// (minute_ingest.build_batch_id).
var PythonBatchPrefixes = []string{"session-minutes-us-", "minutes-ingest-us-"}

// IsFillwireBatch reports a batch_id this writer stamped.
func IsFillwireBatch(batchID string) bool { return strings.HasPrefix(batchID, BatchPrefix+"-") }

// IsPythonBatch reports a batch_id auto_trader's writers stamped.
func IsPythonBatch(batchID string) bool {
	for _, prefix := range PythonBatchPrefixes {
		if strings.HasPrefix(batchID, prefix) {
			return true
		}
	}
	return false
}

// CompareOptions bounds a comparison. A zero From/To takes the span of the
// fillwire rows, so minutes fillwire never polled are not counted as gaps.
type CompareOptions struct {
	From, To time.Time // time_utc window, From inclusive, To exclusive
	// Examples caps the keys listed per finding. Zero takes 20.
	Examples int
}

// LatencyStats summarises retrieved_at - (time_utc + 1 min) in seconds.
type LatencyStats struct {
	Count int     `json:"count"`
	P50   float64 `json:"p50_s"`
	P90   float64 `json:"p90_s"`
	P99   float64 `json:"p99_s"`
	Max   float64 `json:"max_s"`
}

// FieldMismatch is one key whose rows differ.
type FieldMismatch struct {
	TimeUTC  string   `json:"time_utc"`
	Symbol   string   `json:"symbol"`
	Venue    string   `json:"venue"`
	Fields   []string `json:"fields"`
	Fillwire string   `json:"fillwire"`
	Python   string   `json:"python"`
}

// KeyRef names one row key.
type KeyRef struct {
	TimeUTC string `json:"time_utc"`
	Symbol  string `json:"symbol"`
	Venue   string `json:"venue"`
}

// VenueCompare is the same-key comparison of one venue.
type VenueCompare struct {
	Venue        string          `json:"venue"`
	Fillwire     int             `json:"fillwire_rows"`
	Python       int             `json:"python_rows"`
	Matched      int             `json:"matched"`
	Equal        int             `json:"equal"`
	Mismatched   int             `json:"mismatched"`
	OnlyFillwire int             `json:"only_fillwire"`
	OnlyPython   int             `json:"only_python"`
	Mismatches   []FieldMismatch `json:"mismatch_examples,omitempty"`
	FillwireGaps []KeyRef        `json:"only_python_examples,omitempty"`
	PythonGaps   []KeyRef        `json:"only_fillwire_examples,omitempty"`
	// Latency is over the matched keys, per writer.
	LatencyFillwire LatencyStats `json:"latency_fillwire"`
	LatencyPython   LatencyStats `json:"latency_python"`
	// FillwireFirst counts matched keys whose fillwire receipt came first.
	FillwireFirst int `json:"fillwire_first"`
}

// CrossSource compares fillwire KIS_DAY bars to Python TOSS_INTEGRATED bars of
// the same minute and symbol, both labelled US_DAY: Toss also writes its
// pre/regular/post windows and a KIS_DAY bar outside the window is UNKNOWN,
// and neither is day-market data. The feeds differ, so this is a report, not
// an equality check.
type CrossSource struct {
	KISDayRows     int    `json:"kis_day_rows"`
	TossRows       int    `json:"toss_integrated_rows"`
	SameMinute     int    `json:"same_minute"`
	CloseEqual     int    `json:"close_equal"`
	OHLCEqual      int    `json:"ohlc_equal"`
	OnlyKISDay     int    `json:"only_kis_day"`
	OnlyToss       int    `json:"only_toss"`
	MaxCloseDiff   string `json:"max_close_abs_diff"`
	MaxCloseDiffAt KeyRef `json:"max_close_abs_diff_at"`
}

// SymbolGaps counts minutes missing inside one writer's own first-to-last span
// of a symbol x venue x session_date. A thin symbol has minutes without
// trades, so these are information, not failures.
type SymbolGaps struct {
	Symbol      string `json:"symbol"`
	Venue       string `json:"venue"`
	SessionDate string `json:"session_date"`
	Writer      string `json:"writer"`
	Rows        int    `json:"rows"`
	Missing     int    `json:"missing_minutes"`
}

// CompareReport is the compare tool's answer.
type CompareReport struct {
	From          string         `json:"from"`
	To            string         `json:"to"`
	Symbols       int            `json:"symbols"`
	Venues        []VenueCompare `json:"venues"`
	CrossSource   CrossSource    `json:"cross_source_day_market"`
	Gaps          []SymbolGaps   `json:"internal_gaps,omitempty"`
	TruncatedTail int            `json:"truncated_tail,omitempty"`
	// OK is true when every matched key is equal (gaps are reported, not
	// judged: the two writers poll on their own schedules).
	OK bool `json:"ok"`
}

// Window resolves the comparison window: a zero bound takes the span of the
// fillwire rows (To one minute past the last). It refuses a window that is
// empty or reversed, which would compare zero keys and still report ok.
func Window(fillwire []Row, from, to time.Time) (time.Time, time.Time, error) {
	if from.IsZero() || to.IsZero() {
		lo, hi := span(fillwire)
		if from.IsZero() {
			from = lo
		}
		if to.IsZero() {
			to = hi.Add(time.Minute)
		}
	}
	if from.IsZero() || !from.Before(to) {
		return time.Time{}, time.Time{}, fmt.Errorf("usminute: comparison window %s to %s is empty", from.UTC().Format(time.RFC3339), to.UTC().Format(time.RFC3339))
	}
	return from.UTC(), to.UTC(), nil
}

// Compare compares fillwire's rows to Python's. Only symbols fillwire wrote
// are compared, inside the time window. Rows are de-duplicated by key, the
// earliest receipt winning (that is what the table keeps).
func Compare(fillwire, python []Row, options CompareOptions) CompareReport {
	if options.Examples <= 0 {
		options.Examples = 20
	}
	from, to, err := Window(fillwire, options.From, options.To)
	if err != nil {
		// An empty window proves nothing: never report it as a match.
		return CompareReport{From: options.From.UTC().Format(time.RFC3339), To: options.To.UTC().Format(time.RFC3339)}
	}
	symbols := map[string]bool{}
	for _, row := range fillwire {
		symbols[row.Symbol] = true
	}
	inWindow := func(row Row) bool {
		return symbols[row.Symbol] && !row.TimeUTC.Before(from) && row.TimeUTC.Before(to)
	}
	ours := firstReceipts(fillwire, inWindow)
	theirs := firstReceipts(python, inWindow)

	report := CompareReport{From: from.UTC().Format(time.RFC3339), To: to.UTC().Format(time.RFC3339), Symbols: len(symbols), OK: true}
	venues := map[string]bool{}
	for key := range ours {
		venues[key.Venue] = true
	}
	for key := range theirs {
		if key.Venue != VenueTossIntegrated {
			venues[key.Venue] = true
		}
	}
	for _, venue := range sortedKeys(venues) {
		result := compareVenue(venue, ours, theirs, options.Examples)
		if result.Mismatched > 0 {
			report.OK = false
		}
		report.Venues = append(report.Venues, result)
	}
	report.CrossSource = crossSource(ours, theirs)
	report.Gaps = append(internalGaps("fillwire", ours), internalGaps("python", theirs)...)
	return report
}

func span(rows []Row) (time.Time, time.Time) {
	var lo, hi time.Time
	for index, row := range rows {
		if index == 0 || row.TimeUTC.Before(lo) {
			lo = row.TimeUTC
		}
		if index == 0 || row.TimeUTC.After(hi) {
			hi = row.TimeUTC
		}
	}
	return lo.UTC(), hi.UTC()
}

func firstReceipts(rows []Row, keep func(Row) bool) map[Key]Row {
	out := map[Key]Row{}
	for _, row := range rows {
		if !keep(row) {
			continue
		}
		key := row.Key()
		if existing, ok := out[key]; ok && !row.RetrievedAt.Before(existing.RetrievedAt) {
			continue
		}
		out[key] = row
	}
	return out
}

func sortedKeys(set map[string]bool) []string {
	out := make([]string, 0, len(set))
	for key := range set {
		out = append(out, key)
	}
	sort.Strings(out)
	return out
}

func sortedRowKeys(rows map[Key]Row) []Key {
	keys := make([]Key, 0, len(rows))
	for key := range rows {
		keys = append(keys, key)
	}
	sort.Slice(keys, func(i, j int) bool {
		a, b := keys[i], keys[j]
		if a.Venue != b.Venue {
			return a.Venue < b.Venue
		}
		if a.Symbol != b.Symbol {
			return a.Symbol < b.Symbol
		}
		return a.TimeUTC.Before(b.TimeUTC)
	})
	return keys
}

func ref(key Key) KeyRef {
	return KeyRef{TimeUTC: key.TimeUTC.Format(time.RFC3339), Symbol: key.Symbol, Venue: key.Venue}
}

func compareVenue(venue string, ours, theirs map[Key]Row, examples int) VenueCompare {
	result := VenueCompare{Venue: venue}
	var ourLatency, theirLatency []float64
	for _, key := range sortedRowKeys(ours) {
		if key.Venue != venue {
			continue
		}
		result.Fillwire++
		mine := ours[key]
		other, ok := theirs[key]
		if !ok {
			result.OnlyFillwire++
			if len(result.PythonGaps) < examples {
				result.PythonGaps = append(result.PythonGaps, ref(key))
			}
			continue
		}
		result.Matched++
		ourLatency = append(ourLatency, latency(mine))
		theirLatency = append(theirLatency, latency(other))
		if mine.RetrievedAt.Before(other.RetrievedAt) {
			result.FillwireFirst++
		}
		fields := differingFields(mine, other)
		if len(fields) == 0 {
			result.Equal++
			continue
		}
		result.Mismatched++
		if len(result.Mismatches) < examples {
			result.Mismatches = append(result.Mismatches, FieldMismatch{
				TimeUTC: key.TimeUTC.Format(time.RFC3339), Symbol: key.Symbol, Venue: key.Venue,
				Fields: fields, Fillwire: summary(mine), Python: summary(other),
			})
		}
	}
	for _, key := range sortedRowKeys(theirs) {
		if key.Venue != venue {
			continue
		}
		result.Python++
		if _, ok := ours[key]; !ok {
			result.OnlyPython++
			if len(result.FillwireGaps) < examples {
				result.FillwireGaps = append(result.FillwireGaps, ref(key))
			}
		}
	}
	result.LatencyFillwire = stats(ourLatency)
	result.LatencyPython = stats(theirLatency)
	return result
}

// differingFields compares every stored column but retrieved_at and batch_id.
// Decimals compare by value: the table returns NUMERIC in its own scale.
func differingFields(a, b Row) []string {
	var fields []string
	add := func(name string, equal bool) {
		if !equal {
			fields = append(fields, name)
		}
	}
	add("session_date", a.SessionDate == b.SessionDate)
	add("session_segment", a.SessionSegment == b.SessionSegment)
	add("source", a.Source == b.Source)
	add("open", decimalEqual(a.Open, b.Open))
	add("high", decimalEqual(a.High, b.High))
	add("low", decimalEqual(a.Low, b.Low))
	add("close", decimalEqual(a.Close, b.Close))
	add("volume", decimalEqual(a.Volume, b.Volume))
	switch {
	case a.Value == nil || b.Value == nil:
		add("value", a.Value == nil && b.Value == nil)
	default:
		add("value", decimalEqual(*a.Value, *b.Value))
	}
	return fields
}

func summary(row Row) string {
	value := "null"
	if row.Value != nil {
		value = *row.Value
	}
	return fmt.Sprintf("%s %s %s o=%s h=%s l=%s c=%s v=%s value=%s", row.SessionDate, row.SessionSegment, row.Source,
		row.Open, row.High, row.Low, row.Close, row.Volume, value)
}

func decimal(raw string) (*big.Rat, bool) {
	return new(big.Rat).SetString(strings.TrimSpace(raw))
}

func decimalEqual(a, b string) bool {
	left, okA := decimal(a)
	right, okB := decimal(b)
	if !okA || !okB {
		return a == b
	}
	return left.Cmp(right) == 0
}

func latency(row Row) float64 {
	return row.RetrievedAt.Sub(row.TimeUTC.Add(time.Minute)).Seconds()
}

func stats(samples []float64) LatencyStats {
	if len(samples) == 0 {
		return LatencyStats{}
	}
	sort.Float64s(samples)
	at := func(quantile float64) float64 {
		index := int(quantile * float64(len(samples)-1))
		return round(samples[index])
	}
	return LatencyStats{Count: len(samples), P50: at(0.5), P90: at(0.9), P99: at(0.99), Max: round(samples[len(samples)-1])}
}

func round(value float64) float64 {
	return float64(int64(value*1000+0.5*sign(value))) / 1000
}

func sign(value float64) float64 {
	if value < 0 {
		return -1
	}
	return 1
}

func crossSource(ours, theirs map[Key]Row) CrossSource {
	result := CrossSource{MaxCloseDiff: "0"}
	toss := map[Key]Row{}
	for key, row := range theirs {
		if key.Venue == VenueTossIntegrated && row.SessionSegment == SegmentDay {
			result.TossRows++
			toss[Key{TimeUTC: key.TimeUTC, Symbol: key.Symbol}] = row
		}
	}
	maxDiff := new(big.Rat)
	matchedToss := map[Key]bool{}
	for _, key := range sortedRowKeys(ours) {
		mine := ours[key]
		if key.Venue != VenueKISDay || mine.SessionSegment != SegmentDay {
			continue
		}
		result.KISDayRows++
		bare := Key{TimeUTC: key.TimeUTC, Symbol: key.Symbol}
		other, ok := toss[bare]
		if !ok {
			result.OnlyKISDay++
			continue
		}
		matchedToss[bare] = true
		result.SameMinute++
		if decimalEqual(mine.Close, other.Close) {
			result.CloseEqual++
		}
		if decimalEqual(mine.Open, other.Open) && decimalEqual(mine.High, other.High) &&
			decimalEqual(mine.Low, other.Low) && decimalEqual(mine.Close, other.Close) {
			result.OHLCEqual++
		}
		left, okA := decimal(mine.Close)
		right, okB := decimal(other.Close)
		if okA && okB {
			diff := new(big.Rat).Sub(left, right)
			diff.Abs(diff)
			if diff.Cmp(maxDiff) > 0 {
				maxDiff = diff
				result.MaxCloseDiff = diff.FloatString(6)
				result.MaxCloseDiffAt = ref(key)
			}
		}
	}
	result.OnlyToss = result.TossRows - len(matchedToss)
	return result
}

func internalGaps(writer string, rows map[Key]Row) []SymbolGaps {
	type group struct {
		symbol, venue, date string
	}
	minutes := map[group][]time.Time{}
	for key, row := range rows {
		if key.Venue == VenueTossIntegrated {
			continue
		}
		g := group{key.Symbol, key.Venue, row.SessionDate}
		minutes[g] = append(minutes[g], key.TimeUTC)
	}
	var out []SymbolGaps
	for g, stamps := range minutes {
		sort.Slice(stamps, func(i, j int) bool { return stamps[i].Before(stamps[j]) })
		expected := int(stamps[len(stamps)-1].Sub(stamps[0])/time.Minute) + 1
		if missing := expected - len(stamps); missing > 0 {
			out = append(out, SymbolGaps{Symbol: g.symbol, Venue: g.venue, SessionDate: g.date, Writer: writer, Rows: len(stamps), Missing: missing})
		}
	}
	sort.Slice(out, func(i, j int) bool {
		a, b := out[i], out[j]
		if a.Writer != b.Writer {
			return a.Writer < b.Writer
		}
		if a.Venue != b.Venue {
			return a.Venue < b.Venue
		}
		if a.Symbol != b.Symbol {
			return a.Symbol < b.Symbol
		}
		return a.SessionDate < b.SessionDate
	})
	return out
}

const maxJSONLRow = 1 << 20

// ReadRows reads shadow JSONL lines. Blank lines are skipped; a malformed line
// is an error naming its line number.
func ReadRows(reader io.Reader) ([]Row, error) {
	scanner := bufio.NewScanner(reader)
	scanner.Buffer(make([]byte, 64*1024), maxJSONLRow)
	var rows []Row
	line := 0
	for scanner.Scan() {
		line++
		text := strings.TrimSpace(scanner.Text())
		if text == "" {
			continue
		}
		var row Row
		if err := json.Unmarshal([]byte(text), &row); err != nil {
			return nil, fmt.Errorf("usminute: line %d: %v", line, err)
		}
		rows = append(rows, row)
	}
	return rows, scanner.Err()
}

// ReadCompareRows reads a fixed-size snapshot. A final record without a
// newline counts as truncated only if its JSON cannot be decoded.
func ReadCompareRows(reader io.ReaderAt, size int64) (rows []Row, truncatedTail int, err error) {
	var block [4096]byte
	end := size
	for end > 0 {
		start := max(0, end-int64(len(block)))
		data := block[:end-start]
		if _, err := reader.ReadAt(data, start); err != nil {
			return nil, 0, err
		}
		if i := bytes.LastIndexByte(data, '\n'); i >= 0 {
			end = start + int64(i) + 1
			break
		}
		end = start
	}
	rows, err = ReadRows(io.NewSectionReader(reader, 0, end))
	if err != nil || end == size {
		return rows, 0, err
	}
	if size-end >= maxJSONLRow {
		return nil, 0, fmt.Errorf("usminute: final line exceeds the JSONL row size limit")
	}
	tail := make([]byte, size-end)
	if _, err := reader.ReadAt(tail, end); err != nil {
		return nil, 0, err
	}
	if tail = bytes.TrimSpace(tail); len(tail) == 0 {
		return rows, 0, nil
	}
	var row Row
	if err := json.Unmarshal(tail, &row); err != nil {
		return rows, 1, nil
	}
	return append(rows, row), 0, nil
}

// selectSQL reads stored rows of some symbols in a time window. NUMERIC
// and DATE are read as text so no value goes through a float. It reads the
// public base table, not its _evidence view (the writer role can SELECT only
// the former), and skips cache and legacy rows: they carry no receipt and
// their metadata is NULL.
const selectSQL = `SELECT time, session_date::text, symbol, exchange, session_segment, source,
       open::text, high::text, low::text, close::text, volume::text, value::text,
       retrieved_at, batch_id
FROM ` + Table + `
WHERE symbol = ANY($1::text[]) AND time >= $2 AND time < $3
  AND retrieved_at IS NOT NULL AND batch_id IS NOT NULL AND session_date IS NOT NULL
  AND session_segment IS NOT NULL AND source IS NOT NULL`

// LoadStoredRows reads the table's rows for symbols in [from, to) and splits
// them by writer: fillwire's batch prefix, auto_trader's prefixes, and the
// rest (counted, not compared).
func LoadStoredRows(ctx context.Context, db querier, symbols []string, from, to time.Time) (fillwire, python []Row, other int, err error) {
	rows, err := db.Query(ctx, selectSQL, symbols, from.UTC(), to.UTC())
	if err != nil {
		return nil, nil, 0, fmt.Errorf("usminute: stored rows read failed (%s)", ErrorClass(err))
	}
	defer rows.Close()
	for rows.Next() {
		var row Row
		if err := rows.Scan(&row.TimeUTC, &row.SessionDate, &row.Symbol, &row.Venue, &row.SessionSegment, &row.Source,
			&row.Open, &row.High, &row.Low, &row.Close, &row.Volume, &row.Value, &row.RetrievedAt, &row.BatchID); err != nil {
			return nil, nil, 0, fmt.Errorf("usminute: stored rows read failed (%s)", ErrorClass(err))
		}
		row.TimeUTC, row.RetrievedAt = row.TimeUTC.UTC(), row.RetrievedAt.UTC()
		switch {
		case IsFillwireBatch(row.BatchID):
			fillwire = append(fillwire, row)
		case IsPythonBatch(row.BatchID):
			python = append(python, row)
		default:
			other++
		}
	}
	if err := rows.Err(); err != nil {
		return nil, nil, 0, fmt.Errorf("usminute: stored rows read failed (%s)", ErrorClass(err))
	}
	return fillwire, python, other, nil
}
