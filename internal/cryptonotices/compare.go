package cryptonotices

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
)

// RowKey identifies one provider event.
type RowKey struct {
	Source        string
	Category      string
	Market        string
	SourceEventID string
}

func (k RowKey) less(other RowKey) bool {
	if k.Source != other.Source {
		return k.Source < other.Source
	}
	if k.Category != other.Category {
		return k.Category < other.Category
	}
	if k.Market != other.Market {
		return k.Market < other.Market
	}
	return k.SourceEventID < other.SourceEventID
}

// CompareRevision is one market_event_revisions row loaded for comparison.
type CompareRevision struct {
	RevisionSeq       int
	ContentHash       string
	ProviderCreatedAt *time.Time
	ProviderUpdatedAt *time.Time
	ObservedAt        *time.Time
	RawPayload        string
}

// Row is one market_events row with its revisions.
type Row struct {
	Key                RowKey
	Title              *string
	Symbol             *string
	EventDate          string
	ReleaseTimeUTC     *time.Time
	ReleaseTimeLocal   *time.Time
	SourceTimezone     *string
	TimeHint           *string
	Status             string
	SourceURL          *string
	ProviderCreatedAt  *time.Time
	ProviderCreatedRaw *string
	ProviderUpdatedAt  *time.Time
	ProviderUpdatedRaw *string
	FirstReceivedAt    *time.Time
	FetchedAt          *time.Time
	RawPayload         string
	Revisions          []CompareRevision
}

// Diff is one difference entry. RevisionSeq is set for a revision-row
// difference; Field is set for a field mismatch.
type Diff struct {
	Source        string `json:"source"`
	Category      string `json:"category"`
	Market        string `json:"market"`
	SourceEventID string `json:"source_event_id"`
	RevisionSeq   *int   `json:"revision_seq,omitempty"`
	Field         string `json:"field,omitempty"`
	Reference     any    `json:"reference,omitempty"`
	Candidate     any    `json:"candidate,omitempty"`
}

// WindowCounts is one side's actual in-window observations for one exchange.
type WindowCounts struct {
	Events    int `json:"events"`
	Revisions int `json:"revisions"`
}

// SourceCoverage is the cutover coverage gate for one requested exchange.
type SourceCoverage struct {
	Source             string `json:"source"`
	ReferenceEvents    int    `json:"reference_events"`
	ReferenceRevisions int    `json:"reference_revisions"`
	CandidateEvents    int    `json:"candidate_events"`
	CandidateRevisions int    `json:"candidate_revisions"`
	Complete           bool   `json:"complete"`
}

// CompareReport is the parity report between the Python reference database
// and the Go candidate database over one window.
type CompareReport struct {
	Window           Window           `json:"window"`
	Sources          []string         `json:"sources"`
	ReferenceRows    int              `json:"reference_rows"`
	CandidateRows    int              `json:"candidate_rows"`
	Coverage         []SourceCoverage `json:"coverage"`
	CoverageComplete bool             `json:"coverage_complete"`
	Inconclusive     bool             `json:"inconclusive"`
	PythonOnly       []Diff           `json:"python_only"`
	GoOnly           []Diff           `json:"go_only"`
	Differences      []Diff           `json:"differences"`
	Parity           bool             `json:"parity"`
}

// Window is a half-open receipt-time window [From, To).
type Window struct {
	From time.Time `json:"from"`
	To   time.Time `json:"to"`
}

// WindowReader reads one database under a single READ ONLY REPEATABLE READ
// transaction, so event rows and revision rows share one snapshot.
type WindowReader struct {
	tx pgx.Tx
}

// OpenWindowReader starts the snapshot transaction.
func OpenWindowReader(ctx context.Context, conn *pgx.Conn) (*WindowReader, error) {
	tx, err := conn.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		return nil, fmt.Errorf("cryptonotices: read-only repeatable-read transaction refused")
	}
	return &WindowReader{tx: tx}, nil
}

// Close ends the read transaction.
func (r *WindowReader) Close(ctx context.Context) {
	err := r.tx.Rollback(context.WithoutCancel(ctx))
	if err != nil && !errors.Is(err, pgx.ErrTxClosed) {
		_ = err
	}
}

// EligibleKeys returns the union of provider keys with an event first received
// in the window or a revision observed in the window, plus each requested
// exchange's actual in-window event and revision counts.
func (r *WindowReader) EligibleKeys(ctx context.Context, sources []string, category, market string, window Window) ([]RowKey, map[string]WindowCounts, error) {
	counts := make(map[string]WindowCounts, len(sources))
	for _, source := range sources {
		counts[source] = WindowCounts{}
	}
	seen := map[RowKey]bool{}

	rows, err := r.tx.Query(ctx, `
SELECT source, category, market, source_event_id
FROM public.market_events
WHERE source = ANY($1::text[]) AND category = $2 AND market = $3
  AND first_received_at >= $4::timestamptz AND first_received_at < $5::timestamptz`,
		sources, category, market, window.From.UTC(), window.To.UTC())
	if err != nil {
		return nil, nil, fmt.Errorf("cryptonotices: market_events key read failed")
	}
	for rows.Next() {
		var key RowKey
		if err := rows.Scan(&key.Source, &key.Category, &key.Market, &key.SourceEventID); err != nil {
			return nil, nil, fmt.Errorf("cryptonotices: market_events key scan failed")
		}
		seen[key] = true
		counts[key.Source] = WindowCounts{Events: counts[key.Source].Events + 1, Revisions: counts[key.Source].Revisions}
	}
	if err := rows.Err(); err != nil {
		return nil, nil, fmt.Errorf("cryptonotices: market_events key read failed")
	}

	revRows, err := r.tx.Query(ctx, `
SELECT source, category, market, source_event_id
FROM public.market_event_revisions
WHERE source = ANY($1::text[]) AND category = $2 AND market = $3
  AND observed_at >= $4::timestamptz AND observed_at < $5::timestamptz`,
		sources, category, market, window.From.UTC(), window.To.UTC())
	if err != nil {
		return nil, nil, fmt.Errorf("cryptonotices: market_event_revisions key read failed")
	}
	for revRows.Next() {
		var key RowKey
		if err := revRows.Scan(&key.Source, &key.Category, &key.Market, &key.SourceEventID); err != nil {
			return nil, nil, fmt.Errorf("cryptonotices: market_event_revisions key scan failed")
		}
		seen[key] = true
		value := counts[key.Source]
		value.Revisions++
		counts[key.Source] = value
	}
	if err := revRows.Err(); err != nil {
		return nil, nil, fmt.Errorf("cryptonotices: market_event_revisions key read failed")
	}

	keys := make([]RowKey, 0, len(seen))
	for key := range seen {
		keys = append(keys, key)
	}
	sort.Slice(keys, func(i, j int) bool { return keys[i].less(keys[j]) })
	return keys, counts, nil
}

// LoadKeys loads the current event rows and full revision histories for the
// supplied provider keys under this reader's snapshot.
func (r *WindowReader) LoadKeys(ctx context.Context, keys []RowKey) ([]Row, error) {
	if len(keys) == 0 {
		return nil, nil
	}
	sources := make([]string, len(keys))
	categories := make([]string, len(keys))
	markets := make([]string, len(keys))
	ids := make([]string, len(keys))
	for i, key := range keys {
		sources[i], categories[i], markets[i], ids[i] = key.Source, key.Category, key.Market, key.SourceEventID
	}

	rows, err := r.tx.Query(ctx, `
SELECT e.source, e.category, e.market, e.source_event_id, e.title, e.symbol, e.event_date::text,
       e.release_time_utc, e.release_time_local, e.source_timezone, e.time_hint, e.status, e.source_url,
       e.provider_created_at, e.provider_created_raw, e.provider_updated_at, e.provider_updated_raw,
       e.first_received_at, e.fetched_at, e.raw_payload_json::text
FROM public.market_events e
JOIN unnest($1::text[], $2::text[], $3::text[], $4::text[]) AS k(source, category, market, source_event_id)
  ON e.source = k.source AND e.category = k.category AND e.market = k.market
 AND e.source_event_id = k.source_event_id
ORDER BY e.source, e.source_event_id`, sources, categories, markets, ids)
	if err != nil {
		return nil, fmt.Errorf("cryptonotices: market_events read failed")
	}
	var out []Row
	byKey := map[RowKey]int{}
	for rows.Next() {
		row, err := scanEventRow(rows)
		if err != nil {
			return nil, err
		}
		byKey[row.Key] = len(out)
		out = append(out, row)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("cryptonotices: market_events read failed")
	}

	revRows, err := r.tx.Query(ctx, `
SELECT r.source, r.category, r.market, r.source_event_id, r.revision_seq, r.content_hash,
       r.provider_created_at, r.provider_updated_at, r.observed_at, r.raw_payload_json::text
FROM public.market_event_revisions r
JOIN unnest($1::text[], $2::text[], $3::text[], $4::text[]) AS k(source, category, market, source_event_id)
  ON r.source = k.source AND r.category = k.category AND r.market = k.market
 AND r.source_event_id = k.source_event_id
ORDER BY r.source, r.source_event_id, r.revision_seq`, sources, categories, markets, ids)
	if err != nil {
		return nil, fmt.Errorf("cryptonotices: market_event_revisions read failed")
	}
	for revRows.Next() {
		var key RowKey
		var rev CompareRevision
		var created, updated, observed pgtype.Timestamptz
		var raw pgtype.Text
		if err := revRows.Scan(&key.Source, &key.Category, &key.Market, &key.SourceEventID,
			&rev.RevisionSeq, &rev.ContentHash, &created, &updated, &observed, &raw); err != nil {
			return nil, fmt.Errorf("cryptonotices: market_event_revisions scan failed")
		}
		rev.ProviderCreatedAt = timestamptzPtr(created)
		rev.ProviderUpdatedAt = timestamptzPtr(updated)
		rev.ObservedAt = timestamptzPtr(observed)
		if raw.Valid {
			rev.RawPayload = raw.String
		}
		idx, ok := byKey[key]
		if !ok {
			// A revision without a current event row is surfaced as a placeholder row.
			out = append(out, Row{Key: key})
			idx = len(out) - 1
			byKey[key] = idx
		}
		out[idx].Revisions = append(out[idx].Revisions, rev)
	}
	if err := revRows.Err(); err != nil {
		return nil, fmt.Errorf("cryptonotices: market_event_revisions read failed")
	}
	return out, nil
}

func scanEventRow(rows pgx.Rows) (Row, error) {
	var row Row
	var title, symbol, tz, hint, sourceURL, createdRaw, updatedRaw, raw pgtype.Text
	var relUTC, created, updated, firstRec, fetched pgtype.Timestamptz
	var relLocal pgtype.Timestamp
	if err := rows.Scan(&row.Key.Source, &row.Key.Category, &row.Key.Market, &row.Key.SourceEventID,
		&title, &symbol, &row.EventDate, &relUTC, &relLocal, &tz, &hint, &row.Status, &sourceURL,
		&created, &createdRaw, &updated, &updatedRaw, &firstRec, &fetched, &raw); err != nil {
		return Row{}, fmt.Errorf("cryptonotices: market_events scan failed")
	}
	row.Title = textPtr(title)
	row.Symbol = textPtr(symbol)
	row.ReleaseTimeUTC = timestamptzPtr(relUTC)
	row.ReleaseTimeLocal = timestampPtr(relLocal)
	row.SourceTimezone = textPtr(tz)
	row.TimeHint = textPtr(hint)
	row.SourceURL = textPtr(sourceURL)
	row.ProviderCreatedAt = timestamptzPtr(created)
	row.ProviderCreatedRaw = textPtr(createdRaw)
	row.ProviderUpdatedAt = timestamptzPtr(updated)
	row.ProviderUpdatedRaw = textPtr(updatedRaw)
	row.FirstReceivedAt = timestamptzPtr(firstRec)
	row.FetchedAt = timestamptzPtr(fetched)
	if raw.Valid {
		row.RawPayload = raw.String
	}
	return row, nil
}

// LoadWindow is the single-database convenience helper: eligible keys in the
// window, then their current rows and full revision histories.
func LoadWindow(ctx context.Context, conn *pgx.Conn, sources []string, category, market string, window Window) ([]Row, error) {
	reader, err := OpenWindowReader(ctx, conn)
	if err != nil {
		return nil, err
	}
	defer reader.Close(ctx)
	keys, _, err := reader.EligibleKeys(ctx, sources, category, market, window)
	if err != nil {
		return nil, err
	}
	return reader.LoadKeys(ctx, keys)
}

func textPtr(v pgtype.Text) *string {
	if !v.Valid {
		return nil
	}
	return new(v.String)
}

func timestamptzPtr(v pgtype.Timestamptz) *time.Time {
	if !v.Valid {
		return nil
	}
	return new(v.Time.UTC())
}

func timestampPtr(v pgtype.Timestamp) *time.Time {
	if !v.Valid {
		return nil
	}
	return new(v.Time.UTC())
}

// decodeJSONPreserve decodes JSON with exact json.Number text.
func decodeJSONPreserve(raw string) (any, error) {
	decoder := json.NewDecoder(strings.NewReader(raw))
	decoder.UseNumber()
	var value any
	if err := decoder.Decode(&value); err != nil {
		return nil, err
	}
	var extra any
	if err := decoder.Decode(&extra); err == nil {
		return nil, errors.New("trailing JSON value")
	}
	return value, nil
}

// decimalRat parses a JSON number as an exact rational, supporting exponent
// notation, so JSONB numeric equality is preserved at arbitrary precision.
func decimalRat(number json.Number) (*big.Rat, bool) {
	raw := string(number)
	if raw == "" {
		return nil, false
	}
	negative := false
	if raw[0] == '-' {
		negative = true
		raw = raw[1:]
	}
	if raw == "" {
		return nil, false
	}
	exponent := 0
	if idx := strings.IndexAny(raw, "eE"); idx >= 0 {
		expText := raw[idx+1:]
		raw = raw[:idx]
		parsed, err := strconv.Atoi(expText)
		if err != nil {
			return nil, false
		}
		exponent = parsed
	}
	integer, fraction := raw, ""
	if idx := strings.IndexByte(raw, '.'); idx >= 0 {
		integer, fraction = raw[:idx], raw[idx+1:]
	}
	if integer == "" && fraction == "" {
		return nil, false
	}
	digits := integer + fraction
	for _, r := range digits {
		if r < '0' || r > '9' {
			return nil, false
		}
	}
	if digits == "" {
		return nil, false
	}
	exp := exponent - len(fraction)
	if exp > 100000 {
		return nil, false
	}
	if exp < -100000 {
		return nil, false
	}
	numerator := new(big.Int)
	if _, ok := numerator.SetString(digits, 10); !ok {
		return nil, false
	}
	ten := big.NewInt(10)
	if exp >= 0 {
		if exp > 0 {
			numerator.Mul(numerator, new(big.Int).Exp(ten, big.NewInt(int64(exp)), nil))
		}
		if negative {
			numerator.Neg(numerator)
		}
		return new(big.Rat).SetInt(numerator), true
	}
	denominator := new(big.Int).Exp(ten, big.NewInt(int64(-exp)), nil)
	if negative {
		numerator.Neg(numerator)
	}
	return new(big.Rat).SetFrac(numerator, denominator), true
}

func jsonValuesEqual(a, b any) bool {
	switch va := a.(type) {
	case nil:
		return b == nil
	case bool:
		vb, ok := b.(bool)
		return ok && va == vb
	case string:
		vb, ok := b.(string)
		return ok && va == vb
	case json.Number:
		vb, ok := b.(json.Number)
		if !ok {
			return false
		}
		ra, oka := decimalRat(va)
		rb, okb := decimalRat(vb)
		return oka && okb && ra.Cmp(rb) == 0
	case []any:
		vb, ok := b.([]any)
		if !ok || len(va) != len(vb) {
			return false
		}
		for i := range va {
			if !jsonValuesEqual(va[i], vb[i]) {
				return false
			}
		}
		return true
	case map[string]any:
		vb, ok := b.(map[string]any)
		if !ok || len(va) != len(vb) {
			return false
		}
		for key, item := range va {
			other, present := vb[key]
			if !present || !jsonValuesEqual(item, other) {
				return false
			}
		}
		return true
	default:
		return false
	}
}

// jsonbEqualStrings compares JSON payloads with PostgreSQL JSONB equality:
// unordered object keys, ordered arrays, and exact decimal numeric equality.
func jsonbEqualStrings(a, b string) bool {
	if a == b {
		return true
	}
	va, errA := decodeJSONPreserve(a)
	vb, errB := decodeJSONPreserve(b)
	if errA != nil || errB != nil {
		return a == b
	}
	return jsonValuesEqual(va, vb)
}

func displayJSON(raw string) string {
	var buffer bytes.Buffer
	if err := json.Compact(&buffer, []byte(raw)); err == nil {
		return buffer.String()
	}
	return raw
}

func timeValue(t *time.Time) any {
	if t == nil {
		return nil
	}
	return t.UTC().Format(time.RFC3339Nano)
}

func stringValue(v *string) any {
	if v == nil {
		return nil
	}
	return *v
}

func rowFields(row Row) map[string]any {
	return map[string]any{
		"title":                 stringValue(row.Title),
		"symbol":                stringValue(row.Symbol),
		"event_date":            row.EventDate,
		"release_time_utc":      timeValue(row.ReleaseTimeUTC),
		"release_time_local":    timeValue(row.ReleaseTimeLocal),
		"source_timezone":       stringValue(row.SourceTimezone),
		"time_hint":             stringValue(row.TimeHint),
		"status":                row.Status,
		"source_url":            stringValue(row.SourceURL),
		"provider_created_at":   timeValue(row.ProviderCreatedAt),
		"provider_created_raw":  stringValue(row.ProviderCreatedRaw),
		"provider_updated_at":   timeValue(row.ProviderUpdatedAt),
		"provider_updated_raw":  stringValue(row.ProviderUpdatedRaw),
		"first_received_at_set": row.FirstReceivedAt != nil,
		"fetched_at_set":        row.FetchedAt != nil,
		"raw_payload_json":      row.RawPayload,
	}
}

var comparedFields = []string{
	"title", "symbol", "event_date", "release_time_utc", "release_time_local",
	"source_timezone", "time_hint", "status", "source_url",
	"provider_created_at", "provider_created_raw", "provider_updated_at",
	"provider_updated_raw", "first_received_at_set", "fetched_at_set",
	"raw_payload_json",
}

func revisionFields(rev CompareRevision) map[string]any {
	return map[string]any{
		"content_hash":        rev.ContentHash,
		"provider_created_at": timeValue(rev.ProviderCreatedAt),
		"provider_updated_at": timeValue(rev.ProviderUpdatedAt),
		"observed_at_set":     rev.ObservedAt != nil,
		"raw_payload_json":    rev.RawPayload,
	}
}

var comparedRevisionFields = []string{
	"content_hash", "provider_created_at", "provider_updated_at", "observed_at_set", "raw_payload_json",
}

func fieldEqual(field string, reference, candidate any) bool {
	if field == "raw_payload_json" {
		ref, okRef := reference.(string)
		cand, okCand := candidate.(string)
		return okRef && okCand && jsonbEqualStrings(ref, cand)
	}
	return reflect.DeepEqual(reference, candidate)
}

func fieldDisplay(field string, value any) any {
	if field == "raw_payload_json" {
		if raw, ok := value.(string); ok {
			return displayJSON(raw)
		}
	}
	return value
}

func diffFor(key RowKey, field string, reference, candidate any) Diff {
	return Diff{
		Source: key.Source, Category: key.Category, Market: key.Market,
		SourceEventID: key.SourceEventID, Field: field,
		Reference: fieldDisplay(field, reference), Candidate: fieldDisplay(field, candidate),
	}
}

// Compare compares the reference (Python) rows against candidate (Go) rows.
// Coverage gating is applied separately by ApplyCoverage from the window
// readers' actual in-window observation counts.
func Compare(reference, candidate []Row) CompareReport {
	report := CompareReport{
		Coverage:    []SourceCoverage{},
		PythonOnly:  []Diff{},
		GoOnly:      []Diff{},
		Differences: []Diff{},
	}
	refMap := make(map[RowKey]Row, len(reference))
	for _, row := range reference {
		refMap[row.Key] = row
	}
	candMap := make(map[RowKey]Row, len(candidate))
	for _, row := range candidate {
		candMap[row.Key] = row
	}
	report.ReferenceRows = len(reference)
	report.CandidateRows = len(candidate)

	keys := make([]RowKey, 0, len(refMap)+len(candMap))
	seen := map[RowKey]bool{}
	for key := range refMap {
		if !seen[key] {
			seen[key] = true
			keys = append(keys, key)
		}
	}
	for key := range candMap {
		if !seen[key] {
			seen[key] = true
			keys = append(keys, key)
		}
	}
	sort.Slice(keys, func(i, j int) bool { return keys[i].less(keys[j]) })

	keyDiff := func(key RowKey) Diff {
		return Diff{Source: key.Source, Category: key.Category, Market: key.Market, SourceEventID: key.SourceEventID}
	}
	for _, key := range keys {
		refRow, inRef := refMap[key]
		candRow, inCand := candMap[key]
		if inRef && !inCand {
			report.PythonOnly = append(report.PythonOnly, keyDiff(key))
			continue
		}
		if inCand && !inRef {
			report.GoOnly = append(report.GoOnly, keyDiff(key))
			continue
		}
		refFields := rowFields(refRow)
		candFields := rowFields(candRow)
		for _, field := range comparedFields {
			if !fieldEqual(field, refFields[field], candFields[field]) {
				report.Differences = append(report.Differences,
					diffFor(key, field, refFields[field], candFields[field]))
			}
		}
		compareRevisions(key, refRow.Revisions, candRow.Revisions, &report)
	}
	report.Parity = len(report.PythonOnly) == 0 && len(report.GoOnly) == 0 && len(report.Differences) == 0
	return report
}

// ApplyCoverage sets the per-exchange cutover gate: parity requires no
// differences and at least one in-window event or revision observation for
// every requested exchange on both sides. With no differences but missing
// coverage the report is inconclusive and non-parity.
func ApplyCoverage(report *CompareReport, sources []string, reference, candidate map[string]WindowCounts) {
	coverage := make([]SourceCoverage, 0, len(sources))
	complete := true
	for _, source := range sources {
		ref := reference[source]
		cand := candidate[source]
		ok := ref.Events+ref.Revisions > 0 && cand.Events+cand.Revisions > 0
		if !ok {
			complete = false
		}
		coverage = append(coverage, SourceCoverage{
			Source:             source,
			ReferenceEvents:    ref.Events,
			ReferenceRevisions: ref.Revisions,
			CandidateEvents:    cand.Events,
			CandidateRevisions: cand.Revisions,
			Complete:           ok,
		})
	}
	noDiffs := len(report.PythonOnly) == 0 && len(report.GoOnly) == 0 && len(report.Differences) == 0
	report.Coverage = coverage
	report.CoverageComplete = complete
	report.Inconclusive = noDiffs && !complete
	report.Parity = noDiffs && complete
}

func compareRevisions(key RowKey, reference, candidate []CompareRevision, report *CompareReport) {
	refRevs := make(map[int]CompareRevision, len(reference))
	for _, rev := range reference {
		refRevs[rev.RevisionSeq] = rev
	}
	candRevs := make(map[int]CompareRevision, len(candidate))
	for _, rev := range candidate {
		candRevs[rev.RevisionSeq] = rev
	}
	seqs := make([]int, 0, len(refRevs)+len(candRevs))
	seen := map[int]bool{}
	for seq := range refRevs {
		if !seen[seq] {
			seen[seq] = true
			seqs = append(seqs, seq)
		}
	}
	for seq := range candRevs {
		if !seen[seq] {
			seen[seq] = true
			seqs = append(seqs, seq)
		}
	}
	sort.Ints(seqs)
	for _, seq := range seqs {
		refRev, inRef := refRevs[seq]
		candRev, inCand := candRevs[seq]
		seqCopy := seq
		if inRef && !inCand {
			report.PythonOnly = append(report.PythonOnly, Diff{
				Source: key.Source, Category: key.Category, Market: key.Market,
				SourceEventID: key.SourceEventID, RevisionSeq: &seqCopy,
				Field: "revision", Reference: revisionFields(refRev),
			})
			continue
		}
		if inCand && !inRef {
			report.GoOnly = append(report.GoOnly, Diff{
				Source: key.Source, Category: key.Category, Market: key.Market,
				SourceEventID: key.SourceEventID, RevisionSeq: &seqCopy,
				Field: "revision", Candidate: revisionFields(candRev),
			})
			continue
		}
		refFields := revisionFields(refRev)
		candFields := revisionFields(candRev)
		for _, field := range comparedRevisionFields {
			if !fieldEqual(field, refFields[field], candFields[field]) {
				diff := diffFor(key, "revision."+field, refFields[field], candFields[field])
				diff.RevisionSeq = &seqCopy
				report.Differences = append(report.Differences, diff)
			}
		}
	}
}
