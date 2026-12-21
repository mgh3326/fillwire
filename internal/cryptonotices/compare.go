package cryptonotices

import (
	"context"
	"encoding/json"
	"fmt"
	"reflect"
	"sort"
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

// CompareReport is the parity report between the Python reference database
// and the Go candidate database over one window.
type CompareReport struct {
	Window        Window   `json:"window"`
	Sources       []string `json:"sources"`
	ReferenceRows int      `json:"reference_rows"`
	CandidateRows int      `json:"candidate_rows"`
	PythonOnly    []Diff   `json:"python_only"`
	GoOnly        []Diff   `json:"go_only"`
	Differences   []Diff   `json:"differences"`
	Parity        bool     `json:"parity"`
}

// Window is a half-open receipt-time window [From, To).
type Window struct {
	From time.Time `json:"from"`
	To   time.Time `json:"to"`
}

// LoadWindow reads market_events rows and their revisions in one READ ONLY
// transaction from tx, for the requested sources/category/market and window on
// first_received_at.
func LoadWindow(ctx context.Context, conn *pgx.Conn, sources []string, category, market string, window Window) ([]Row, error) {
	tx, err := conn.BeginTx(ctx, pgx.TxOptions{AccessMode: pgx.ReadOnly})
	if err != nil {
		return nil, fmt.Errorf("cryptonotices: read-only transaction refused")
	}
	defer tx.Rollback(context.WithoutCancel(ctx))
	return LoadWindowTx(ctx, tx, sources, category, market, window)
}

// Queryer is the pgx query surface LoadWindowTx needs.
type Queryer interface {
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
}

// LoadWindowTx is LoadWindow on an existing transaction or pool.
func LoadWindowTx(ctx context.Context, q Queryer, sources []string, category, market string, window Window) ([]Row, error) {
	if len(sources) == 0 {
		return nil, nil
	}
	rows, err := q.Query(ctx, `
SELECT source, category, market, source_event_id, title, symbol, event_date::text,
       release_time_utc, release_time_local, source_timezone, time_hint, status, source_url,
       provider_created_at, provider_created_raw, provider_updated_at, provider_updated_raw,
       first_received_at, fetched_at, raw_payload_json::text
FROM public.market_events
WHERE source = ANY($1::text[]) AND category = $2 AND market = $3
  AND first_received_at >= $4::timestamptz AND first_received_at < $5::timestamptz
ORDER BY source, source_event_id`, sources, category, market, window.From.UTC(), window.To.UTC())
	if err != nil {
		return nil, fmt.Errorf("cryptonotices: market_events read failed")
	}
	var out []Row
	byKey := map[RowKey]int{}
	for rows.Next() {
		var row Row
		var title, symbol, tz, hint, sourceURL, createdRaw, updatedRaw, raw pgtype.Text
		var relUTC, created, updated, firstRec, fetched pgtype.Timestamptz
		var relLocal pgtype.Timestamp
		if err := rows.Scan(&row.Key.Source, &row.Key.Category, &row.Key.Market, &row.Key.SourceEventID,
			&title, &symbol, &row.EventDate, &relUTC, &relLocal, &tz, &hint, &row.Status, &sourceURL,
			&created, &createdRaw, &updated, &updatedRaw, &firstRec, &fetched, &raw); err != nil {
			return nil, fmt.Errorf("cryptonotices: market_events scan failed")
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
		byKey[row.Key] = len(out)
		out = append(out, row)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("cryptonotices: market_events read failed")
	}

	revRows, err := q.Query(ctx, `
SELECT r.source, r.category, r.market, r.source_event_id, r.revision_seq, r.content_hash,
       r.provider_created_at, r.provider_updated_at, r.observed_at, r.raw_payload_json::text
FROM public.market_event_revisions r
JOIN public.market_events e
  ON e.source = r.source AND e.category = r.category AND e.market = r.market
 AND e.source_event_id = r.source_event_id
WHERE e.source = ANY($1::text[]) AND e.category = $2 AND e.market = $3
  AND e.first_received_at >= $4::timestamptz AND e.first_received_at < $5::timestamptz
ORDER BY r.source, r.source_event_id, r.revision_seq`, sources, category, market, window.From.UTC(), window.To.UTC())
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
		if idx, ok := byKey[key]; ok {
			out[idx].Revisions = append(out[idx].Revisions, rev)
		}
	}
	if err := revRows.Err(); err != nil {
		return nil, fmt.Errorf("cryptonotices: market_event_revisions read failed")
	}
	return out, nil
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

func normalizeJSON(raw string) string {
	if strings.TrimSpace(raw) == "" {
		return ""
	}
	decoder := json.NewDecoder(strings.NewReader(raw))
	decoder.UseNumber()
	var value any
	if err := decoder.Decode(&value); err != nil {
		return raw
	}
	var extra any
	if decoder.Decode(&extra) == nil {
		return raw
	}
	encoded, err := canonicalJSON(value)
	if err != nil {
		return raw
	}
	return string(encoded)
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

func boolValue(v bool) bool { return v }

// rowFields maps the semantic fields (not wall-clock receipt timestamps) to
// comparable values.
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
		"first_received_at_set": boolValue(row.FirstReceivedAt != nil),
		"fetched_at_set":        boolValue(row.FetchedAt != nil),
		"raw_payload_json":      normalizeJSON(row.RawPayload),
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
		"observed_at_set":     boolValue(rev.ObservedAt != nil),
		"raw_payload_json":    normalizeJSON(rev.RawPayload),
	}
}

var comparedRevisionFields = []string{
	"content_hash", "provider_created_at", "provider_updated_at", "observed_at_set", "raw_payload_json",
}

func diffFor(key RowKey, field string, reference, candidate any) Diff {
	return Diff{
		Source: key.Source, Category: key.Category, Market: key.Market,
		SourceEventID: key.SourceEventID, Field: field, Reference: reference, Candidate: candidate,
	}
}

// Compare compares the reference (Python) rows against candidate (Go) rows.
func Compare(reference, candidate []Row) CompareReport {
	report := CompareReport{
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
	sort.Slice(keys, func(i, j int) bool {
		a, b := keys[i], keys[j]
		if a.Source != b.Source {
			return a.Source < b.Source
		}
		if a.Category != b.Category {
			return a.Category < b.Category
		}
		if a.Market != b.Market {
			return a.Market < b.Market
		}
		return a.SourceEventID < b.SourceEventID
	})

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
			if !reflect.DeepEqual(refFields[field], candFields[field]) {
				report.Differences = append(report.Differences,
					diffFor(key, field, refFields[field], candFields[field]))
			}
		}
		compareRevisions(key, refRow.Revisions, candRow.Revisions, &report)
	}
	report.Parity = len(report.PythonOnly) == 0 && len(report.GoOnly) == 0 && len(report.Differences) == 0
	return report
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
			if !reflect.DeepEqual(refFields[field], candFields[field]) {
				diff := diffFor(key, "revision."+field, refFields[field], candFields[field])
				diff.RevisionSeq = &seqCopy
				report.Differences = append(report.Differences, diff)
			}
		}
	}
}
