package marketevents

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"math/big"
	"slices"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/mgh3326/fillwire/internal/kst"
)

type Difference struct {
	Table  string   `json:"table"`
	Key    string   `json:"key"`
	Fields []string `json:"fields"`
}

type CompareReport struct {
	Source      string         `json:"source"`
	From        string         `json:"from"`
	To          string         `json:"to"`
	Reference   map[string]int `json:"reference_counts"`
	Candidate   map[string]int `json:"candidate_counts"`
	Differences []Difference   `json:"differences"`
	Parity      bool           `json:"parity"`
}

type snapshot map[string]map[string]map[string]any

const eventsTable = "market_events"
const valuesTable = "market_event_values"
const partitionsTable = "market_event_ingestion_partitions"

func newSnapshot() snapshot {
	return snapshot{eventsTable: {}, valuesTable: {}, partitionsTable: {}}
}

func (s PGStore) Compare(ctx context.Context, c Capture) (CompareReport, error) {
	candidate, err := candidateSnapshot(c)
	if err != nil {
		return CompareReport{}, err
	}
	tx, err := s.Pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		return CompareReport{}, errors.New("market event reference snapshot unavailable")
	}
	defer tx.Rollback(context.WithoutCancel(ctx))
	reference, err := referenceSnapshot(ctx, tx, c)
	if err != nil {
		return CompareReport{}, errors.New("market event reference read failed")
	}
	return compareSnapshots(c, reference, candidate), nil
}

func candidateSnapshot(c Capture) (snapshot, error) {
	if c.Source == KISKSD {
		return ksdSnapshot(c)
	}
	source := Source{Name: c.Source}
	if (c.Source != DART && c.Source != FinnhubEarnings) || !source.NextPoll(c.Slot.Add(-time.Nanosecond)).Equal(c.Slot) {
		return nil, errors.New("invalid capture source or slot")
	}
	day := slotOn(c.Slot, 0, 0)
	from, to := day, day
	if c.Source == DART && c.Slot.In(kst.Zone).Hour() == 7 {
		from = day.AddDate(0, 0, -1)
	}
	if c.Source == FinnhubEarnings {
		from, to = day.AddDate(0, 0, -7), day.AddDate(0, 0, 60)
	}
	if c.From != from.Format(dateLayout) || c.To != to.Format(dateLayout) || len(c.Partitions) != int(to.Sub(from)/(24*time.Hour))+1 {
		return nil, errors.New("capture must include the entire scheduled window; use -force for Finnhub")
	}
	result := newSnapshot()
	for _, p := range c.Partitions {
		if _, err := time.Parse(dateLayout, p.Date); err != nil || p.Date < c.From || p.Date > c.To || result[partitionsTable][p.Date] != nil {
			return nil, errors.New("invalid capture partition")
		}
		if len(p.KSDEvents) > 0 || p.Status == "failed" || (c.Source == DART && len(p.Earnings) > 0) || (c.Source == FinnhubEarnings && (len(p.Filings) > 0 || p.Status != "succeeded")) {
			return nil, errors.New("capture contains failed or mismatched partition")
		}
		count := p.EventCount()
		if p.Status == "pending" {
			count = 0
		} else if p.Status != "succeeded" {
			return nil, errors.New("invalid capture partition status")
		}
		result[partitionsTable][p.Date] = map[string]any{"status": p.Status, "event_count": count, "last_error": nil}
		for _, e := range p.Earnings {
			if e.Date != p.Date {
				return nil, errors.New("Finnhub event outside capture partition")
			}
			key := earningsKey(e.Symbol, e.Date, e.Year, e.Quarter)
			result[eventsTable][key] = map[string]any{
				"category": "earnings", "market": "us", "country": "US", "symbol": e.Symbol,
				"company_name": nil, "title": e.Title, "event_date": e.Date, "source_timezone": "America/New_York",
				"time_hint": e.TimeHint, "status": e.Status, "source_url": nil, "fiscal_year": e.Year, "fiscal_quarter": e.Quarter,
				"raw_payload_json": e.Payload, "published_date": nil, "published_precision": nil, "group_key": nil,
				"first_received": false,
			}
			addCompareValues(result, key, e.Values)
		}
		for _, f := range p.Filings {
			e := f.Event
			if e.SourceEventID == "" || result[eventsTable][e.SourceEventID] != nil {
				return nil, errors.New("missing or duplicate DART receipt")
			}
			result[eventsTable][e.SourceEventID] = map[string]any{
				"category": e.Category, "market": e.Market, "country": e.Country, "symbol": e.Symbol,
				"company_name": e.CompanyName, "title": e.Title, "event_date": e.EventDate, "source_timezone": e.SourceTimezone,
				"time_hint": e.TimeHint, "status": e.Status, "source_url": e.SourceURL, "fiscal_year": nil, "fiscal_quarter": nil,
				"raw_payload_json": e.RawPayload, "published_date": e.PublishedDate, "published_precision": e.PublishedPrecision,
				"group_key": e.GroupKey, "first_received": !e.FirstReceivedAt.IsZero(),
			}
			addCompareValues(result, e.SourceEventID, f.Values)
		}
	}
	return result, nil
}

func earningsKey(symbol, date string, year, quarter *int) string {
	return compoundKey(symbol, date, year, quarter)
}

func compoundKey(fields ...any) string {
	raw, _ := json.Marshal(fields)
	return string(raw)
}

func addCompareValues(result snapshot, eventKey string, values []Value) {
	for _, v := range values {
		result[valuesTable][compoundKey(eventKey, v.Metric, v.Period)] = map[string]any{
			"actual": numericValue(v.Actual), "forecast": numericValue(v.Forecast), "unit": v.Unit, "value_details": v.Details,
		}
	}
}

func numericValue(raw *string) *string {
	if raw == nil {
		return nil
	}
	r, ok := decimalRat(*raw)
	if !ok {
		return nil
	}
	text := r.FloatString(8)
	if text == "-0.00000000" {
		text = "0.00000000"
	}
	return &text
}

func decimalRat(raw string) (*big.Rat, bool) {
	if len(raw) > 1024 {
		return nil, false
	}
	if _, exp, ok := strings.Cut(strings.ToLower(raw), "e"); ok && len(strings.TrimLeft(exp, "+-0")) > 3 {
		return nil, false
	}
	return new(big.Rat).SetString(raw)
}

func referenceSnapshot(ctx context.Context, tx pgx.Tx, c Capture) (snapshot, error) {
	result := newSnapshot()
	if c.Source == KISKSD {
		return referenceEvents(ctx, tx, c, result, KISKSD)
	}
	provider, category, market := sourceKey(c.Source)
	rows, err := tx.Query(ctx, `SELECT partition_date::text,status,event_count,last_error
FROM public.market_event_ingestion_partitions WHERE source=$1 AND category=$2 AND market=$3
AND partition_date BETWEEN $4::text::date AND $5::text::date`, provider, category, market, c.From, c.To)
	if err != nil {
		return nil, err
	}
	for rows.Next() {
		var date, status string
		var count int
		var lastError *string
		if err := rows.Scan(&date, &status, &count, &lastError); err != nil {
			rows.Close()
			return nil, err
		}
		result[partitionsTable][date] = map[string]any{"status": status, "event_count": count, "last_error": lastError}
	}
	rows.Close()
	if rows.Err() != nil {
		return nil, rows.Err()
	}
	return referenceEvents(ctx, tx, c, result, provider)
}

func referenceEvents(ctx context.Context, tx pgx.Tx, c Capture, result snapshot, provider string) (snapshot, error) {
	var ksdIDs []string
	if c.Source == KISKSD {
		for _, event := range c.Partitions[0].KSDEvents {
			ksdIDs = append(ksdIDs, event.SourceEventID)
		}
	}
	rows, err := tx.Query(ctx, `SELECT e.id,e.source_event_id,e.symbol,e.event_date::text,e.fiscal_year,e.fiscal_quarter,
jsonb_build_object('category',e.category,'market',e.market,'country',e.country,'symbol',e.symbol,
'company_name',e.company_name,'title',e.title,'event_date',e.event_date,'source_timezone',e.source_timezone,
'time_hint',e.time_hint,'status',e.status,'source_url',e.source_url,'fiscal_year',e.fiscal_year,'fiscal_quarter',e.fiscal_quarter,
'raw_payload_json',e.raw_payload_json,'published_date',e.published_date,'published_precision',e.published_precision,
'group_key',e.group_key,'first_received',e.first_received_at IS NOT NULL)
|| CASE WHEN e.source='kis_ksd' THEN jsonb_build_object('currency',e.currency) ELSE '{}'::jsonb END
FROM public.market_events e WHERE e.source=$1 AND
(($1='finnhub' AND e.category='earnings' AND e.market='us' AND e.source_event_id IS NULL
  AND e.event_date BETWEEN $2::text::date AND $3::text::date) OR
 ($1='dart' AND e.market='kr' AND left(e.source_event_id,8) BETWEEN replace($2,'-','') AND replace($3,'-','')) OR
 ($1='kis_ksd' AND e.market='kr' AND e.category IN ('dividend','corporate_event')
  AND (e.source_event_id=ANY($4::text[]) OR e.event_date BETWEEN $2::text::date AND $3::text::date)))`,
		provider, c.From, c.To, ksdIDs)
	if err != nil {
		return nil, err
	}
	keys := map[int64]string{}
	var ids []int64
	for rows.Next() {
		var id int64
		var receipt, symbol *string
		var day string
		var year, quarter *int
		var raw []byte
		err := rows.Scan(&id, &receipt, &symbol, &day, &year, &quarter, &raw)
		if err != nil {
			rows.Close()
			return nil, err
		}
		var key string
		switch {
		case receipt != nil:
			key = *receipt
		case symbol != nil:
			key = earningsKey(*symbol, day, year, quarter)
		default:
			key = compoundKey(nil, day, year, quarter)
		}
		if result[eventsTable][key] != nil {
			key = compoundKey(key, id)
		}
		fields := map[string]any{}
		decoder := json.NewDecoder(bytes.NewReader(raw))
		decoder.UseNumber()
		if err := decoder.Decode(&fields); err != nil {
			rows.Close()
			return nil, err
		}
		result[eventsTable][key] = fields
		keys[id] = key
		ids = append(ids, id)
	}
	rows.Close()
	if rows.Err() != nil {
		return nil, rows.Err()
	}
	if len(ids) == 0 {
		return result, nil
	}
	rows, err = tx.Query(ctx, `SELECT event_id,metric_name,period,actual::text,forecast::text,unit,value_details
FROM public.market_event_values WHERE event_id=ANY($1)`, ids)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var id int64
		var v Value
		var unit *string
		if err := rows.Scan(&id, &v.Metric, &v.Period, &v.Actual, &v.Forecast, &unit, &v.Details); err != nil {
			return nil, err
		}
		result[valuesTable][compoundKey(keys[id], v.Metric, v.Period)] = map[string]any{
			"actual": numericValue(v.Actual), "forecast": numericValue(v.Forecast), "unit": unit, "value_details": v.Details,
		}
	}
	return result, rows.Err()
}

func compareSnapshots(c Capture, reference, candidate snapshot) CompareReport {
	report := CompareReport{Source: c.Source, From: c.From, To: c.To, Candidate: map[string]int{}, Reference: map[string]int{}, Differences: []Difference{}}
	for _, table := range []string{eventsTable, valuesTable, partitionsTable} {
		a, b := reference[table], candidate[table]
		report.Reference[table], report.Candidate[table] = len(a), len(b)
		for key, left := range a {
			right, ok := b[key]
			if !ok {
				report.Differences = append(report.Differences, Difference{table, key, []string{"missing_candidate"}})
				continue
			}
			var fields []string
			for name, value := range left {
				if !equalField(value, right[name]) {
					fields = append(fields, name)
				}
			}
			if len(fields) > 0 {
				slices.Sort(fields)
				report.Differences = append(report.Differences, Difference{table, key, fields})
			}
		}
		for key := range b {
			if _, ok := a[key]; !ok {
				report.Differences = append(report.Differences, Difference{table, key, []string{"missing_reference"}})
			}
		}
	}
	slices.SortFunc(report.Differences, func(a, b Difference) int {
		if a.Table != b.Table {
			return strings.Compare(a.Table, b.Table)
		}
		return strings.Compare(a.Key, b.Key)
	})
	report.Parity = len(report.Differences) == 0
	return report
}

func equalField(a, b any) bool {
	switch left := a.(type) {
	case map[string]any:
		right, ok := b.(map[string]any)
		if !ok || len(left) != len(right) {
			return false
		}
		for key, value := range left {
			other, ok := right[key]
			if !ok || !equalField(value, other) {
				return false
			}
		}
		return true
	case []any:
		right, ok := b.([]any)
		return ok && slices.EqualFunc(left, right, equalField)
	case json.Number:
		if right, ok := b.(json.Number); ok {
			x, xOK := decimalRat(left.String())
			y, yOK := decimalRat(right.String())
			if xOK && yOK {
				return x.Cmp(y) == 0
			}
		}
	}
	left, _ := json.Marshal(a)
	right, _ := json.Marshal(b)
	return bytes.Equal(left, right)
}
