package fnguide

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type CompareWindow struct {
	FromDate        string              `json:"from"`
	ToDate          string              `json:"to"`
	ExpectedSymbols map[string][]string `json:"-"`
}

type TableCompare struct {
	ReferenceRows  int      `json:"reference_rows"`
	CandidateRows  int      `json:"candidate_rows"`
	Missing        int      `json:"missing"`
	Unexpected     int      `json:"unexpected"`
	Changed        int      `json:"changed"`
	MissingKeys    []string `json:"missing_keys,omitempty"`
	UnexpectedKeys []string `json:"unexpected_keys,omitempty"`
	ChangedKeys    []string `json:"changed_keys,omitempty"`
}

type CompareReport struct {
	Window       CompareWindow           `json:"window"`
	Tables       map[string]TableCompare `json:"tables"`
	Coverage     string                  `json:"coverage"`
	Parity       bool                    `json:"parity"`
	Inconclusive bool                    `json:"inconclusive"`
}

type compareTableSpec struct {
	name           string
	query          string
	keyIndexes     []int
	numericIndexes []int
	windowed       bool
}

var compareTables = []compareTableSpec{
	{
		name: "collection_observations",
		query: `SELECT source,dataset,page,symbol,observed_date::text,status,reason,row_count,company_name,source_url,backfilled,source_snapshot_id,source_committed_at
FROM public.collection_observations
WHERE source='fnguide' AND observed_date >= $1::date AND observed_date < $2::date
ORDER BY source,dataset,page,symbol,observed_date`,
		keyIndexes: []int{0, 1, 2, 3, 4},
		windowed:   true,
	},
	{
		name: "financial_statement_values",
		query: `SELECT source,market,symbol,category,account_code,account_name,account_group,qualifier,period_end::text,period_scope,revision_seq,period_label,value::text,value_reason,unit,digit,line_level,parent_account_code,line_seq,observed_date::text,backfilled
FROM public.financial_statement_values
WHERE source='fnguide' AND observed_date >= $1::date AND observed_date < $2::date
ORDER BY source,symbol,category,account_code,account_name,account_group,qualifier,period_end,period_scope,revision_seq`,
		keyIndexes:     []int{0, 2, 3, 4, 5, 6, 7, 8, 9, 10},
		numericIndexes: []int{12},
		windowed:       true,
	},
	{
		name: "financial_statement_confirmations",
		query: `SELECT o.source,o.dataset,o.page,o.symbol,o.observed_date::text,v.source,v.symbol,v.category,v.account_code,v.account_name,v.account_group,v.qualifier,v.period_end::text,v.period_scope,v.revision_seq,c.legacy_cell_proven,v.period_label,v.value::text,v.value_reason,v.unit,v.digit,v.line_level,v.parent_account_code,v.line_seq,v.observed_date::text,v.backfilled,v.market
FROM public.financial_statement_confirmations c
JOIN public.collection_observations o ON o.id=c.observation_id
JOIN public.financial_statement_values v ON v.id=c.value_id
WHERE o.source='fnguide' AND o.observed_date >= $1::date AND o.observed_date < $2::date
ORDER BY o.source,o.dataset,o.page,o.symbol,o.observed_date,v.source,v.symbol,v.category,v.account_code,v.account_name,v.account_group,v.qualifier,v.period_end,v.period_scope,v.revision_seq`,
		keyIndexes:     []int{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14},
		numericIndexes: []int{17},
		windowed:       true,
	},
	{
		name: "consensus_estimates",
		query: `SELECT source,market,symbol,metric,lookback,revision_seq,observed_date::text,source_label,value::text,value_reason,unit,digit,backfilled
FROM public.consensus_estimates
WHERE source='fnguide' AND observed_date >= $1::date AND observed_date < $2::date
ORDER BY source,symbol,metric,lookback,observed_date,revision_seq`,
		keyIndexes:     []int{0, 2, 3, 4, 5, 6},
		numericIndexes: []int{8},
		windowed:       true,
	},
	{
		name: "analyst_reports",
		query: `SELECT source,symbol,report_hash,report_date::text,broker,analyst,title,source_report_id,backfilled
FROM public.analyst_reports
WHERE source='fnguide'
ORDER BY source,symbol,report_hash`,
		keyIndexes: []int{0, 1, 2},
		windowed:   false,
	},
}

var numericTextPattern = regexp.MustCompile(`^-?([0-9]+)(?:\.([0-9]+))?(?:[eE]([+-]?[0-9]+))?$`)

// canonicalNumericText removes insignificant numeric scale without rounding.
// PostgreSQL numeric::text preserves scale, while the writer's decimal equality
// intentionally ignores it. Invalid or unexpectedly exponent-shaped input is
// left unchanged rather than collapsed.
func canonicalNumericText(text string) string {
	match := numericTextPattern.FindStringSubmatch(text)
	if match == nil {
		return text
	}
	negative := strings.HasPrefix(text, "-")
	integerPart, fractionalPart, exponentPart := match[1], match[2], match[3]
	exponent := 0
	if exponentPart != "" {
		parsed, err := strconv.Atoi(exponentPart)
		if err != nil || parsed > 200000 || parsed < -200000 {
			return text
		}
		exponent = parsed
	}
	scale := len(fractionalPart) - exponent
	digits := strings.TrimLeft(integerPart+fractionalPart, "0")
	if digits == "" {
		return "0"
	}
	var integer, fraction string
	switch {
	case scale <= 0:
		integer = digits + strings.Repeat("0", -scale)
	case len(digits) > scale:
		integer = digits[:len(digits)-scale]
		fraction = digits[len(digits)-scale:]
	default:
		integer = "0"
		fraction = strings.Repeat("0", scale-len(digits)) + digits
	}
	integer = strings.TrimLeft(integer, "0")
	if integer == "" {
		integer = "0"
	}
	fraction = strings.TrimRight(fraction, "0")
	result := integer
	if fraction != "" {
		result += "." + fraction
	}
	if result == "0" {
		return result
	}
	if negative {
		return "-" + result
	}
	return result
}

func canonicalizeCompareRow(spec compareTableSpec, values []any) {
	for _, index := range spec.numericIndexes {
		if index < 0 || index >= len(values) {
			continue
		}
		switch typed := values[index].(type) {
		case string:
			values[index] = canonicalNumericText(typed)
		case []byte:
			values[index] = canonicalNumericText(string(typed))
		}
	}
}

func canonicalScalar(value any) any {
	if value == nil {
		return nil
	}
	switch typed := value.(type) {
	case bool:
		return typed
	case string:
		return typed
	case []byte:
		return string(typed)
	case int:
		return int64(typed)
	case int8:
		return int64(typed)
	case int16:
		return int64(typed)
	case int32:
		return int64(typed)
	case int64:
		return typed
	case uint:
		return uint64(typed)
	case uint32:
		return uint64(typed)
	case uint64:
		return typed
	case float32:
		return float64(typed)
	case float64:
		return typed
	case time.Time:
		return typed.UTC().Format(time.RFC3339Nano)
	default:
		return fmt.Sprintf("%v", typed)
	}
}

func rowKey(values []any, indexes []int) string {
	parts := make([]any, 0, len(indexes))
	for _, index := range indexes {
		parts = append(parts, canonicalScalar(values[index]))
	}
	encoded, _ := json.Marshal(parts)
	return string(encoded)
}

func rowPayload(values []any) string {
	parts := make([]any, 0, len(values))
	for _, value := range values {
		parts = append(parts, canonicalScalar(value))
	}
	encoded, _ := json.Marshal(parts)
	return string(encoded)
}

func loadCompareRows(ctx context.Context, tx pgx.Tx, spec compareTableSpec, window CompareWindow) (map[string]string, error) {
	var rows pgx.Rows
	var err error
	if spec.windowed {
		rows, err = tx.Query(ctx, spec.query, window.FromDate, window.ToDate)
	} else {
		rows, err = tx.Query(ctx, spec.query)
	}
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[string]string{}
	for rows.Next() {
		values, err := rows.Values()
		if err != nil {
			return nil, err
		}
		canonicalizeCompareRow(spec, values)
		key := rowKey(values, spec.keyIndexes)
		if _, exists := out[key]; exists {
			return nil, fmt.Errorf("duplicate canonical %s row", spec.name)
		}
		out[key] = rowPayload(values)
	}
	return out, rows.Err()
}

func compareRowMaps(reference, candidate map[string]string, sampleLimit int) TableCompare {
	result := TableCompare{ReferenceRows: len(reference), CandidateRows: len(candidate)}
	keys := map[string]bool{}
	for key := range reference {
		keys[key] = true
	}
	for key := range candidate {
		keys[key] = true
	}
	ordered := make([]string, 0, len(keys))
	for key := range keys {
		ordered = append(ordered, key)
	}
	sort.Strings(ordered)
	for _, key := range ordered {
		referenceValue, inReference := reference[key]
		candidateValue, inCandidate := candidate[key]
		switch {
		case !inCandidate:
			result.Missing++
			if len(result.MissingKeys) < sampleLimit {
				result.MissingKeys = append(result.MissingKeys, key)
			}
		case !inReference:
			result.Unexpected++
			if len(result.UnexpectedKeys) < sampleLimit {
				result.UnexpectedKeys = append(result.UnexpectedKeys, key)
			}
		case referenceValue != candidateValue:
			result.Changed++
			if len(result.ChangedKeys) < sampleLimit {
				result.ChangedKeys = append(result.ChangedKeys, key)
			}
		}
	}
	return result
}

// completeObservationCoverage requires a date-specific universe independent of
// either database's observed rows. Matching rows alone only establish agreement.
func completeObservationCoverage(window CompareWindow, reference, candidate map[string]string) bool {
	from, fromErr := time.Parse(time.DateOnly, window.FromDate)
	to, toErr := time.Parse(time.DateOnly, window.ToDate)
	if fromErr != nil || toErr != nil {
		return false
	}
	hasExpected := false
	for day := from; day.Before(to); day = day.AddDate(0, 0, 1) {
		if day.Weekday() == time.Saturday || day.Weekday() == time.Sunday {
			continue
		}
		date := day.Format(time.DateOnly)
		symbols := window.ExpectedSymbols[date]
		if len(symbols) == 0 {
			return false
		}
		for _, symbol := range symbols {
			for _, page := range Pages {
				values := []any{StorageSource, DatasetOf(page), page, symbol, date}
				key := rowPayload(values)
				_, inReference := reference[key]
				_, inCandidate := candidate[key]
				if !inReference || !inCandidate {
					return false
				}
				hasExpected = true
			}
		}
	}
	return hasExpected
}

// setCompareDateStyle pins the transaction's DateStyle so every ::text date
// projection is YYYY-MM-DD. Row keys and the expected-universe lookup are built
// from ISO dates; a session configured with SQL, DMY would otherwise render
// 21/12/2026 and make complete captures look inconclusive.
func setCompareDateStyle(ctx context.Context, tx pgx.Tx) error {
	_, err := tx.Exec(ctx, "SET LOCAL DateStyle = 'ISO, YMD'")
	return err
}

// CompareDBs compares only rows attributable to this collector. Statement,
// estimate, confirmation and observation rows are selected by their KST
// observed_date window; analyst_reports has no observation link or observation
// date, so its complete fnguide natural-key set is compared. Run timestamps and
// surrogate ids are deliberately outside the canonical payloads.
func CompareDBs(ctx context.Context, reference, candidate *pgxpool.Pool, window CompareWindow) (CompareReport, error) {
	if window.FromDate == "" || window.ToDate == "" || window.FromDate >= window.ToDate {
		return CompareReport{}, errors.New("fnguide: invalid compare window")
	}
	referenceTx, err := reference.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		return CompareReport{}, errors.New("fnguide: reference snapshot failed")
	}
	defer referenceTx.Rollback(ctx)
	if err := setCompareDateStyle(ctx, referenceTx); err != nil {
		return CompareReport{}, errors.New("fnguide: reference snapshot failed")
	}
	candidateTx, err := candidate.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		return CompareReport{}, errors.New("fnguide: candidate snapshot failed")
	}
	defer candidateTx.Rollback(ctx)
	if err := setCompareDateStyle(ctx, candidateTx); err != nil {
		return CompareReport{}, errors.New("fnguide: candidate snapshot failed")
	}

	reportWindow := CompareWindow{FromDate: window.FromDate, ToDate: window.ToDate}
	report := CompareReport{Window: reportWindow, Tables: map[string]TableCompare{}, Coverage: "complete"}
	for _, spec := range compareTables {
		referenceRows, err := loadCompareRows(ctx, referenceTx, spec, window)
		if err != nil {
			return report, fmt.Errorf("fnguide: reference %s read failed", spec.name)
		}
		candidateRows, err := loadCompareRows(ctx, candidateTx, spec, window)
		if err != nil {
			return report, fmt.Errorf("fnguide: candidate %s read failed", spec.name)
		}
		report.Tables[spec.name] = compareRowMaps(referenceRows, candidateRows, 5)
		if spec.name == "collection_observations" && !completeObservationCoverage(window, referenceRows, candidateRows) {
			report.Coverage = "inconclusive"
			report.Inconclusive = true
		}
	}
	for _, table := range report.Tables {
		if table.Missing+table.Unexpected+table.Changed != 0 {
			report.Parity = false
			return report, nil
		}
	}
	report.Parity = !report.Inconclusive
	return report, nil
}
