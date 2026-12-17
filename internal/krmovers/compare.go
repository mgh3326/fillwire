package krmovers

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
)

type rowKey struct {
	SnapshotAt time.Time
	Surface    string
	TradeType  string
	MarketType string
	OrderType  string
	Symbol     string
}

func keyOf(row Row) rowKey {
	return rowKey{SnapshotAt: row.SnapshotAt.UTC(), Surface: row.Surface, TradeType: row.TradeType, MarketType: row.MarketType, OrderType: row.OrderType, Symbol: row.Symbol}
}

type keyRef struct {
	SnapshotAt string `json:"snapshot_at"`
	Surface    string `json:"surface"`
	TradeType  string `json:"trade_type"`
	OrderType  string `json:"order_type"`
	Symbol     string `json:"symbol"`
}

func refOf(key rowKey) keyRef {
	return keyRef{SnapshotAt: key.SnapshotAt.Format("2006-01-02T15:04:05Z07:00"), Surface: key.Surface, TradeType: key.TradeType, OrderType: key.OrderType, Symbol: key.Symbol}
}

type mismatchExample struct {
	Key        keyRef   `json:"key"`
	Fields     []string `json:"fields"`
	Fillwire   string   `json:"fillwire"`
	AutoTrader string   `json:"auto_trader"`
}

// CompareReport is the closeout evidence for a shadow file against AT rows.
// Gaps are differences: the command compares the same snapshot times, so a row
// present on one side only is not a schedule artifact.
type CompareReport struct {
	ShadowFile      string            `json:"shadow_file,omitempty"`
	SnapshotTimes   int               `json:"snapshot_times"`
	FillwireRows    int               `json:"fillwire_rows"`
	AutoTraderRows  int               `json:"auto_trader_rows"`
	Matched         int               `json:"matched"`
	Equal           int               `json:"equal"`
	Mismatched      int               `json:"mismatched"`
	OnlyFillwire    int               `json:"only_fillwire"`
	OnlyAutoTrader  int               `json:"only_auto_trader"`
	MismatchSamples []mismatchExample `json:"mismatch_examples,omitempty"`
	FillwireOnly    []keyRef          `json:"only_fillwire_examples,omitempty"`
	AutoTraderOnly  []keyRef          `json:"only_auto_trader_examples,omitempty"`
	OK              bool              `json:"ok"`
}

func canonicalRows(rows []Row) map[rowKey]Row {
	out := make(map[rowKey]Row, len(rows))
	for _, row := range rows {
		key := keyOf(row)
		if _, exists := out[key]; !exists {
			out[key] = row
		}
	}
	return out
}

func orderedKeys(rows map[rowKey]Row) []rowKey {
	keys := make([]rowKey, 0, len(rows))
	for key := range rows {
		keys = append(keys, key)
	}
	sort.Slice(keys, func(i, j int) bool {
		a, b := keys[i], keys[j]
		if !a.SnapshotAt.Equal(b.SnapshotAt) {
			return a.SnapshotAt.Before(b.SnapshotAt)
		}
		if a.Surface != b.Surface {
			return a.Surface < b.Surface
		}
		if a.OrderType != b.OrderType {
			return a.OrderType < b.OrderType
		}
		return a.Symbol < b.Symbol
	})
	return keys
}

func nullString(value *string) string {
	if value == nil {
		return "NULL"
	}
	return *value
}

func decimalText(value *string) string {
	if value == nil {
		return "NULL"
	}
	return *value
}

func decimalSame(a, b *string) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	return decimalEqual(*a, *b)
}

func intSame(a, b *int64) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	return *a == *b
}

func stringPtrSame(a, b *string) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	return *a == *b
}

func canonicalJSON(value map[string]string) string {
	if len(value) == 0 {
		return "NULL"
	}
	keys := make([]string, 0, len(value))
	for key := range value {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	var parts []string
	for _, key := range keys {
		encodedKey, _ := json.Marshal(key)
		encodedValue, _ := json.Marshal(value[key])
		parts = append(parts, string(encodedKey)+":"+string(encodedValue))
	}
	return "{" + strings.Join(parts, ",") + "}"
}

func jsonMapSame(a, b map[string]string) bool {
	return canonicalJSON(a) == canonicalJSON(b)
}

// differingFields compares stored observation values. first_received_at is
// intentionally compared by presence, not instant: two independent collectors
// receive at their own times, while snapshot_at is the comparable observation time.
func differingFields(a, b Row) []string {
	var fields []string
	if !a.SnapshotAt.Equal(b.SnapshotAt) {
		fields = append(fields, "snapshot_at")
	}
	if a.TradingDate != b.TradingDate {
		fields = append(fields, "trading_date")
	}
	if a.Source != b.Source {
		fields = append(fields, "source")
	}
	if a.Surface != b.Surface {
		fields = append(fields, "surface")
	}
	if a.Market != b.Market {
		fields = append(fields, "market")
	}
	if a.TradeType != b.TradeType {
		fields = append(fields, "trade_type")
	}
	if a.MarketType != b.MarketType {
		fields = append(fields, "market_type")
	}
	if a.OrderType != b.OrderType {
		fields = append(fields, "order_type")
	}
	if a.Rank != b.Rank {
		fields = append(fields, "rank")
	}
	if a.Symbol != b.Symbol {
		fields = append(fields, "symbol")
	}
	if !stringPtrSame(a.Name, b.Name) {
		fields = append(fields, "name")
	}
	if !decimalSame(a.Price, b.Price) {
		fields = append(fields, "price")
	}
	if !decimalSame(a.ChangeAmount, b.ChangeAmount) {
		fields = append(fields, "change_amount")
	}
	if !decimalSame(a.ChangeRate, b.ChangeRate) {
		fields = append(fields, "change_rate")
	}
	if !intSame(a.Volume, b.Volume) {
		fields = append(fields, "volume")
	}
	if !decimalSame(a.TradeValue, b.TradeValue) {
		fields = append(fields, "trade_value")
	}
	if !decimalSame(a.MarketCap, b.MarketCap) {
		fields = append(fields, "market_cap")
	}
	if !stringPtrSame(a.AssetType, b.AssetType) {
		fields = append(fields, "asset_type")
	}
	if (a.FirstReceivedAt == nil) != (b.FirstReceivedAt == nil) {
		fields = append(fields, "first_received_at")
	}
	if !jsonMapSame(a.FieldReasons, b.FieldReasons) {
		fields = append(fields, "field_reasons")
	}
	if !jsonMapSame(a.RawPayload, b.RawPayload) {
		fields = append(fields, "raw_payload")
	}
	return fields
}

func sampleValue(fields []string, pick func(Row) string, a, b Row) string {
	if len(fields) == 0 {
		return ""
	}
	return pick(a) + " != " + pick(b)
}

func fieldValue(row Row, field string) string {
	switch field {
	case "snapshot_at":
		return row.SnapshotAt.UTC().Format("2006-01-02T15:04:05Z07:00")
	case "trading_date":
		return row.TradingDate
	case "source":
		return row.Source
	case "surface":
		return row.Surface
	case "market":
		return row.Market
	case "trade_type":
		return row.TradeType
	case "market_type":
		return row.MarketType
	case "order_type":
		return row.OrderType
	case "rank":
		return fmt.Sprint(row.Rank)
	case "symbol":
		return row.Symbol
	case "name":
		return nullString(row.Name)
	case "price":
		return decimalText(row.Price)
	case "change_amount":
		return decimalText(row.ChangeAmount)
	case "change_rate":
		return decimalText(row.ChangeRate)
	case "volume":
		if row.Volume == nil {
			return "NULL"
		}
		return fmt.Sprint(*row.Volume)
	case "trade_value":
		return decimalText(row.TradeValue)
	case "market_cap":
		return decimalText(row.MarketCap)
	case "asset_type":
		return nullString(row.AssetType)
	case "first_received_at":
		if row.FirstReceivedAt == nil {
			return "NULL"
		}
		return row.FirstReceivedAt.UTC().Format("2006-01-02T15:04:05Z07:00")
	case "field_reasons":
		return canonicalJSON(row.FieldReasons)
	case "raw_payload":
		return canonicalJSON(row.RawPayload)
	default:
		return ""
	}
}

// CompareRows is the pure comparison. Examples zero means 20.
func CompareRows(fillwire, autoTrader []Row, examples int) CompareReport {
	if examples <= 0 {
		examples = 20
	}
	ours := canonicalRows(fillwire)
	theirs := canonicalRows(autoTrader)
	report := CompareReport{FillwireRows: len(ours), AutoTraderRows: len(theirs)}
	snapshots := map[time.Time]bool{}
	for key := range ours {
		snapshots[key.SnapshotAt] = true
	}
	report.SnapshotTimes = len(snapshots)
	for _, key := range orderedKeys(ours) {
		mine := ours[key]
		other, exists := theirs[key]
		if !exists {
			report.OnlyFillwire++
			if len(report.FillwireOnly) < examples {
				report.FillwireOnly = append(report.FillwireOnly, refOf(key))
			}
			continue
		}
		report.Matched++
		fields := differingFields(mine, other)
		if len(fields) == 0 {
			report.Equal++
			continue
		}
		report.Mismatched++
		if len(report.MismatchSamples) < examples {
			field := fields[0]
			report.MismatchSamples = append(report.MismatchSamples, mismatchExample{
				Key: refOf(key), Fields: fields,
				Fillwire: fieldValue(mine, field), AutoTrader: fieldValue(other, field),
			})
		}
	}
	for _, key := range orderedKeys(theirs) {
		if _, exists := ours[key]; exists {
			continue
		}
		report.OnlyAutoTrader++
		if len(report.AutoTraderOnly) < examples {
			report.AutoTraderOnly = append(report.AutoTraderOnly, refOf(key))
		}
	}
	report.OK = report.Mismatched == 0 && report.OnlyFillwire == 0 && report.OnlyAutoTrader == 0 && report.Matched > 0
	return report
}

// CompareShadow compares the rows in shadow records against AT rows and counts
// every snapshot time the command requested, including all-empty surfaces.
func CompareShadow(records []ShadowRecord, autoTrader []Row, examples int) CompareReport {
	report := CompareRows(RowsFromShadow(records), autoTrader, examples)
	report.SnapshotTimes = len(SnapshotTimesFromShadow(records))
	return report
}

type querier interface {
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
}

const selectRowsColumnsSQL = `SELECT snapshot_at, trading_date::text, source, surface, market,
       trade_type, market_type, order_type, rank, symbol, name,
       price::text, change_amount::text, change_rate::text, volume,
       trade_value::text, market_cap::text, asset_type, first_received_at,
       field_reasons::text, raw_payload::text
FROM public.invest_momentum_event_snapshots
WHERE market = 'kr'`

// selectRowsSQL is the exact-time select (-pair-window 0).
const selectRowsSQL = selectRowsColumnsSQL + ` AND snapshot_at = ANY($1::timestamptz[])`

// selectRowsBetweenSQL is the windowed select: AT rows in an inclusive range.
const selectRowsBetweenSQL = selectRowsColumnsSQL + ` AND snapshot_at BETWEEN $1 AND $2`

func parseJSONMap(raw *string) (map[string]string, error) {
	if raw == nil || *raw == "" || *raw == "null" {
		return nil, nil
	}
	var out map[string]string
	if err := json.Unmarshal([]byte(*raw), &out); err != nil {
		return nil, err
	}
	return out, nil
}

// LoadAutoTraderRows reads AT snapshot rows without float conversion: NUMERIC
// values are selected as text and remain exact decimal strings.
func LoadAutoTraderRows(ctx context.Context, db querier, snapshots []time.Time) ([]Row, error) {
	if len(snapshots) == 0 {
		return nil, nil
	}
	return loadAutoTraderRows(ctx, db, selectRowsSQL, snapshots)
}

// LoadAutoTraderRowsBetween reads AT KR rows with snapshot_at in [from, to].
func LoadAutoTraderRowsBetween(ctx context.Context, db querier, from, to time.Time) ([]Row, error) {
	return loadAutoTraderRows(ctx, db, selectRowsBetweenSQL, from.UTC(), to.UTC())
}

func loadAutoTraderRows(ctx context.Context, db querier, sql string, args ...any) ([]Row, error) {
	rows, err := db.Query(ctx, sql, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Row
	for rows.Next() {
		var row Row
		var fieldReasonsText, rawPayloadText *string
		err := rows.Scan(&row.SnapshotAt, &row.TradingDate, &row.Source, &row.Surface, &row.Market,
			&row.TradeType, &row.MarketType, &row.OrderType, &row.Rank, &row.Symbol, &row.Name,
			&row.Price, &row.ChangeAmount, &row.ChangeRate, &row.Volume, &row.TradeValue, &row.MarketCap,
			&row.AssetType, &row.FirstReceivedAt, &fieldReasonsText, &rawPayloadText)
		if err != nil {
			return nil, err
		}
		row.SnapshotAt = row.SnapshotAt.UTC()
		row.FieldReasons, err = parseJSONMap(fieldReasonsText)
		if err != nil {
			return nil, err
		}
		row.RawPayload, err = parseJSONMap(rawPayloadText)
		if err != nil {
			return nil, err
		}
		out = append(out, row)
	}
	return out, rows.Err()
}

func SnapshotTimesFromShadow(records []ShadowRecord) []time.Time {
	set := map[time.Time]bool{}
	for _, record := range records {
		set[record.SnapshotAt.UTC()] = true
	}
	out := make([]time.Time, 0, len(set))
	for value := range set {
		out = append(out, value)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Before(out[j]) })
	return out
}

func RowsFromShadow(records []ShadowRecord) []Row {
	var rows []Row
	for _, record := range records {
		rows = append(rows, record.Rows...)
	}
	return rows
}
