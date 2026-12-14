package chartstore

// The US equity tables (hk 8841). Rules come from auto_trader's writer
// contract (docs/contracts/market-data-writer.md, hk 8715) and its Python cache
// fill (app/services/minute_candles/equity_cache.py):
//
//   - public.us_candles_1m, key (time, symbol, exchange): the series venue
//     NASD, NYSE or AMEX is the exchange; the KIS day-market codes BAQ, BAY and
//     BAA are all stored as KIS_DAY. Chart cache fills INSERT ... ON CONFLICT
//     DO NOTHING (the writer role holds no UPDATE on these columns' values),
//     final bars only: a closed minute is start + 70 s at or before its receipt.
//   - first receipt. A bar the source pool stamped with the response page's
//     receipt time is written as a first receipt: retrieved_at is that time and
//     the batch id is "fillwire-chart-minutes-us-..." (it must not look like a
//     backfill or promotion batch: receipt-aware readers withhold first-receipt
//     claims for those). A bar without page evidence is a cache fill like the
//     Python one: retrieved_at NULL and a "backfill-legacy-minute-" batch, and a
//     TOSS bar's segment is UNKNOWN.
//   - reads serve the base columns. A stored row's first receipt is reported
//     only when its batch is genuine (not NULL, backfill or promotion), as the
//     contract says receipt-aware readers must.
//   - public.us_candles_1d, key (time, symbol, exchange): one bar per trading
//     date at 00:00 UTC, value NOT NULL, ingested_at and first_received_at the
//     statement time, ON CONFLICT DO NOTHING (a changed stored bar needs the
//     revision UPDATE the role does not hold, so it is left alone).

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/mgh3326/fillwire/internal/chartapi"
	"github.com/mgh3326/fillwire/internal/marketminute"
	"github.com/mgh3326/fillwire/internal/usminute"
)

const (
	usMinuteTable = "public.us_candles_1m"
	usDayTable    = "public.us_candles_1d"

	// ChartBatchPrefix starts the batch id of a chart fill that has a page
	// receipt. It carries neither "backfill" nor the "promote-" prefix.
	ChartBatchPrefix = "fillwire-chart-minutes-us"
	// LegacyBatchPrefix is equity_cache.legacy_batch's prefix for a fill
	// without response-page evidence.
	LegacyBatchPrefix = "backfill-legacy-minute-"

	usCloseMargin = 70 * time.Second
)

var usMinBarStart = time.Date(2000, 1, 1, 0, 0, 0, 0, time.UTC)

// usRoute is the table and stored venue of a US series. segment is the
// session_segment an extended-hours series (session pre or post) holds and
// reads; it is empty for the regular and day-market series, whose reads and
// rows are unchanged.
type usRoute struct {
	table    string
	exchange string
	daily    bool
	segment  string
}

func usRouteOf(s chartapi.Series) (usRoute, error) {
	switch s.Interval {
	case chartapi.Interval1m:
		exchange, ok := usminute.TableVenue(s.Venue)
		if !ok {
			return usRoute{}, fmt.Errorf("chartstore: no table for %s", s.Key())
		}
		route := usRoute{table: usMinuteTable, exchange: exchange}
		switch s.Session {
		case "":
		case chartapi.SessionPre, chartapi.SessionPost:
			if exchange != s.Venue {
				return usRoute{}, fmt.Errorf("chartstore: no table for %s", s.Key())
			}
			route.segment = usminute.SegmentPre
			if s.Session == chartapi.SessionPost {
				route.segment = usminute.SegmentPost
			}
		default:
			return usRoute{}, fmt.Errorf("chartstore: no table for %s", s.Key())
		}
		return route, nil
	case chartapi.Interval1d:
		if s.Venue == "NASD" || s.Venue == "NYSE" || s.Venue == "AMEX" {
			return usRoute{table: usDayTable, exchange: s.Venue, daily: true}, nil
		}
	}
	return usRoute{}, fmt.Errorf("chartstore: no table for %s", s.Key())
}

const readUSMinuteSQL = `SELECT time, open::text, high::text, low::text, close::text, volume::text, value::text,
       COALESCE(source, 'UNKNOWN'),
       CASE WHEN batch_id IS NOT NULL AND batch_id NOT ILIKE '%backfill%' AND batch_id NOT ILIKE 'promote-%'
            THEN retrieved_at END
FROM ` + usMinuteTable + `
WHERE symbol = $1 AND exchange = $2 AND time >= $3 AND time < $4
ORDER BY time`

// readUSExtendedSQL is the minute read of a premarket or aftermarket series:
// the same columns, restricted to the series' session_segment so a regular or
// unlabelled row at the same venue never answers it.
const readUSExtendedSQL = `SELECT time, open::text, high::text, low::text, close::text, volume::text, value::text,
       COALESCE(source, 'UNKNOWN'),
       CASE WHEN batch_id IS NOT NULL AND batch_id NOT ILIKE '%backfill%' AND batch_id NOT ILIKE 'promote-%'
            THEN retrieved_at END
FROM ` + usMinuteTable + `
WHERE symbol = $1 AND exchange = $2 AND time >= $3 AND time < $4 AND session_segment = $5
ORDER BY time`

const readUSDaySQL = `SELECT time, open::text, high::text, low::text, close::text, volume::text, value::text,
       source, first_received_at
FROM ` + usDayTable + `
WHERE symbol = $1 AND exchange = $2 AND time >= $3 AND time < $4
ORDER BY time`

// readUS reads the stored US bars of one series. A regular or day-market read
// does not filter by session: the schedule expects only in-session slots, so a
// premarket row at a regular series' venue is never one of its slots. A
// premarket or aftermarket read filters by session_segment (US_PRE, US_POST).
func (p *PG) readUS(ctx context.Context, s chartapi.Series, r chartapi.Range) (chartapi.StoredRead, error) {
	route, err := usRouteOf(s)
	if err != nil {
		return chartapi.StoredRead{}, err
	}
	query := readUSMinuteSQL
	if route.daily {
		query = readUSDaySQL
	}
	args := []any{s.Symbol, route.exchange, r.From, r.Until}
	if route.segment != "" {
		query = readUSExtendedSQL
		args = append(args, route.segment)
	}
	rows, err := p.db.Query(ctx, query, args...)
	if err != nil {
		return chartapi.StoredRead{}, fmt.Errorf("chartstore: read %s: %w", route.table, err)
	}
	defer rows.Close()
	var out []chartapi.Bar
	for rows.Next() {
		var (
			bar      chartapi.Bar
			value    *string
			received *time.Time
		)
		if err := rows.Scan(&bar.Time, &bar.Open, &bar.High, &bar.Low, &bar.Close, &bar.Volume, &value, &bar.Source, &received); err != nil {
			return chartapi.StoredRead{}, fmt.Errorf("chartstore: scan %s: %w", route.table, err)
		}
		bar.Time = bar.Time.UTC()
		bar.Closed = true
		if value != nil {
			bar.Value = *value
		}
		if received != nil {
			bar.FirstReceivedAt = received.UTC()
		}
		out = append(out, bar)
	}
	if err := rows.Err(); err != nil {
		return chartapi.StoredRead{}, fmt.Errorf("chartstore: read %s: %w", route.table, err)
	}
	return chartapi.StoredRead{Bars: out}, nil
}

// usMinuteRow is one us_candles_1m row about to be inserted.
type usMinuteRow struct {
	time        time.Time
	sessionDate string
	symbol      string
	exchange    string
	segment     string
	source      string
	open        string
	high        string
	low         string
	close       string
	volume      string
	value       *string
	retrievedAt *time.Time
	batchID     string
}

// ErrUSBar marks a bar the US writer refuses; nothing of the group is written.
var ErrUSBar = errors.New("chartstore: US bar refused")

func refuseUS(s chartapi.Series, b chartapi.Bar, format string, args ...any) error {
	return fmt.Errorf("%w: %s %s: %s", ErrUSBar, s.Key(), b.Time.UTC().Format(time.RFC3339), fmt.Sprintf(format, args...))
}

// checkUSDecimals refuses a price or volume that is not decimal text.
func checkUSDecimals(s chartapi.Series, b chartapi.Bar, withValue bool) error {
	for _, v := range []string{b.Open, b.High, b.Low, b.Close, b.Volume} {
		if !chartapi.ValidDecimal(v) {
			return refuseUS(s, b, "non-decimal price or volume")
		}
	}
	if b.Value != "" && !chartapi.ValidDecimal(b.Value) {
		return refuseUS(s, b, "non-decimal value")
	}
	if withValue && b.Value == "" {
		return refuseUS(s, b, "no value")
	}
	return nil
}

// buildUSMinuteRow applies the minute rules to one bar. batches holds the two
// batch ids of this write: the first-receipt batch and the cache-fill batch.
func buildUSMinuteRow(s chartapi.Series, b chartapi.Bar, cal *marketminute.Calendar, now time.Time, receiptBatch, legacyBatch string) (usMinuteRow, error) {
	exchange, ok := usminute.TableVenue(s.Venue)
	if !ok {
		return usMinuteRow{}, refuseUS(s, b, "venue is not a US minute venue")
	}
	start := b.Time.UTC()
	if s.Session != "" && b.Source != usminute.SourceKIS {
		return usMinuteRow{}, refuseUS(s, b, "%s series takes KIS bars only, not source %q", s.Session, b.Source)
	}
	switch {
	case !b.Closed || b.Source == "":
		return usMinuteRow{}, refuseUS(s, b, "not a closed, sourced bar")
	case !start.Equal(start.Truncate(time.Minute)) || start.Before(usMinBarStart):
		return usMinuteRow{}, refuseUS(s, b, "start is not a whole minute after 2000-01-01")
	case b.Source != usminute.SourceKIS && b.Source != usminute.SourceToss:
		return usMinuteRow{}, refuseUS(s, b, "source %q is not KIS or TOSS", b.Source)
	}
	if err := checkUSDecimals(s, b, b.Source == usminute.SourceKIS); err != nil {
		return usMinuteRow{}, err
	}
	row := usMinuteRow{
		time: start, sessionDate: usminute.SessionDate(start), symbol: s.Symbol, exchange: exchange,
		source: b.Source, open: b.Open, high: b.High, low: b.Low, close: b.Close, volume: b.Volume,
		segment: cal.Segment("us", s.Venue, start),
	}
	if b.Value != "" {
		value := b.Value
		row.value = &value
	}
	evidenced := !b.FirstReceivedAt.IsZero()
	receipt := now
	if evidenced {
		receipt = b.FirstReceivedAt.UTC()
		if receipt.After(now.Add(receiptSkew)) {
			return usMinuteRow{}, refuseUS(s, b, "receipt is ahead of the writer clock")
		}
		row.retrievedAt = &receipt
		row.batchID = receiptBatch
	} else {
		row.batchID = legacyBatch
		if b.Source == usminute.SourceToss {
			row.segment = usminute.SegmentUnknown
		}
	}
	if start.Add(usCloseMargin).After(receipt) {
		return usMinuteRow{}, refuseUS(s, b, "minute is not closed at its receipt")
	}
	if route, err := usRouteOf(s); err != nil {
		return usMinuteRow{}, refuseUS(s, b, "%v", err)
	} else if route.segment != "" && row.segment != route.segment {
		return usMinuteRow{}, refuseUS(s, b, "%s series bar labelled %q, not %q", s.Session, row.segment, route.segment)
	}
	if exchange == usminute.VenueKISDay {
		if row.segment != usminute.SegmentDay && row.segment != usminute.SegmentUnknown {
			return usMinuteRow{}, refuseUS(s, b, "day-market segment %q", row.segment)
		}
		value := b.Value
		if reason := usminute.DayMarketRefusal(marketminute.Bar{Open: b.Open, High: b.High, Low: b.Low, Close: b.Close, Volume: b.Volume, Value: &value}); reason != "" {
			return usMinuteRow{}, refuseUS(s, b, "%s", reason)
		}
	} else if row.segment == usminute.SegmentDay {
		return usMinuteRow{}, refuseUS(s, b, "regular venue with a day-market segment")
	}
	return row, nil
}

const insertUSMinuteSQL = `INSERT INTO ` + usMinuteTable + ` (time, session_date, symbol, exchange, session_segment, source,
    open, high, low, close, volume, value, retrieved_at, batch_id)
SELECT u.time, u.session_date::date, u.symbol, u.exchange, u.session_segment, u.source,
       u.open::numeric, u.high::numeric, u.low::numeric, u.close::numeric,
       u.volume::numeric, u.value::numeric, u.retrieved_at, u.batch_id
FROM unnest($1::timestamptz[], $2::text[], $3::text[], $4::text[], $5::text[], $6::text[],
            $7::text[], $8::text[], $9::text[], $10::text[], $11::text[], $12::text[],
            $13::timestamptz[], $14::text[])
     AS u(time, session_date, symbol, exchange, session_segment, source,
          open, high, low, close, volume, value, retrieved_at, batch_id)
ON CONFLICT (time, symbol, exchange) DO NOTHING
RETURNING time`

func insertUSMinuteArgs(rows []usMinuteRow) []any {
	times := make([]time.Time, len(rows))
	retrieved := make([]*time.Time, len(rows))
	text := make([][]string, 11)
	for column := range text {
		text[column] = make([]string, len(rows))
	}
	values := make([]*string, len(rows))
	for index, row := range rows {
		times[index] = row.time
		retrieved[index] = row.retrievedAt
		for column, field := range []string{row.sessionDate, row.symbol, row.exchange, row.segment, row.source,
			row.open, row.high, row.low, row.close, row.volume, row.batchID} {
			text[column][index] = field
		}
		values[index] = row.value
	}
	return []any{times, text[0], text[1], text[2], text[3], text[4],
		text[5], text[6], text[7], text[8], text[9], values, retrieved, text[10]}
}

func randomHex(n int) string {
	buf := make([]byte, n)
	_, _ = rand.Read(buf)
	return hex.EncodeToString(buf)
}

func (w DBWriter) clock() time.Time {
	if w.Now != nil {
		return w.Now().UTC()
	}
	return time.Now().UTC()
}

// writeUS inserts final US bars. The whole group is refused when any bar breaks
// a rule, so a retry never writes half of a group.
func (w DBWriter) writeUS(ctx context.Context, s chartapi.Series, bars []chartapi.Bar) (int, error) {
	route, err := usRouteOf(s)
	if err != nil {
		return 0, err
	}
	if route.daily {
		return w.writeUSDay(ctx, s, route, bars)
	}
	if w.Calendar == nil {
		return 0, errors.New("chartstore: US minute writes need the calendar")
	}
	now := w.clock()
	receiptBatch := fmt.Sprintf("%s-%s-%s", ChartBatchPrefix, now.Format("20060102T150405Z"), randomHex(4))
	legacyBatch := LegacyBatchPrefix + randomHex(16)
	rows := make([]usMinuteRow, 0, len(bars))
	for _, b := range bars {
		row, err := buildUSMinuteRow(s, b, w.Calendar, now, receiptBatch, legacyBatch)
		if err != nil {
			return 0, err
		}
		rows = append(rows, row)
	}
	return w.insertCount(ctx, route.table, insertUSMinuteSQL, insertUSMinuteArgs(rows))
}

func (w DBWriter) insertCount(ctx context.Context, table, sql string, args []any) (int, error) {
	rows, err := w.PG.db.Query(ctx, sql, args...)
	if err != nil {
		return 0, fmt.Errorf("chartstore: insert %s: %w", table, err)
	}
	inserted := 0
	for rows.Next() {
		inserted++
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return 0, fmt.Errorf("chartstore: insert %s: %w", table, err)
	}
	return inserted, nil
}

// usDaySources are the lower-case daily source tags (writer contract).
var usDaySources = map[string]bool{"kis": true, "toss_fallback": true, "yahoo_fallback": true}

func (w DBWriter) writeUSDay(ctx context.Context, s chartapi.Series, route usRoute, bars []chartapi.Bar) (int, error) {
	var b strings.Builder
	b.WriteString("INSERT INTO " + usDayTable + " (time, symbol, exchange, open, high, low, close, adj_close, volume, value, source, ingested_at, first_received_at) VALUES ")
	args := make([]any, 0, len(bars)*9)
	for i, bar := range bars {
		switch {
		case !bar.Closed || !usDaySources[bar.Source]:
			return 0, refuseUS(s, bar, "not a closed bar of a daily source (source %q)", bar.Source)
		case !bar.Time.UTC().Equal(bar.Time.UTC().Truncate(24 * time.Hour)):
			return 0, refuseUS(s, bar, "daily bar time is not 00:00 UTC")
		}
		if err := checkUSDecimals(s, bar, true); err != nil {
			return 0, err
		}
		if i > 0 {
			b.WriteString(", ")
		}
		n := len(args)
		fmt.Fprintf(&b, "($%d, $%d, $%d, $%d::numeric, $%d::numeric, $%d::numeric, $%d::numeric, NULL, $%d::numeric, $%d::numeric, $%d, statement_timestamp(), statement_timestamp())",
			n+1, n+2, n+3, n+4, n+5, n+6, n+7, n+8, n+9, n+10)
		args = append(args, bar.Time.UTC(), s.Symbol, route.exchange, bar.Open, bar.High, bar.Low, bar.Close, bar.Volume, bar.Value, bar.Source)
	}
	b.WriteString(" ON CONFLICT (time, symbol, exchange) DO NOTHING RETURNING time")
	return w.insertCount(ctx, usDayTable, b.String(), args)
}
