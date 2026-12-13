package chartstore

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/mgh3326/fillwire/internal/chartapi"
	"github.com/mgh3326/fillwire/internal/marketminute"
)

// Equity tables (hk 8840): the KR operational minute store public.kr_candles_1m
// after auto_trader hk 8715 (docs/contracts/market-data-writer.md, "Operational
// equity minute cutover") and the KR daily base public.kr_candles_1d. Both are
// keyed (time, symbol, venue); the series' venue is the stored venue, and a
// series never reads or writes another venue's rows.
type equityTable struct {
	name   string
	venue  string
	minute bool
}

var equityTables = map[string]equityTable{
	"kr|KRX|1m": {name: "public.kr_candles_1m", venue: "KRX", minute: true},
	"kr|NTX|1m": {name: "public.kr_candles_1m", venue: "NTX", minute: true},
	"kr|KRX|1d": {name: "public.kr_candles_1d", venue: "KRX"},
}

func equityLookup(s chartapi.Series) (equityTable, bool) {
	t, ok := equityTables[s.Market+"|"+s.Venue+"|"+string(s.Interval)]
	return t, ok
}

// KR minute writer contract constants.
const (
	// BatchPrefixLive names a first receipt: the page was received while its
	// minute was still fresh. It must not contain "backfill" and must not
	// start with "promote-": receipt-aware readers read those as unproven.
	BatchPrefixLive = "fillwire-chart"
	// BatchPrefixBackfill names a historical fill. It contains "backfill", so a
	// later genuine collector receipt replaces its evidence (the hk 8715
	// conflict clause) and readers withhold the first-receipt claim.
	BatchPrefixBackfill = "fillwire-chart-backfill"
	// LiveReceiptWindow is how long after a minute's end a response page still
	// counts as that minute's first receipt. A chart read-through that fills
	// a minute the collectors missed minutes ago is a live gap fill; one that
	// reaches back further is a historical fill.
	LiveReceiptWindow = 5 * time.Minute
	// receiptSkew is the contract's tolerance for a receipt ahead of the
	// writer clock.
	receiptSkew = 5 * time.Second
)

// krMinuteSources is the table CHECK vocabulary of public.kr_candles_1m.source
// (KR: KIWOOM|KIS|TOSS|UNKNOWN). NH and KB bars are served but not stored.
var krMinuteSources = map[string]bool{"KIWOOM": true, "KIS": true, "TOSS": true, "UNKNOWN": true}

// ErrSourceNotStorable marks bars whose source the table's CHECK does not
// admit. The other bars of the write are stored; these are only answered.
var ErrSourceNotStorable = errors.New("chartstore: source is outside the table's source vocabulary")

const readKRMinuteSQL = `SELECT c.time, c.open::text, c.high::text, c.low::text, c.close::text,
       c.volume::text, c.value::text, c.source,
       CASE WHEN c.batch_id IS NOT NULL AND c.batch_id NOT ILIKE '%backfill%' AND c.batch_id NOT ILIKE 'promote-%'
            THEN c.retrieved_at END,
       (c.batch_id IS NOT NULL OR c.time + interval '1 minute' <= statement_timestamp())
FROM public.kr_candles_1m AS c
WHERE c.symbol = $1 AND c.venue = $4 AND c.time >= $2 AND c.time < $3
ORDER BY c.time`

const readKRDaySQL = `SELECT c.time, c.open::text, c.high::text, c.low::text, c.close::text,
       c.volume::text, c.value::text, c.source, c.first_received_at, TRUE
FROM public.kr_candles_1d AS c
WHERE c.symbol = $1 AND c.venue = $4 AND c.time >= $2 AND c.time < $3
ORDER BY c.time`

// readEquity reads the stored bars of one equity series. The chart values are
// the base columns (the hk 8715 guard keeps them the chart's), not the receipt
// array. A synthetic cache receipt (a backfill or promotion batch, or none) is
// not reported as a first receipt.
func readEquity(ctx context.Context, q queryer, t equityTable, symbol string, r chartapi.Range) ([]chartapi.Bar, error) {
	sql := readKRDaySQL
	if t.minute {
		sql = readKRMinuteSQL
	}
	rows, err := q.Query(ctx, sql, symbol, r.From, r.Until, t.venue)
	if err != nil {
		return nil, fmt.Errorf("chartstore: read %s: %w", t.name, err)
	}
	defer rows.Close()
	var out []chartapi.Bar
	for rows.Next() {
		var (
			bar      chartapi.Bar
			value    *string
			source   *string
			received *time.Time
		)
		if err := rows.Scan(&bar.Time, &bar.Open, &bar.High, &bar.Low, &bar.Close, &bar.Volume, &value, &source, &received, &bar.Closed); err != nil {
			return nil, fmt.Errorf("chartstore: scan %s: %w", t.name, err)
		}
		bar.Time = bar.Time.UTC()
		if value != nil {
			bar.Value = *value
		}
		if source != nil {
			bar.Source = *source
		}
		if received != nil {
			bar.FirstReceivedAt = received.UTC()
		}
		out = append(out, bar)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("chartstore: read %s: %w", t.name, err)
	}
	return out, nil
}

// writeEquity inserts the final bars of an equity series.
func (w DBWriter) writeEquity(ctx context.Context, t equityTable, s chartapi.Series, bars []chartapi.Bar) (int, error) {
	if t.minute {
		return w.writeKRMinutes(ctx, t, s, bars)
	}
	return w.writeKRDays(ctx, t, s, bars)
}

func (w DBWriter) now() time.Time {
	if w.Now != nil {
		return w.Now().UTC()
	}
	return time.Now().UTC()
}

// batchID is one provenance batch id per run: <prefix>-kr-<UTCcompact>-<8hex>
// (producer ids use [A-Za-z0-9._:-], 1-100 characters).
func batchID(prefix string, now time.Time) string {
	var raw [4]byte
	_, _ = rand.Read(raw[:])
	return fmt.Sprintf("%s-kr-%s-%x", prefix, now.UTC().Format("20060102T150405Z"), raw)
}

const insertKRMinuteHead = `INSERT INTO public.kr_candles_1m
    (time, session_date_kst, symbol, venue, session_segment, source,
     open, high, low, close, volume, value, retrieved_at, batch_id) VALUES `

// writeKRMinutes inserts closed KR minutes with the writer contract's rules:
//
//   - INSERT ... ON CONFLICT (time, symbol, venue) DO NOTHING: a chart cache
//     fill never replaces a stored row, and a key another writer holds keeps
//     its first receipt. Only final bars arrive here (the service filters).
//   - retrieved_at is the response page's receipt time, at least the bar start
//   - 60 s + 10 s and at most 5 s ahead of the writer clock.
//   - batch_id: a bar received within LiveReceiptWindow of its end is a first
//     receipt and gets a batch that does not look like backfill or promotion;
//     a later fill gets a backfill batch, which a genuine receipt can replace.
//   - source must be in the table vocabulary; other bars are not stored.
//   - session_segment comes from the exchange calendar, session_date_kst is
//     the bar's KST date; a minute the calendar labels UNKNOWN is refused.
func (w DBWriter) writeKRMinutes(ctx context.Context, t equityTable, s chartapi.Series, bars []chartapi.Bar) (int, error) {
	if w.Calendar == nil {
		return 0, errors.New("chartstore: KR minute writes need the exchange calendar")
	}
	now := w.now()
	var live, backfill []chartapi.Bar
	var notStorable []string
	for _, b := range bars {
		if err := CheckBar(b); err != nil {
			return 0, err
		}
		if !b.Time.Equal(b.Time.Truncate(time.Minute)) {
			return 0, fmt.Errorf("chartstore: bar %s is not minute-aligned", b.Time.Format(time.RFC3339))
		}
		end := b.Time.Add(time.Minute)
		if b.FirstReceivedAt.Before(b.Time.Add(70*time.Second)) || b.FirstReceivedAt.After(now.Add(receiptSkew)) {
			return 0, fmt.Errorf("chartstore: bar %s has a receipt time outside the writer contract", b.Time.Format(time.RFC3339))
		}
		if seg := w.Calendar.Segment("kr", t.venue, b.Time); seg == marketminute.SegmentUnknown {
			return 0, fmt.Errorf("chartstore: bar %s is outside the %s sessions", b.Time.Format(time.RFC3339), t.venue)
		}
		if !krMinuteSources[b.Source] {
			notStorable = append(notStorable, b.Source)
			continue
		}
		if b.FirstReceivedAt.Sub(end) <= LiveReceiptWindow {
			live = append(live, b)
		} else {
			backfill = append(backfill, b)
		}
	}
	inserted := 0
	for _, group := range []struct {
		prefix string
		bars   []chartapi.Bar
	}{{BatchPrefixLive, live}, {BatchPrefixBackfill, backfill}} {
		if len(group.bars) == 0 {
			continue
		}
		sql, args := insertKRMinuteSQL(t.venue, s.Symbol, group.bars, w.Calendar, batchID(group.prefix, now))
		n, err := w.PG.insertReturning(ctx, sql, args, t.name)
		inserted += n
		if err != nil {
			return inserted, err
		}
	}
	if len(notStorable) > 0 {
		sort.Strings(notStorable)
		return inserted, fmt.Errorf("%w: %d bar(s) from %s answered, not stored", ErrSourceNotStorable, len(notStorable), strings.Join(uniqueStrings(notStorable), ","))
	}
	return inserted, nil
}

func uniqueStrings(sorted []string) []string {
	var out []string
	for i, s := range sorted {
		if i == 0 || s != sorted[i-1] {
			out = append(out, s)
		}
	}
	return out
}

func insertKRMinuteSQL(venue, symbol string, bars []chartapi.Bar, calendar *marketminute.Calendar, batch string) (string, []any) {
	var b strings.Builder
	b.WriteString(insertKRMinuteHead)
	var args []any
	for i, bar := range bars {
		if i > 0 {
			b.WriteString(", ")
		}
		n := len(args)
		fmt.Fprintf(&b, "($%d::timestamptz, $%d::date, $%d::text, $%d::text, $%d::text, $%d::text, $%d::numeric, $%d::numeric, $%d::numeric, $%d::numeric, $%d::numeric, $%d::numeric, $%d::timestamptz, $%d::text)",
			n+1, n+2, n+3, n+4, n+5, n+6, n+7, n+8, n+9, n+10, n+11, n+12, n+13, n+14)
		args = append(args,
			bar.Time.UTC(), marketminute.SessionDate("kr", bar.Time).Format("2006-01-02"), symbol, venue,
			calendar.Segment("kr", venue, bar.Time), bar.Source,
			bar.Open, bar.High, bar.Low, bar.Close, bar.Volume, nullable(bar.Value),
			bar.FirstReceivedAt.UTC(), batch)
	}
	b.WriteString(" ON CONFLICT (time, symbol, venue) DO NOTHING RETURNING time")
	return b.String(), args
}

// writeKRDays inserts settled KR daily bars as the daily writer does: INSERT
// ... ON CONFLICT DO NOTHING with ingested_at = first_received_at =
// statement_timestamp(). value is NOT NULL in the table, so a bar without one
// is refused.
func (w DBWriter) writeKRDays(ctx context.Context, t equityTable, s chartapi.Series, bars []chartapi.Bar) (int, error) {
	var b strings.Builder
	b.WriteString("INSERT INTO public.kr_candles_1d (time, symbol, venue, open, high, low, close, volume, value, source, ingested_at, first_received_at) VALUES ")
	var args []any
	for i, bar := range bars {
		if err := CheckBar(bar); err != nil {
			return 0, err
		}
		if bar.Value == "" || !bar.Time.Equal(bar.Time.Truncate(24*time.Hour)) {
			return 0, fmt.Errorf("chartstore: daily bar %s needs a value and a 00:00 UTC time", bar.Time.Format(time.RFC3339))
		}
		if i > 0 {
			b.WriteString(", ")
		}
		n := len(args)
		fmt.Fprintf(&b, "($%d::timestamptz, $%d::text, $%d::text, $%d::numeric, $%d::numeric, $%d::numeric, $%d::numeric, $%d::numeric, $%d::numeric, $%d::text, statement_timestamp(), statement_timestamp())",
			n+1, n+2, n+3, n+4, n+5, n+6, n+7, n+8, n+9, n+10)
		args = append(args, bar.Time.UTC(), s.Symbol, t.venue, bar.Open, bar.High, bar.Low, bar.Close, bar.Volume, bar.Value, bar.Source)
	}
	b.WriteString(" ON CONFLICT (time, symbol, venue) DO NOTHING RETURNING time")
	return w.PG.insertReturning(ctx, b.String(), args, t.name)
}

// insertReturning runs an INSERT ... RETURNING and counts the rows.
func (p *PG) insertReturning(ctx context.Context, sql string, args []any, table string) (int, error) {
	rows, err := p.db.Query(ctx, sql, args...)
	if err != nil {
		return 0, fmt.Errorf("chartstore: insert %s: %w", table, err)
	}
	n := 0
	for rows.Next() {
		n++
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return n, fmt.Errorf("chartstore: insert %s: %w", table, err)
	}
	return n, nil
}
