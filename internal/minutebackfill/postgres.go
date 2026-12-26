package minutebackfill

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/mgh3326/fillwire/internal/dbconn"
	"github.com/mgh3326/fillwire/internal/marketminute"
)

type postgres interface {
	Begin(context.Context) (pgx.Tx, error)
	Query(context.Context, string, ...any) (pgx.Rows, error)
	QueryRow(context.Context, string, ...any) pgx.Row
}

type Postgres struct{ db postgres }

// OpenPostgres accepts only the desktop research DB. No parse, connection,
// query or server error that might contain the DSN is returned to the caller.
func OpenPostgres(ctx context.Context, dsn string) (*Postgres, func(), error) {
	if dsn == "" {
		return nil, nil, errors.New("RESEARCH_PG_DSN is required")
	}
	// The host is pinned to loopback below, which is stricter than TLS.
	config, err := dbconn.ParsePool(dsn, dbconn.AllowPlaintext)
	if err != nil {
		return nil, nil, errors.New("invalid RESEARCH_PG_DSN")
	}
	conn := config.ConnConfig
	if conn.Host != "127.0.0.1" || conn.Port != 35432 || conn.Database != "research" {
		return nil, nil, errors.New("RESEARCH_PG_DSN must target research on 127.0.0.1:35432")
	}
	for _, fallback := range conn.Fallbacks {
		if fallback.Host != conn.Host || fallback.Port != conn.Port {
			return nil, nil, errors.New("RESEARCH_PG_DSN has a non-research fallback")
		}
	}
	if conn.ConnectTimeout <= 0 {
		conn.ConnectTimeout = 10 * time.Second
	}
	pool, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		return nil, nil, errors.New("cannot open the research database")
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, nil, errors.New("cannot connect to the research database")
	}
	return &Postgres{pool}, pool.Close, nil
}

const doneSQL = `SELECT EXISTS (
	SELECT 1 FROM backfill_manifest WHERE symbol = $1 AND venue = $2 AND day = $3
	AND status IN ('ok','empty')
)`

type queryRower interface {
	QueryRow(context.Context, string, ...any) pgx.Row
}

func completed(ctx context.Context, q queryRower, job Job) (bool, error) {
	var done bool
	day, err := time.Parse(DateLayout, job.Day)
	if err != nil {
		return false, errors.New("invalid manifest date")
	}
	if err := q.QueryRow(ctx, doneSQL, job.Symbol, job.Venue, day).Scan(&done); err != nil {
		return false, errors.New("cannot read research backfill status")
	}
	return done, nil
}

func (p *Postgres) Done(ctx context.Context, job Job) (bool, error) {
	return completed(ctx, p.db, job)
}

const krxComparisonPolicy = "krx_after_either_side"

// CrossChecks replays the comparison records oldest first. A pass under the
// old KRX policy cannot certify the stricter after-session comparison, so it is
// skipped: a mismatch or a pass recorded before it stays.
func (p *Postgres) CrossChecks(ctx context.Context) (map[SourceVenue]bool, error) {
	rows, err := p.db.Query(ctx, `SELECT source, params->>'market', venue, params ? 'cross_checked_with',
			COALESCE(params->>'comparison_policy', '')
		FROM backfill_manifest
		WHERE params ? 'cross_checked_with' OR (status = 'error' AND params ? 'compared_with')
		ORDER BY id`)
	if err != nil {
		return nil, errors.New("cannot read research cross-check records")
	}
	defer rows.Close()
	out := make(map[SourceVenue]bool)
	for rows.Next() {
		var key SourceVenue
		var policy string
		var passed bool
		if err := rows.Scan(&key.Source, &key.Market, &key.Venue, &passed, &policy); err != nil {
			return nil, errors.New("cannot decode research cross-check records")
		}
		if key.Scope == (Scope{"kr", "KRX"}) && passed && policy != krxComparisonPolicy {
			continue
		}
		out[key] = passed
	}
	if rows.Err() != nil {
		return nil, errors.New("cannot read research cross-check records")
	}
	return out, nil
}

var krInsert = insert{
	table:    "kr_minute_bars",
	columns:  strings.Fields("venue symbol time_utc session_date open high low close volume value value_reason value_basis session_segment source adjustment venue_pure batch_id fetched_at"),
	conflict: " (venue, symbol, time_utc, source) DO NOTHING",
}
var usInsert = insert{
	table:    "us_minute_bars",
	columns:  strings.Fields("venue symbol time_utc session_date open high low close volume session_segment source batch_id fetched_at"),
	conflict: " (symbol, time_utc, source) DO NOTHING",
}
var cryptoInsert = insert{
	table:    "crypto_minute_bars",
	columns:  strings.Fields("venue market symbol time_utc open high low close volume quote_volume trade_count source fetched_at"),
	conflict: " (venue, market, symbol, time_utc) DO NOTHING",
}
var manifestInsert = insert{
	table:   "backfill_manifest",
	columns: strings.Fields("source tr_id symbol venue day status reason rows rows_inserted calls pages rows_raw rows_other_date oldest_date_any end_reason first_bar last_bar segments null_value skipped_invalid sha256 bytes params adjustment_basis batch_id fetched_at"),
}

type insert struct {
	table    string
	columns  []string
	conflict string
}

func (i insert) statement(count int) string {
	var query strings.Builder
	fmt.Fprintf(&query, "INSERT INTO %s (%s) VALUES ", i.table, strings.Join(i.columns, ", "))
	param := 0
	for row := range count {
		if row > 0 {
			query.WriteString(", ")
		}
		query.WriteByte('(')
		for col := range i.columns {
			if col > 0 {
				query.WriteString(", ")
			}
			param++
			fmt.Fprintf(&query, "$%d", param)
		}
		query.WriteByte(')')
	}
	if i.conflict != "" {
		query.WriteString(" ON CONFLICT")
		query.WriteString(i.conflict)
	}
	return query.String()
}

func toFloat(raw string) (float64, error) {
	value, err := strconv.ParseFloat(raw, 64)
	if err != nil || math.IsNaN(value) || math.IsInf(value, 0) || value < 0 {
		return 0, errors.New("bar value cannot be stored as a research numeric")
	}
	return value, nil
}

// cryptoValues keeps Upbit's decimal text so the numeric columns hold the
// exchange's values exactly. first_received_at is left to the database default.
func cryptoValues(m Manifest, bar marketminute.Bar) ([]any, error) {
	if bar.Value == nil {
		return nil, errors.New("crypto bar has no quote volume")
	}
	market, _, _ := strings.Cut(m.Symbol, "-")
	values := []any{m.Venue, market, m.Symbol, bar.TimeUTC}
	for _, raw := range []string{bar.Open, bar.High, bar.Low, bar.Close, bar.Volume, *bar.Value} {
		if _, err := toFloat(raw); err != nil {
			return nil, err
		}
		values = append(values, raw)
	}
	// Upbit candles carry no trade count. The receipt time is the page's.
	return append(values, nil, upbitRowSource, bar.ReceivedAt), nil
}

func barValues(m Manifest, bar marketminute.Bar) ([]any, error) {
	values := []any{m.Venue, m.Symbol, bar.TimeUTC, bar.SessionDate}
	for _, raw := range []string{bar.Open, bar.High, bar.Low, bar.Close, bar.Volume} {
		value, err := toFloat(raw)
		if err != nil {
			return nil, err
		}
		values = append(values, value)
	}
	if m.Market == "us" {
		return append(values, bar.SessionSegment, m.Source, m.Batch, m.FetchedAt), nil
	}
	var value, reason, basis any
	if bar.Value != nil {
		amount, err := toFloat(*bar.Value)
		if err != nil {
			return nil, err
		}
		value, basis = amount, "KIS_ACML_DIFF"
	} else if m.Source == marketminute.Source {
		reason = "cumulative_chain_unproven"
	} else {
		reason = "source_does_not_prove_minute_value"
	}
	return append(values, value, reason, basis, bar.SessionSegment, m.Source, m.Adjustment, true, m.Batch, m.FetchedAt), nil
}

func asNull(text string) any {
	if text == "" {
		return nil
	}
	return text
}

func manifestValues(m Manifest, inserted int64) ([]any, error) {
	day, err := time.Parse(DateLayout, m.Day)
	if err != nil {
		return nil, err
	}
	var oldest, first, last, byteCount any
	if m.Oldest != "" {
		oldest, err = time.Parse(DateLayout, m.Oldest)
		if err != nil {
			return nil, err
		}
	}
	if len(m.Bars) > 0 {
		first, last = m.Bars[0].TimeUTC, m.Bars[len(m.Bars)-1].TimeUTC
	}
	params := map[string]string{"market": m.Market, "venue": m.Venue, "symbol": m.Symbol, "day": m.Day}
	if m.Verification.Evidence != "" {
		params["verified_evidence"] = m.Verification.Evidence
		params["verified_oldest_day"] = m.Verification.OldestDay
	}
	if m.ComparedWith != "" {
		params["compared_with"] = m.ComparedWith
	}
	if m.CrossCheckedWith != "" {
		params["cross_checked_with"] = m.CrossCheckedWith
		if m.Scope == (Scope{"kr", "KRX"}) {
			params["comparison_policy"] = krxComparisonPolicy
		}
	}
	checksum, bytes, err := m.checksum()
	if err != nil {
		return nil, err
	}
	if checksum != "" {
		params["sha256_basis"] = "canonical_bar_jsonl"
		byteCount = bytes
	}
	segments, err := json.Marshal(m.Coverage())
	if err != nil {
		return nil, err
	}
	encoded, err := json.Marshal(params)
	if err != nil {
		return nil, err
	}
	nullValue := 0
	if m.Market == "kr" {
		for _, bar := range m.Bars {
			if bar.Value == nil {
				nullValue++
			}
		}
	}
	end := m.End
	if end == "" {
		end = m.Reason
	}
	return []any{m.Source, m.TR, m.Symbol, m.Venue, day, m.Status, asNull(m.Reason), len(m.Bars), inserted,
		m.Calls, m.Pages, m.Raw, m.OtherDate, oldest, end, first, last, segments, nullValue, m.Invalid,
		asNull(checksum), byteCount, encoded, m.Adjustment, m.Batch, m.FetchedAt}, nil
}

// Save commits the bars and the corresponding manifest entry atomically.
// A concurrent writer that completes the same job first wins. Error attempts
// remain resumable. A cross-check result is an independent audit record.
func (p *Postgres) Save(ctx context.Context, m Manifest) error {
	tx, err := p.db.Begin(ctx)
	if err != nil {
		return errors.New("cannot begin a research backfill transaction")
	}
	defer tx.Rollback(ctx)
	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtextextended($1, 0))`,
		strings.Join([]string{m.Market, m.Venue, m.Symbol, m.Day}, "|")); err != nil {
		return errors.New("cannot lock research backfill job")
	}
	if m.Status != "skipped" && m.ComparedWith == "" && m.CrossCheckedWith == "" {
		done, err := completed(ctx, tx, m.Job)
		if err != nil || done {
			return err
		}
	}

	var inserted int64
	var saved []marketminute.Bar
	if m.Status == "ok" {
		spec, encode := krInsert, barValues
		switch m.Market {
		case "us":
			spec = usInsert
		case "crypto":
			spec, encode = cryptoInsert, cryptoValues
		}
		for chunk := range slices.Chunk(m.Bars, 500) {
			args := make([]any, 0, len(chunk)*len(spec.columns))
			for _, bar := range chunk {
				values, err := encode(m, bar)
				if err != nil {
					return err
				}
				args = append(args, values...)
			}
			if m.Market == "kr" {
				rows, err := tx.Query(ctx, spec.statement(len(chunk))+" RETURNING time_utc", args...)
				if err != nil {
					return errors.New("cannot insert research minute bars")
				}
				times, err := pgx.CollectRows(rows, pgx.RowTo[time.Time])
				if err != nil {
					return errors.New("cannot read inserted research minute bars")
				}
				// RETURNING can omit conflicts. Keep the canonical input order.
				insertedAt := make(map[int64]bool, len(times))
				for _, at := range times {
					insertedAt[at.Unix()] = true
				}
				for _, bar := range chunk {
					if insertedAt[bar.TimeUTC.Unix()] {
						saved = append(saved, bar)
					}
				}
				inserted += int64(len(times))
				continue
			}
			tag, err := tx.Exec(ctx, spec.statement(len(chunk)), args...)
			if err != nil {
				return errors.New("cannot insert research minute bars")
			}
			inserted += tag.RowsAffected()
		}
	}
	if m.Market == "kr" {
		m.Bars = saved
	}
	args, err := manifestValues(m, inserted)
	if err != nil {
		return errors.New("cannot encode research backfill manifest")
	}
	if _, err := tx.Exec(ctx, manifestInsert.statement(1), args...); err != nil {
		return errors.New("cannot append research backfill manifest")
	}
	if err := tx.Commit(ctx); err != nil {
		return errors.New("cannot commit research backfill job")
	}
	return nil
}
