package naverdisclosures

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/mgh3326/fillwire/internal/eventscheduler"
)

type PGStore struct{ pool *pgxpool.Pool }

func NewPGStore(pool *pgxpool.Pool) *PGStore { return &PGStore{pool: pool} }

type writerConnKey struct{ store *PGStore }

func (s *PGStore) AcquireCycle(ctx context.Context, source string) (context.Context, func(), error) {
	conn, release, err := eventscheduler.AcquireCycleSession(ctx, s.pool, "public.market_events/"+source)
	if err != nil || release == nil {
		return ctx, release, err
	}
	return context.WithValue(ctx, writerConnKey{s}, conn), release, nil
}

func (s *PGStore) Newest(ctx context.Context, symbol string) (*time.Time, error) {
	conn, ok := ctx.Value(writerConnKey{s}).(*pgxpool.Conn)
	if !ok {
		return nil, errors.New("naver_disclosures: writer lease required")
	}
	var at pgtype.Timestamptz
	err := conn.QueryRow(ctx, `SELECT max(provider_created_at) FROM public.market_events
WHERE source=$1 AND category='disclosure' AND market='kr' AND symbol=$2`, Provider, symbol).Scan(&at)
	if err != nil || !at.Valid {
		return nil, dbErr(err)
	}
	return new(at.Time.UTC()), nil
}

type dartKey struct{ day, title string }

type dartMatch struct {
	id    string
	count int
}

func readDART(ctx context.Context, tx pgx.Tx, symbol string, days []pgtype.Date) (map[dartKey]dartMatch, error) {
	rows, err := tx.Query(ctx, `SELECT event_date, source_event_id, COALESCE(title,'')
FROM public.market_events WHERE source='dart' AND category='disclosure'
AND market='kr' AND symbol=$1 AND event_date=ANY($2::date[])`, symbol, days)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	matches := make(map[dartKey]dartMatch)
	for rows.Next() {
		var day time.Time
		var title string
		var id *string
		if err := rows.Scan(&day, &id, &title); err != nil {
			return nil, err
		}
		if id == nil {
			continue
		}
		key := dartKey{day.Format(time.DateOnly), normTitle(title)}
		match := matches[key]
		match.count++
		match.id = *id
		matches[key] = match
	}
	return matches, rows.Err()
}

func eventRow(e Event, matches map[dartKey]dartMatch) pgx.NamedArgs {
	raw := make(map[string]any, len(e.Raw)+2)
	for k, v := range e.Raw {
		raw[k] = v
	}
	raw["datetime"] = e.RawTime
	day := e.EventDate()
	if match := matches[dartKey{day, normTitle(e.Title)}]; match.count == 1 && match.id != "" {
		raw["dart_rcept_no"] = match.id
	}
	return pgx.NamedArgs{
		"category": "disclosure", "market": "kr", "country": "KR",
		"symbol": e.Symbol, "company_name": nil, "title": e.Title, "event_date": day,
		"release_time_utc": nil, "release_time_local": nil, "source_timezone": "Asia/Seoul",
		"time_hint": "unknown", "importance": nil, "status": "released", "source": Provider,
		"source_event_id": e.ID, "source_url": nil, "fiscal_year": nil, "fiscal_quarter": nil,
		"provider_created_at": e.ProviderAt, "provider_created_raw": e.RawTime,
		"first_received_at": e.ReceivedAt, "fetched_at": e.ReceivedAt, "raw_payload_json": raw,
	}
}

const insertSQL = `INSERT INTO public.market_events (
category, market, country, symbol, company_name, title, event_date, release_time_utc,
release_time_local, source_timezone, time_hint, importance, status, source, source_event_id,
source_url, fiscal_year, fiscal_quarter, provider_created_at, provider_created_raw,
first_received_at, fetched_at, raw_payload_json
) VALUES (
@category, @market, @country, @symbol, @company_name, @title, @event_date::text::date,
@release_time_utc, @release_time_local, @source_timezone, @time_hint, @importance, @status,
@source, @source_event_id, @source_url, @fiscal_year, @fiscal_quarter,
@provider_created_at, @provider_created_raw, @first_received_at, @fetched_at, @raw_payload_json::jsonb
) ON CONFLICT (source,category,market,source_event_id) WHERE source_event_id IS NOT NULL DO NOTHING`

func (s *PGStore) InsertBatch(ctx context.Context, events []Event) (int, error) {
	if len(events) == 0 {
		return 0, nil
	}
	conn, ok := ctx.Value(writerConnKey{s}).(*pgxpool.Conn)
	if !ok {
		return 0, errors.New("naver_disclosures: writer lease required")
	}
	tx, err := conn.Begin(ctx)
	if err != nil {
		return 0, dbErr(err)
	}
	defer tx.Rollback(ctx)

	seen := make(map[string]bool)
	var days []pgtype.Date
	for _, event := range events {
		day := event.EventDate()
		if !seen[day] {
			date, err := time.Parse(time.DateOnly, day)
			if err != nil {
				return 0, dbErr(err)
			}
			days = append(days, pgtype.Date{Time: date, Valid: true})
			seen[day] = true
		}
	}
	matches, err := readDART(ctx, tx, events[0].Symbol, days)
	if err != nil {
		return 0, dbErr(err)
	}
	inserted := 0
	var batch pgx.Batch
	for _, event := range events {
		batch.Queue(insertSQL, eventRow(event, matches)).Exec(func(tag pgconn.CommandTag) error {
			inserted += int(tag.RowsAffected())
			return nil
		})
	}
	if err := tx.SendBatch(ctx, &batch).Close(); err != nil {
		return 0, dbErr(err)
	}
	if err := tx.Commit(ctx); err != nil {
		return 0, dbErr(err)
	}
	return inserted, nil
}

func dbErr(err error) error {
	if err == nil {
		return nil
	}
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		return errors.New("naver_disclosures: store SQLSTATE " + pgErr.Code)
	}
	return errors.New("naver_disclosures: store failed")
}
