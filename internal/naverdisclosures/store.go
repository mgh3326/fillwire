package naverdisclosures

import (
	"context"
	"errors"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
)

type PGStore struct{ pool *pgxpool.Pool }

func OpenPG(ctx context.Context, dsn, role string) (*PGStore, error) {
	if strings.TrimSpace(dsn) == "" {
		return nil, errors.New("naver_disclosures: writer DSN is empty")
	}
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, errors.New("naver_disclosures: writer DSN refused")
	}
	cfg.MaxConns = 2
	cfg.AfterConnect = func(ctx context.Context, c *pgx.Conn) error {
		if _, err := c.Exec(ctx, "SET ROLE "+pgx.Identifier{role}.Sanitize()); err != nil {
			return errors.New("naver_disclosures: writer role refused")
		}
		var current string
		if err := c.QueryRow(ctx, "SELECT current_user").Scan(&current); err != nil || current != role {
			return errors.New("naver_disclosures: writer role refused")
		}
		return nil
	}
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, errors.New("naver_disclosures: writer connection failed")
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, errors.New("naver_disclosures: writer connection failed")
	}
	return &PGStore{pool}, nil
}
func (s *PGStore) Close() { s.pool.Close() }
func (s *PGStore) Newest(ctx context.Context, symbol string) (*time.Time, error) {
	var at pgtype.Timestamptz
	err := s.pool.QueryRow(ctx, `SELECT max(provider_created_at) FROM public.market_events WHERE source='naver_disclosure' AND category='disclosure' AND market='kr' AND symbol=$1`, symbol).Scan(&at)
	if err != nil {
		return nil, dbErr(err)
	}
	if !at.Valid {
		return nil, nil
	}
	value := at.Time.UTC()
	return &value, nil
}
func (s *PGStore) DART(ctx context.Context, symbol, day, title string) ([]string, error) {
	rows, err := s.pool.Query(ctx, dartMatchQuery, symbol, day)
	if err != nil {
		return nil, dbErr(err)
	}
	defer rows.Close()
	out := []string{}
	for rows.Next() {
		var id, existingTitle string
		if err := rows.Scan(&id, &existingTitle); err != nil {
			return nil, dbErr(err)
		}
		if normTitle(existingTitle) == title {
			out = append(out, id)
		}
	}
	return out, dbErr(rows.Err())
}

const dartMatchQuery = `SELECT source_event_id,COALESCE(title,'') FROM public.market_events WHERE source='dart' AND category IN ('disclosure','earnings') AND market='kr' AND symbol=$1 AND event_date=$2::date AND source_event_id IS NOT NULL`

func (s *PGStore) InsertBatch(ctx context.Context, events []Event) (int, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return 0, errors.New("naver_disclosures: transaction failed")
	}
	defer tx.Rollback(ctx)
	inserted := 0
	for _, e := range events {
		added, err := insertEvent(ctx, tx, e)
		if err != nil {
			return 0, err
		}
		if added {
			inserted++
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return 0, errors.New("naver_disclosures: transaction failed")
	}
	return inserted, nil
}

func insertEvent(ctx context.Context, tx pgx.Tx, e Event) (bool, error) {
	raw := map[string]any{}
	for k, v := range e.Raw {
		raw[k] = v
	}
	raw["datetime"] = e.RawTime
	if e.DartReceipt != nil {
		raw["dart_rcept_no"] = *e.DartReceipt
	}
	tag, err := tx.Exec(ctx, `INSERT INTO public.market_events (category, market, country, symbol, title, event_date, source_timezone, time_hint, status, source, source_event_id, raw_payload_json, first_received_at, fetched_at, provider_created_at, provider_created_raw) VALUES ('disclosure','kr','KR',$1,$2,$3::date,'Asia/Seoul','unknown','released','naver_disclosure',$4,$5::jsonb,$6,$6,$7,$8) ON CONFLICT (source,category,market,source_event_id) WHERE source_event_id IS NOT NULL DO NOTHING`, e.Symbol, e.Title, e.EventDate, e.ID, raw, e.ReceivedAt, e.ProviderAt, e.RawTime)
	if err != nil {
		return false, dbErr(err)
	}
	return tag.RowsAffected() == 1, nil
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
