package minutebackfill

import (
	"context"
	"errors"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/mgh3326/fillwire/internal/netpolicy"
)

type piQueryer interface {
	Query(context.Context, string, ...any) (pgx.Rows, error)
}

type PiPostgres struct{ db piQueryer }

func parsePiDSN(dsn string) (*pgxpool.Config, error) {
	if strings.TrimSpace(dsn) == "" {
		return nil, errors.New("PI_READ_DSN is required")
	}
	config, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, errors.New("invalid PI_READ_DSN")
	}
	conn := config.ConnConfig
	attempts := []*pgconn.FallbackConfig{{Host: conn.Host, Port: conn.Port, TLSConfig: conn.TLSConfig}}
	attempts = append(attempts, conn.Fallbacks...)
	for _, attempt := range attempts {
		if strings.HasPrefix(attempt.Host, "/") || netpolicy.IsLoopbackHost(attempt.Host) {
			continue
		}
		if attempt.TLSConfig == nil || attempt.TLSConfig.InsecureSkipVerify {
			return nil, errors.New("PI_READ_DSN must use sslmode=verify-full for every remote connection attempt")
		}
	}
	if conn.RuntimeParams == nil {
		conn.RuntimeParams = make(map[string]string)
	}
	conn.RuntimeParams["default_transaction_read_only"] = "on"
	if conn.ConnectTimeout <= 0 {
		conn.ConnectTimeout = 10 * time.Second
	}
	config.MaxConns = 2
	return config, nil
}

// OpenPiPostgres opens pi with every pooled transaction forced read-only.
func OpenPiPostgres(ctx context.Context, dsn string) (*PiPostgres, func(), error) {
	config, err := parsePiDSN(dsn)
	if err != nil {
		return nil, nil, err
	}
	pool, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		return nil, nil, errors.New("cannot open pi read connection")
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, nil, errors.New("cannot connect to pi read store")
	}
	return &PiPostgres{db: pool}, pool.Close, nil
}

func (p *PiPostgres) Times(ctx context.Context, job Job) ([]time.Time, error) {
	from, _, err := job.Bounds()
	if err != nil {
		return nil, err
	}
	start, end := from, from.AddDate(0, 0, 1)
	query := ""
	args := []any{job.Symbol, start, end}
	switch job.Market {
	case "kr":
		venue := map[string]string{"KRX": "KRX", "NXT": "NTX"}[job.Venue]
		query = `SELECT time FROM public.kr_candles_1m WHERE symbol=$1 AND venue=$4 AND time >= $2 AND time < $3`
		args = append(args, venue)
	case "us":
		start = time.Date(from.Year(), from.Month(), from.Day(), 4, 0, 0, 0, from.Location())
		end = time.Date(from.Year(), from.Month(), from.Day(), 20, 0, 0, 0, from.Location())
		args[1], args[2] = start, end
		query = `SELECT time FROM public.us_candles_1m
			WHERE symbol=$1 AND exchange='TOSS_INTEGRATED' AND is_closed IS TRUE
			AND time >= $2 AND time < $3`
	case "crypto":
		query = `SELECT c.time FROM public.crypto_candles_1m AS c
			JOIN public.crypto_instruments AS i ON i.id = c.instrument_id
			WHERE i.venue='upbit' AND i.product='spot' AND i.venue_symbol=$1
			AND c.is_closed IS TRUE AND c.time >= $2 AND c.time < $3`
	default:
		return nil, errors.New("invalid market for pi read")
	}
	rows, err := p.db.Query(ctx, query, args...)
	if err != nil {
		return nil, errors.New("cannot read pi minute coverage")
	}
	defer rows.Close()
	var times []time.Time
	for rows.Next() {
		var at time.Time
		if err := rows.Scan(&at); err != nil {
			return nil, errors.New("cannot decode pi minute coverage")
		}
		times = append(times, at.UTC())
	}
	if rows.Err() != nil {
		return nil, errors.New("cannot read pi minute coverage")
	}
	if job.Market == "crypto" {
		covered, err := p.cryptoCoverage(ctx, job.Symbol, start, end)
		if err != nil {
			return nil, err
		}
		times = append(times, covered...)
	}
	return times, nil
}

func (p *PiPostgres) cryptoCoverage(ctx context.Context, symbol string, from, until time.Time) ([]time.Time, error) {
	rows, err := p.db.Query(ctx, `SELECT covered_from, covered_until
		FROM public.upbit_minute_collection_coverage
		WHERE market=$1 AND covered_until > $2 AND covered_from < $3`, symbol, from, until)
	if err != nil {
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && (pgErr.Code == "42501" || pgErr.Code == "42P01") {
			return nil, nil
		}
		return nil, errors.New("cannot read pi crypto collection coverage")
	}
	defer rows.Close()
	var out []time.Time
	for rows.Next() {
		var start, end time.Time
		if err := rows.Scan(&start, &end); err != nil {
			return nil, errors.New("cannot decode pi crypto collection coverage")
		}
		start, end = start.UTC(), end.UTC()
		if start.Before(from) {
			start = from.UTC()
		}
		if end.After(until) {
			end = until.UTC()
		}
		for at := start; at.Before(end); at = at.Add(time.Minute) {
			out = append(out, at)
		}
	}
	if rows.Err() != nil {
		return nil, errors.New("cannot read pi crypto collection coverage")
	}
	return out, nil
}
