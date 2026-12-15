package minutebackfill

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type piQueryer interface {
	Query(context.Context, string, ...any) (pgx.Rows, error)
}

type PiPostgres struct{ db piQueryer }

// OpenPiPostgres opens pi with every pooled transaction forced read-only.
func OpenPiPostgres(ctx context.Context, dsn string) (*PiPostgres, func(), error) {
	if dsn == "" {
		return nil, nil, errors.New("PI_READ_DSN is required")
	}
	config, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, nil, errors.New("invalid PI_READ_DSN")
	}
	config.ConnConfig.RuntimeParams["default_transaction_read_only"] = "on"
	if config.ConnConfig.ConnectTimeout <= 0 {
		config.ConnConfig.ConnectTimeout = 10 * time.Second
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
		query = `SELECT time FROM public.us_candles_1m WHERE symbol=$1 AND time >= $2 AND time < $3`
	case "crypto":
		query = `SELECT c.time FROM public.crypto_candles_1m AS c
			JOIN public.crypto_instruments AS i ON i.id = c.instrument_id
			WHERE i.venue='upbit' AND i.product='spot' AND i.venue_symbol=$1 AND c.time >= $2 AND c.time < $3`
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
	return times, nil
}
