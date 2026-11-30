package upbitminute

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/stdlib"
)

const writerRole = "at_marketdata_writer"

func openDB(dsn string) (*sql.DB, error) {
	if dsn == "" {
		return nil, errors.New("PostgreSQL DSN is required")
	}
	cfg, err := pgx.ParseConfig(dsn)
	if err != nil {
		return nil, errors.New("invalid PostgreSQL DSN")
	}
	cfg.ConnectTimeout = 5 * time.Second
	db := stdlib.OpenDB(*cfg)
	db.SetMaxOpenConns(1)
	return db, nil
}

const latestHoldingsSQL = `
SELECT holdings
FROM review.account_value_snapshots
WHERE account = $1 AND market = 'crypto'
ORDER BY day DESC
LIMIT 1`

func snapshotHoldings(db *sql.DB, account string) holdingsSource {
	return func(ctx context.Context) ([]string, error) {
		ctx, stop := context.WithTimeout(ctx, 5*time.Second)
		defer stop()
		tx, err := db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
		if err != nil {
			return nil, dbError("start holdings read", err)
		}
		defer tx.Rollback()
		var data []byte
		err = tx.QueryRowContext(ctx, latestHoldingsSQL, account).Scan(&data)
		if errors.Is(err, sql.ErrNoRows) {
			return nil, errors.New("no Auto Trader snapshot for the configured Upbit account")
		}
		if err != nil {
			return nil, dbError("read holdings snapshot", err)
		}
		var rows []struct {
			Symbol   string `json:"symbol"`
			Quantity string `json:"quantity"`
		}
		if err := json.Unmarshal(data, &rows); err != nil || rows == nil {
			return nil, errors.New("invalid Auto Trader holdings snapshot")
		}
		var markets []string
		for _, row := range rows {
			qty, ok := number(json.Number(row.Quantity))
			if !ok || qty.Sign() < 0 {
				return nil, errors.New("invalid quantity in Auto Trader holdings snapshot")
			}
			if qty.Sign() > 0 && validMarket(row.Symbol) {
				markets = append(markets, row.Symbol)
			}
		}
		return markets, nil
	}
}

const instrumentSQL = `
SELECT id FROM public.crypto_instruments
WHERE venue = 'upbit' AND product = 'spot' AND venue_symbol = $1`

// Cast via text so pgx preserves the input decimal strings as exact NUMERIC.
const insertCandleSQL = `
INSERT INTO public.crypto_candles_1m (
  instrument_id, time, open, high, low, close, base_volume, quote_volume,
  is_closed, source, source_event_at
) VALUES (
  $1, $2, $3::text::numeric, $4::text::numeric, $5::text::numeric, $6::text::numeric,
  $7::text::numeric, $8::text::numeric, TRUE, $9, $10
)
ON CONFLICT (instrument_id, time) DO NOTHING`

func checkWriterRole(ctx context.Context, db *sql.DB) error {
	ctx, stop := context.WithTimeout(ctx, 5*time.Second)
	defer stop()
	var inherits bool
	err := db.QueryRowContext(ctx,
		"SELECT pg_has_role(current_user, oid, 'USAGE') AND NOT (SELECT rolsuper FROM pg_roles WHERE rolname = current_user) FROM pg_roles WHERE rolname = $1",
		writerRole).Scan(&inherits)
	if errors.Is(err, sql.ErrNoRows) || err == nil && !inherits {
		return fmt.Errorf("PostgreSQL login must inherit %s", writerRole)
	}
	if err != nil {
		return dbError("check market-data writer role", err)
	}
	return nil
}

func postgresSink(db *sql.DB, logger *slog.Logger) candleSink {
	ids := make(map[string]int64)
	return func(ctx context.Context, b Bar) error {
		ctx, stop := context.WithTimeout(ctx, 5*time.Second)
		defer stop()
		id, ok := ids[b.Market]
		if !ok {
			err := db.QueryRowContext(ctx, instrumentSQL, b.Market).Scan(&id)
			if errors.Is(err, sql.ErrNoRows) {
				logger.Warn("skipping Upbit candle with no registered instrument", "market", b.Market, "minute", b.Time)
				return nil
			}
			if err != nil {
				return dbError("resolve Upbit instrument", err)
			}
			ids[b.Market] = id
		}
		if _, err := db.ExecContext(ctx, insertCandleSQL, id, b.Time, b.Open, b.High, b.Low,
			b.Close, b.BaseVolume, b.QuoteVolume, b.Source, b.ReceivedAt); err != nil {
			var pgErr *pgconn.PgError
			if errors.As(err, &pgErr) && pgErr.Code == "23503" {
				delete(ids, b.Market)
			}
			return dbError("insert closed Upbit candle", err)
		}
		return nil
	}
}

func dbError(op string, err error) error {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		return fmt.Errorf("%s: SQLSTATE %s", op, pgErr.Code)
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return fmt.Errorf("%s: %w", op, err)
	}
	return errors.New(op + " failed")
}
