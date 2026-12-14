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

// A row says every minute start in [covered_from, covered_until) was searched
// and each traded minute in it is stored.
const insertCoverageSQL = `
INSERT INTO public.upbit_minute_collection_coverage (
  market, covered_from, covered_until, completed_at
) VALUES ($1, $2, $3, clock_timestamp())
ON CONFLICT (market, covered_from, covered_until) DO NOTHING`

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

// postgresSink commits a market's candles and their coverage spans in one
// transaction.
func postgresSink(db *sql.DB, logger *slog.Logger) marketSink {
	ids := make(map[string]int64)
	return func(ctx context.Context, market string, bars []Bar, covered []minuteWindow) (int, error) {
		// The deadline covers the whole transaction, including its commit.
		ctx, stop := context.WithTimeout(ctx, 5*time.Second+time.Duration(len(bars))*20*time.Millisecond)
		defer stop()
		// Look up before the transaction: the pool has a single connection.
		id, ok := ids[market]
		if !ok {
			err := db.QueryRowContext(ctx, instrumentSQL, market).Scan(&id)
			if errors.Is(err, sql.ErrNoRows) {
				for _, b := range bars {
					logger.Warn("skipping Upbit candle with no registered instrument", "market", b.Market, "minute", b.Time)
				}
				// The candles are not stored, so their spans are dropped too.
				return len(bars), nil
			}
			if err != nil {
				return 0, dbError("resolve Upbit instrument", err)
			}
			ids[market] = id
		}
		tx, err := db.BeginTx(ctx, nil)
		if err != nil {
			return 0, dbError("start Upbit candle write", err)
		}
		defer tx.Rollback()
		for _, b := range bars {
			if _, err := tx.ExecContext(ctx, insertCandleSQL, id, b.Time, b.Open, b.High, b.Low,
				b.Close, b.BaseVolume, b.QuoteVolume, b.Source, b.ReceivedAt); err != nil {
				var pgErr *pgconn.PgError
				if errors.As(err, &pgErr) && pgErr.Code == "23503" {
					delete(ids, market)
				}
				return 0, dbError("insert closed Upbit candle", err)
			}
		}
		if len(covered) > 0 {
			if err := insertCoverage(ctx, tx, logger, market, covered); err != nil {
				return 0, err
			}
		}
		if err := tx.Commit(); err != nil {
			return 0, dbError("commit Upbit candles", err)
		}
		return len(bars), nil
	}
}

// insertCoverage adds the spans to tx. A missing grant drops them and leaves the
// transaction's candles committable; any other failure fails the transaction.
func insertCoverage(ctx context.Context, tx *sql.Tx, logger *slog.Logger, market string, covered []minuteWindow) error {
	// A failed statement aborts a PostgreSQL transaction up to the savepoint.
	if _, err := tx.ExecContext(ctx, "SAVEPOINT coverage"); err != nil {
		return dbError("prepare Upbit coverage write", err)
	}
	for _, span := range covered {
		_, err := tx.ExecContext(ctx, insertCoverageSQL, market, span.from, span.until)
		if err == nil {
			continue
		}
		var pgErr *pgconn.PgError
		if !errors.As(err, &pgErr) || pgErr.Code != "42501" {
			return dbError("insert Upbit minute coverage", err)
		}
		if _, err := tx.ExecContext(ctx, "ROLLBACK TO SAVEPOINT coverage"); err != nil {
			return dbError("discard refused Upbit coverage", err)
		}
		logger.Warn("Upbit minute coverage not recorded: permission denied", "market", market, "from", covered[0].from, "spans", len(covered))
		return nil
	}
	return nil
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
