package tossflows

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/mgh3326/fillwire/internal/binancebars"
	"github.com/mgh3326/fillwire/internal/dbconn"
)

var writerTables = []string{
	"public.toss_investor_ranking_snapshots",
	"public.toss_investor_ranking_rows",
	"public.toss_sector_tree_versions",
	"public.toss_sectors",
	"public.toss_sector_members",
	"public.toss_sector_ranking_snapshots",
	"public.toss_sector_ranking_rows",
}

const (
	investorSnapshotsInsertSQL = `INSERT INTO public.toss_investor_ranking_snapshots
		(market, investor, side, ranked_at, first_received_at, provisional, row_count, source)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8) ON CONFLICT DO NOTHING RETURNING id`
	investorRowsInsertSQL = `INSERT INTO public.toss_investor_ranking_rows
		(snapshot_id, rank, symbol, amount_krw, currency)
		SELECT $1, rank, symbol, amount_krw, currency
		FROM jsonb_to_recordset($2::jsonb) AS r(rank int, symbol text, amount_krw numeric, currency text)`
	sectorTreeVersionsInsertSQL = `INSERT INTO public.toss_sector_tree_versions (fetched_at, content_sha256)
		VALUES ($1,$2) ON CONFLICT DO NOTHING RETURNING id`
	sectorsInsertSQL = `INSERT INTO public.toss_sectors
		(version_id, sector_id, name, parent_id, level)
		SELECT $1, sector_id, name, parent_id, level
		FROM jsonb_to_recordset($2::jsonb) AS s(sector_id text, name text, parent_id text, level smallint)`
	sectorMembersInsertSQL = `INSERT INTO public.toss_sector_members
		(version_id, sector_id, symbol)
		SELECT $1, sector_id, symbol
		FROM jsonb_to_recordset($2::jsonb) AS s(sector_id text, members jsonb)
		CROSS JOIN LATERAL jsonb_array_elements_text(s.members) AS m(symbol)`
	sectorRankingSnapshotsInsertSQL = `INSERT INTO public.toss_sector_ranking_snapshots
		(market, ranking_type, duration, provider_time, provider_time_reason, first_received_at, content_sha256, source)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8) RETURNING id`
	sectorRankingRowsInsertSQL = `INSERT INTO public.toss_sector_ranking_rows
		(snapshot_id, rank, sector_id, name, change_rate, trading_amount, market_cap, currency)
		SELECT $1, rank, sector_id, name, change_rate, trading_amount, market_cap, currency
		FROM jsonb_to_recordset($2::jsonb) AS r(rank int, sector_id text, name text,
			change_rate numeric, trading_amount numeric, market_cap numeric, currency text)`
)

type pgWriter struct {
	pool *pgxpool.Pool
}

func openWriter(ctx context.Context, dsn string) (*pgWriter, error) {
	config, err := dbconn.ParsePool(dsn, dbconn.AllowPlaintext)
	if err != nil {
		return nil, errors.New("invalid writer DSN")
	}
	pool, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		return nil, errors.New("invalid writer DSN")
	}
	checkCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if err := checkWriter(checkCtx, pool); err != nil {
		pool.Close()
		return nil, err
	}
	return &pgWriter{pool}, nil
}

func (w *pgWriter) close() { w.pool.Close() }

func checkWriter(ctx context.Context, pool *pgxpool.Pool) error {
	var member bool
	err := pool.QueryRow(ctx, `SELECT pg_has_role(current_user, $1::text, 'MEMBER')`, binancebars.WriterRole).Scan(&member)
	if err != nil || !member {
		return errors.New("writer DSN must connect as a member of at_marketdata_writer")
	}
	var schemaAccess bool
	err = pool.QueryRow(ctx, `SELECT has_schema_privilege('public', 'USAGE')`).Scan(&schemaAccess)
	if err != nil || !schemaAccess {
		return errors.New("writer needs USAGE on the public schema")
	}
	for _, name := range writerTables {
		var insert, mutate bool
		err := pool.QueryRow(ctx, `SELECT has_table_privilege($1::text, 'INSERT'),
			has_table_privilege($1::text, 'DELETE') OR has_table_privilege($1::text, 'TRUNCATE')
				OR has_any_column_privilege($1::text, 'UPDATE')`, name).Scan(&insert, &mutate)
		if err != nil || !insert || mutate {
			return fmt.Errorf("writer needs append-only access to %s", name)
		}
	}
	for _, name := range []string{writerTables[0], writerTables[2], writerTables[5]} {
		var readID bool
		err := pool.QueryRow(ctx, `SELECT has_column_privilege($1::text, 'id', 'SELECT')`, name).Scan(&readID)
		if err != nil || !readID {
			return fmt.Errorf("writer cannot read generated identity from %s", name)
		}
	}
	var readRanking bool
	err = pool.QueryRow(ctx, `SELECT has_column_privilege($1::text, 'market', 'SELECT')
		AND has_column_privilege($1::text, 'ranking_type', 'SELECT')
		AND has_column_privilege($1::text, 'duration', 'SELECT')
		AND has_column_privilege($1::text, 'content_sha256', 'SELECT')
		AND has_column_privilege($1::text, 'first_received_at', 'SELECT')`, writerTables[5]).Scan(&readRanking)
	if err != nil || !readRanking {
		return errors.New("writer cannot compare the latest sector ranking hash")
	}
	return nil
}

func (w *pgWriter) transact(ctx context.Context, fn func(context.Context, pgx.Tx) error) error {
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	return pgx.BeginTxFunc(ctx, w.pool, pgx.TxOptions{IsoLevel: pgx.ReadCommitted}, func(tx pgx.Tx) error { return fn(ctx, tx) })
}

func (w *pgWriter) investors(ctx context.Context, at time.Time, snapshots []investorSnapshot) error {
	return w.transact(ctx, func(ctx context.Context, tx pgx.Tx) error {
		for _, s := range snapshots {
			var id int64
			// The unique provider timestamp covers repeats and replays across
			// collector restarts while retaining the original receipt time.
			err := tx.QueryRow(ctx, investorSnapshotsInsertSQL,
				market, s.Investor, s.Side, s.RankedAt, at, s.Provisional, len(s.Rows), source).Scan(&id)
			if errors.Is(err, pgx.ErrNoRows) {
				continue
			}
			if err != nil {
				return err
			}
			if err := insertJSONRows(ctx, tx, id, s.Rows, investorRowsInsertSQL); err != nil {
				return err
			}
		}
		return nil
	})
}

func (w *pgWriter) tree(ctx context.Context, at time.Time, tree sectorTree) error {
	return w.transact(ctx, func(ctx context.Context, tx pgx.Tx) error {
		var id int64
		err := tx.QueryRow(ctx, sectorTreeVersionsInsertSQL, at, tree.Hash).Scan(&id)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		// A single statement supplies every parent and child to the self FK.
		err = insertJSONRows(ctx, tx, id, tree.Sectors, sectorsInsertSQL)
		if err != nil {
			return err
		}
		return insertJSONRows(ctx, tx, id, tree.Sectors, sectorMembersInsertSQL)
	})
}

func (w *pgWriter) rankings(ctx context.Context, at time.Time, s sectorRanking) error {
	hash, err := contentHash(s.Rows)
	if err != nil {
		return err
	}
	return w.transact(ctx, func(ctx context.Context, tx pgx.Tx) error {
		// Across concurrent collectors, compare against the committed latest
		// state and insert under the same per-series transaction lock.
		lockKey := "fillwire:toss-sector-rankings:" + market + ":" + s.Type + ":" + s.Duration
		if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtextextended($1, 0))`, lockKey); err != nil {
			return err
		}
		var latestHash string
		var latestAt time.Time
		err := tx.QueryRow(ctx, `SELECT content_sha256, first_received_at FROM public.toss_sector_ranking_snapshots
			WHERE market = $1 AND ranking_type = $2 AND duration = $3
			ORDER BY first_received_at DESC, id DESC LIMIT 1`, market, s.Type, s.Duration).Scan(&latestHash, &latestAt)
		switch {
		// A delayed transaction cannot make an older observation current.
		case err == nil && (latestHash == hash || at.Before(latestAt)):
			return nil
		case err != nil && !errors.Is(err, pgx.ErrNoRows):
			return err
		}
		var id int64
		err = tx.QueryRow(ctx, sectorRankingSnapshotsInsertSQL,
			market, s.Type, s.Duration, s.ProviderTime, s.ProviderTimeReason, at, hash, source).Scan(&id)
		if err != nil {
			return err
		}
		return insertJSONRows(ctx, tx, id, s.Rows, sectorRankingRowsInsertSQL)
	})
}

func insertJSONRows(ctx context.Context, tx pgx.Tx, id int64, rows any, sql string) error {
	raw, err := json.Marshal(rows)
	if err != nil {
		return err
	}
	_, err = tx.Exec(ctx, sql, id, raw)
	return err
}
