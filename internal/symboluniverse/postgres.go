package symboluniverse

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type PGStore struct {
	Pool *pgxpool.Pool
}

type tableSpec struct {
	table, key string
	fields     []string
	readOnly   []string
}

func tableFor(market Market) (tableSpec, error) {
	switch market {
	case KR:
		return tableSpec{
			table: "public.kr_symbol_universe", key: "symbol",
			fields: []string{"exchange", "name", "nxt_eligible", "is_active"},
		}, nil
	case US:
		return tableSpec{
			table: "public.us_symbol_universe", key: "symbol",
			fields:   []string{"exchange", "name_kr", "name_en", "is_active"},
			readOnly: []string{"is_common_stock"},
		}, nil
	case Upbit:
		return tableSpec{
			table: "public.upbit_symbol_universe", key: "market",
			fields: []string{"quote_currency", "base_currency", "korean_name", "english_name",
				"market_warning", "market_event", "market_event_observed_at", "is_active"},
		}, nil
	default:
		return tableSpec{}, errors.New("unknown symbol universe")
	}
}

func (t tableSpec) columns() string {
	return t.key + ", " + strings.Join(t.fields, ", ")
}

func (s PGStore) Refresh(ctx context.Context, market Market, prepare PrepareSnapshot) (Counts, error) {
	spec, err := tableFor(market)
	if err != nil {
		return Counts{}, err
	}
	conn, err := s.Pool.Acquire(ctx)
	if err != nil {
		return Counts{}, err
	}
	defer conn.Release()

	// Lock before fetching and before taking the serializable snapshot. Only
	// this market is excluded, and a busy caller retries with a fresh fetch.
	var locked bool
	if err := conn.QueryRow(ctx,
		"SELECT pg_try_advisory_lock(7719637, hashtext($1))", spec.table).Scan(&locked); err != nil {
		// A lost response may still mean the session acquired the lock.
		closeUniverseConnection(ctx, conn)
		return Counts{}, err
	}
	if !locked {
		return Counts{}, checkpointRetry("universe_refresh_busy")
	}
	defer func() {
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		var unlocked bool
		if err := conn.QueryRow(cleanup,
			"SELECT pg_advisory_unlock(7719637, hashtext($1))", spec.table).Scan(&unlocked); err != nil || !unlocked {
			closeUniverseConnection(ctx, conn)
		}
	}()
	snapshot, approvedDigest, err := prepare(ctx)
	if err != nil {
		return Counts{}, err
	}
	if len(snapshot) == 0 {
		return Counts{}, errors.New("cannot apply an empty universe")
	}

	tx, err := conn.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.Serializable})
	if err != nil {
		return Counts{}, err
	}
	defer tx.Rollback(ctx)

	existing, err := spec.load(ctx, tx)
	if err != nil {
		return Counts{}, err
	}
	approved, err := ValidateApprovedSnapshot(market, snapshot, existing, approvedDigest)
	if err != nil {
		return Counts{}, err
	}
	changes := Plan(snapshot, existing)
	if err := spec.write(ctx, tx, changes); err != nil {
		return Counts{}, err
	}
	if err := tx.Commit(ctx); err != nil {
		return Counts{}, err
	}
	counts := changes.Counts(len(snapshot))
	if approved {
		counts.ApprovedSnapshotSHA256 = approvedDigest
	}
	return counts, nil
}

func closeUniverseConnection(ctx context.Context, conn *pgxpool.Conn) {
	cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	_ = conn.Hijack().Close(cleanup)
}

func (t tableSpec) load(ctx context.Context, tx pgx.Tx) (map[string]Row, error) {
	columns := t.columns()
	if len(t.readOnly) != 0 {
		columns += ", " + strings.Join(t.readOnly, ", ")
	}
	rows, err := tx.Query(ctx, "SELECT row_to_json(current_row) FROM (SELECT "+columns+" FROM "+t.table+") current_row")
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	result := make(map[string]Row)
	for rows.Next() {
		var row Row
		if err := rows.Scan(&row); err != nil {
			return nil, err
		}
		result[row.key()] = row
	}
	return result, rows.Err()
}

func (t tableSpec) write(ctx context.Context, tx pgx.Tx, changes Changes) error {
	// Only the fixed table's writer columns appear in INSERT/UPDATE. Database
	// defaults own creation time. An update advances updated_at as AT did.
	input := "jsonb_populate_recordset(NULL::" + t.table + ", $1::jsonb)"
	assignments := make([]string, 0, len(t.fields))
	for _, field := range t.fields {
		assignments = append(assignments, field+" = incoming."+field)
	}
	join := " WHERE current_row." + t.key + " = incoming." + t.key
	for _, change := range []struct {
		rows []Row
		sql  string
	}{
		{changes.Insert, "INSERT INTO " + t.table + " (" + t.columns() + ") SELECT " + t.columns() + " FROM " + input},
		{changes.Update, "UPDATE " + t.table + " current_row SET " + strings.Join(assignments, ", ") +
			", updated_at = now() FROM " + input + " incoming" + join},
		{changes.Deactivate, "UPDATE " + t.table + " current_row SET is_active = false, updated_at = now() FROM " + input + " incoming" + join},
	} {
		if len(change.rows) == 0 {
			continue
		}
		raw, err := json.Marshal(change.rows)
		if err != nil {
			return err
		}
		tag, err := tx.Exec(ctx, change.sql, raw)
		if err != nil {
			return err
		}
		if tag.RowsAffected() != int64(len(change.rows)) {
			return fmt.Errorf("universe write affected %d rows, expected %d", tag.RowsAffected(), len(change.rows))
		}
	}
	return nil
}

type grantQuery interface {
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

// CheckPrivileges checks the scheduler login under its effective writer role.
// Column checks accept either column-level or table-level grants.
func (s PGStore) CheckPrivileges(ctx context.Context, market Market) error {
	return checkPrivileges(ctx, s.Pool, market)
}

func checkPrivileges(ctx context.Context, db grantQuery, market Market) error {
	spec, err := tableFor(market)
	if err != nil {
		return err
	}
	mutable := append([]string{}, spec.fields...)
	read := append(append([]string{spec.key}, mutable...), spec.readOnly...)
	insert := append([]string{spec.key}, mutable...)
	update := append(mutable, "updated_at")

	var missing []string
	err = db.QueryRow(ctx, `
WITH target AS (SELECT to_regclass($1) AS oid), required AS (
    SELECT 'SELECT' AS privilege, unnest($2::text[]) AS column_name
    UNION ALL SELECT 'INSERT', unnest($3::text[])
    UNION ALL SELECT 'UPDATE', unnest($4::text[])
)
SELECT CASE WHEN target.oid IS NULL THEN ARRAY['table missing']
       ELSE ARRAY(
           SELECT required.privilege || ' ' || required.column_name
           FROM required
           LEFT JOIN pg_attribute AS attr ON attr.attrelid = target.oid
             AND attr.attname = required.column_name AND NOT attr.attisdropped
           WHERE NOT coalesce(has_column_privilege(target.oid, attr.attnum, required.privilege), false)
           ORDER BY required.privilege, required.column_name
       ) END
FROM target`, spec.table, read, insert, update).Scan(&missing)
	if err != nil {
		return fmt.Errorf("%s: could not verify writer grants", spec.table)
	}
	if len(missing) > 0 {
		return fmt.Errorf("%s: missing writer privileges: %s", spec.table, strings.Join(missing, ", "))
	}
	return nil
}
