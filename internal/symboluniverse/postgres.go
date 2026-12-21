package symboluniverse

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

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

func (s PGStore) Apply(ctx context.Context, market Market, snapshot map[string]Row) (Counts, error) {
	if len(snapshot) == 0 {
		return Counts{}, errors.New("cannot apply an empty universe")
	}
	spec, err := tableFor(market)
	if err != nil {
		return Counts{}, err
	}
	tx, err := s.Pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.Serializable})
	if err != nil {
		return Counts{}, err
	}
	defer tx.Rollback(ctx)

	existing, err := spec.load(ctx, tx)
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
	return changes.Counts(len(snapshot)), nil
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
