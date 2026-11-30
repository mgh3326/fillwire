package krauction

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/mgh3326/fillwire/internal/krcandles"
)

// PoolUniverse reads public.kr_symbol_universe through a krcandles pool,
// whose every connection runs as at_marketdata_writer.
type PoolUniverse struct{ Pool *krcandles.Pool }

// Lookup implements Universe.
func (u PoolUniverse) Lookup(ctx context.Context, prefixes []string) ([]UniverseRow, error) {
	if len(prefixes) == 0 {
		return nil, nil
	}
	rows, err := u.Pool.Raw().Query(ctx, UniverseSQL, prefixes)
	if err != nil {
		return nil, errors.New("krauction: universe read failed")
	}
	out, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (UniverseRow, error) {
		var r UniverseRow
		err := row.Scan(&r.Symbol, &r.Name, &r.NXTEligible)
		return r, err
	})
	if err != nil {
		return nil, errors.New("krauction: universe read failed")
	}
	return out, nil
}
