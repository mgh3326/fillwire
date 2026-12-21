package investorflow

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5/pgxpool"
)

const activeSymbolsSQL = `SELECT symbol FROM public.kr_symbol_universe WHERE is_active IS TRUE ORDER BY symbol`

const upsertSQL = `INSERT INTO public.investor_flow_snapshots
(market,symbol,snapshot_date,foreign_net,institution_net,individual_net,
 foreign_net_buy_rank,foreign_net_sell_rank,institution_net_buy_rank,institution_net_sell_rank,
 double_buy,double_sell,close,change_rate,volume,foreign_holding_shares,foreign_holding_rate,
 foreign_consecutive_buy_days,foreign_consecutive_sell_days,institution_consecutive_buy_days,
 institution_consecutive_sell_days,individual_consecutive_buy_days,individual_consecutive_sell_days,
 source,collected_at)
VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19,$20,$21,$22,$23,$24,$25)
ON CONFLICT ON CONSTRAINT uq_investor_flow_snapshots_market_symbol_date_source DO UPDATE SET
 foreign_net=COALESCE(EXCLUDED.foreign_net,public.investor_flow_snapshots.foreign_net),
 institution_net=COALESCE(EXCLUDED.institution_net,public.investor_flow_snapshots.institution_net),
 individual_net=COALESCE(EXCLUDED.individual_net,public.investor_flow_snapshots.individual_net),
 foreign_net_buy_rank=COALESCE(EXCLUDED.foreign_net_buy_rank,public.investor_flow_snapshots.foreign_net_buy_rank),
 foreign_net_sell_rank=COALESCE(EXCLUDED.foreign_net_sell_rank,public.investor_flow_snapshots.foreign_net_sell_rank),
 institution_net_buy_rank=COALESCE(EXCLUDED.institution_net_buy_rank,public.investor_flow_snapshots.institution_net_buy_rank),
 institution_net_sell_rank=COALESCE(EXCLUDED.institution_net_sell_rank,public.investor_flow_snapshots.institution_net_sell_rank),
 double_buy=EXCLUDED.double_buy,double_sell=EXCLUDED.double_sell,
 close=COALESCE(EXCLUDED.close,public.investor_flow_snapshots.close),
 change_rate=COALESCE(EXCLUDED.change_rate,public.investor_flow_snapshots.change_rate),
 volume=COALESCE(EXCLUDED.volume,public.investor_flow_snapshots.volume),
 foreign_holding_shares=COALESCE(EXCLUDED.foreign_holding_shares,public.investor_flow_snapshots.foreign_holding_shares),
 foreign_holding_rate=COALESCE(EXCLUDED.foreign_holding_rate,public.investor_flow_snapshots.foreign_holding_rate),
 foreign_consecutive_buy_days=COALESCE(EXCLUDED.foreign_consecutive_buy_days,public.investor_flow_snapshots.foreign_consecutive_buy_days),
 foreign_consecutive_sell_days=COALESCE(EXCLUDED.foreign_consecutive_sell_days,public.investor_flow_snapshots.foreign_consecutive_sell_days),
 institution_consecutive_buy_days=COALESCE(EXCLUDED.institution_consecutive_buy_days,public.investor_flow_snapshots.institution_consecutive_buy_days),
 institution_consecutive_sell_days=COALESCE(EXCLUDED.institution_consecutive_sell_days,public.investor_flow_snapshots.institution_consecutive_sell_days),
 individual_consecutive_buy_days=COALESCE(EXCLUDED.individual_consecutive_buy_days,public.investor_flow_snapshots.individual_consecutive_buy_days),
 individual_consecutive_sell_days=COALESCE(EXCLUDED.individual_consecutive_sell_days,public.investor_flow_snapshots.individual_consecutive_sell_days),
 collected_at=EXCLUDED.collected_at,updated_at=now()`

// PGStore uses only columns granted to at_marketdata_writer by AT hk 9645.
type PGStore struct{ pool *pgxpool.Pool }

func NewPGStore(pool *pgxpool.Pool) *PGStore { return &PGStore{pool: pool} }
func (s *PGStore) ActiveSymbols(ctx context.Context) ([]string, error) {
	if s == nil || s.pool == nil {
		return nil, errors.New("investorflow: database unavailable")
	}
	rows, err := s.pool.Query(ctx, activeSymbolsSQL)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var symbols []string
	for rows.Next() {
		var symbol string
		if err := rows.Scan(&symbol); err != nil {
			return nil, err
		}
		symbols = append(symbols, symbol)
	}
	return symbols, rows.Err()
}
func (s *PGStore) WriteRows(ctx context.Context, rows []Row) error {
	if s == nil || s.pool == nil {
		return errors.New("investorflow: database unavailable")
	}
	if len(rows) == 0 {
		return nil
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	for _, r := range rows {
		_, err = tx.Exec(ctx, upsertSQL, r.Market, r.Symbol, r.SnapshotDate, r.ForeignNet, r.InstitutionNet, r.IndividualNet, r.ForeignNetBuyRank, r.ForeignNetSellRank, r.InstitutionNetBuyRank, r.InstitutionNetSellRank, r.DoubleBuy, r.DoubleSell, r.Close, r.ChangeRate, r.Volume, r.ForeignHoldingShares, r.ForeignHoldingRate, r.ForeignConsecutiveBuyDays, r.ForeignConsecutiveSellDays, r.InstitutionConsecutiveBuyDays, r.InstitutionConsecutiveSellDays, r.IndividualConsecutiveBuyDays, r.IndividualConsecutiveSellDays, r.Source, r.CollectedAt)
		if err != nil {
			return err
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return err
	}
	return nil
}

