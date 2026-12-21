package krmarketdaily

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

const (
	baseTable       = "kr_market_investor_net"
	revisionTable   = "kr_market_investor_net_revisions"
	breadthTable    = "kr_market_breadth"
	depositTable    = "kr_market_deposit_credit"
	intradayTable   = "kr_market_investor_intraday"
	groupColumns    = "investor_code, investor_name, net_amount, buy_amount, sell_amount, buy_quantity, sell_quantity, amount_unit, quantity_unit"
	receiptColumns  = "source, first_received_at"
	investorColumns = "market, trade_date, " + groupColumns + ", " + receiptColumns
	revisionColumns = investorColumns + ", revision_seq, basis"
	breadthColumns  = "market, trade_date, session_label, observed_at, up_count, down_count, flat_count, total_count, fetched_count, complete, " + receiptColumns
	depositColumns  = "bizdate, customer_deposit, credit_loan, credit_loan_diff, beneficiary_certificate, amount_unit, " + receiptColumns
	intradayColumns = "venue, market, trade_date, provider_at, provider_time_raw, " + groupColumns + ", " + receiptColumns
)

type PGStore struct{ Pool *pgxpool.Pool }

// CheckWriter checks the column privileges supplied by the baseline AT grants.
func (s PGStore) CheckWriter(ctx context.Context) error {
	for _, table := range []struct{ name, insert, read string }{
		{breadthTable, breadthColumns, ""},
		{baseTable, investorColumns, "market, trade_date, investor_code, net_amount, buy_amount, sell_amount, buy_quantity, sell_quantity"},
		{depositTable, depositColumns, ""},
		{revisionTable, revisionColumns, "market, trade_date, investor_code, revision_seq, basis, net_amount, buy_amount, sell_amount, buy_quantity, sell_quantity"},
		{intradayTable, intradayColumns, ""},
	} {
		for _, privilege := range []struct{ kind, columns string }{{"INSERT", table.insert}, {"SELECT", table.read}} {
			if privilege.columns == "" {
				continue
			}
			permitted, err := s.hasColumns(ctx, table.name, privilege.kind, privilege.columns)
			if err != nil || !permitted {
				return fmt.Errorf("KR market daily: missing table or %s grant for public.%s", privilege.kind, table.name)
			}
		}
	}
	return nil
}

// HasBreadthSlotGrant reports the extra AT privilege required by daily writes.
// Confirmation and intraday writes only require CheckWriter's grants.
func (s PGStore) HasBreadthSlotGrant(ctx context.Context) (bool, error) {
	return s.hasColumns(ctx, breadthTable, "SELECT", "market, trade_date, observed_at, source")
}

// HasSlotBreadth reports whether every market has a breadth receipt inside the
// slot's recovery window, using the columns HasBreadthSlotGrant checks.
func (s PGStore) HasSlotBreadth(ctx context.Context, slot time.Time, day string) (bool, error) {
	slot = slot.UTC()
	var count int
	err := s.Pool.QueryRow(ctx, `
		SELECT count(DISTINCT market) FROM public.kr_market_breadth
		WHERE market = ANY($1) AND trade_date=$2::text::date AND source=$3
		  AND observed_at >= $4 AND observed_at < $5
	`, markets[:], day, sourceName, slot, slot.Add(dailyRecoveryWindow)).Scan(&count)
	return count == len(markets), err
}

func (s PGStore) hasColumns(ctx context.Context, table, privilege, columns string) (bool, error) {
	var permitted bool
	err := s.Pool.QueryRow(ctx, `
		SELECT COALESCE(bool_and(has_column_privilege(to_regclass($1), col, $2)), false)
		FROM unnest(string_to_array($3, ', ')) AS cols(col)
	`, "public."+table, privilege, columns).Scan(&permitted)
	return permitted, err
}

func (s PGStore) Save(ctx context.Context, capture Capture) error {
	err := pgx.BeginTxFunc(ctx, s.Pool, pgx.TxOptions{IsoLevel: pgx.ReadCommitted}, func(tx pgx.Tx) error {
		switch capture.Mode {
		case Daily:
			if err := saveSlotBreadth(ctx, tx, capture); err != nil {
				return err
			}
			if err := insertRows(ctx, tx, baseTable, investorColumns, capture.Investors); err != nil {
				return err
			}
			return insertRows(ctx, tx, depositTable, depositColumns, capture.Deposits)
		case Intraday:
			return insertRows(ctx, tx, intradayTable, intradayColumns, capture.Snapshots)
		case Confirm:
			for _, market := range capture.Confirmations {
				if len(market.Observed) > 0 {
					if err := appendRevisions(ctx, tx, market, capture.Day); err != nil {
						return err
					}
				}
			}
			return nil
		default:
			return errors.New("invalid KR market daily mode")
		}
	})
	if err != nil {
		return fmt.Errorf("save KR market daily: %w", err)
	}
	return nil
}

func saveSlotBreadth(ctx context.Context, tx pgx.Tx, capture Capture) error {
	if len(capture.Breadth) == 0 {
		return nil
	}
	slot := capture.Slot.UTC()
	end := slot.Add(dailyRecoveryWindow)
	// The committed breadth rows are the receipt for this slot. The lock
	// orders read and insert across writers even if the checkpoint is lost.
	key := "kr_market_breadth_slot:" + slot.Format(time.RFC3339)
	if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))", key); err != nil {
		return err
	}
	var pending []Breadth
	for _, row := range capture.Breadth {
		if row.ObservedAt.Before(slot) || !row.ObservedAt.Before(end) {
			return errors.New("breadth observation outside scheduled slot")
		}
		var exists bool
		err := tx.QueryRow(ctx, `SELECT EXISTS (
			SELECT 1 FROM public.kr_market_breadth
			WHERE market=$1 AND trade_date=$2::text::date AND source=$3
			  AND observed_at >= $4 AND observed_at < $5
		)`, row.Market, row.Day, row.Source, slot, end).Scan(&exists)
		if err != nil {
			return err
		}
		if !exists {
			pending = append(pending, row)
		}
	}
	return insertRows(ctx, tx, breadthTable, breadthColumns, pending)
}

func insertRows[T any](ctx context.Context, tx pgx.Tx, table, columns string, rows []T) error {
	// Populate only the columns granted by AT. An untargeted DO NOTHING
	// also works for tables where the writer has INSERT but no SELECT.
	query := "INSERT INTO public." + table + " (" + columns + ") SELECT " + columns +
		" FROM jsonb_populate_recordset(NULL::public." + table + ", $1::jsonb) ON CONFLICT DO NOTHING"
	const chunk = 1000
	for first := 0; first < len(rows); first += chunk {
		data, err := json.Marshal(rows[first:min(first+chunk, len(rows))])
		if err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, query, data); err != nil {
			return fmt.Errorf("insert %s: %w", table, err)
		}
	}
	return nil
}

type Revision struct {
	Investor
	Seq   int    `json:"revision_seq"`
	Basis string `json:"basis"`
}
type knownValue struct {
	values    [5]string
	seq       int
	confirmed bool
}

func planRevisions(known map[string]knownValue, observation Confirmation) []Revision {
	var planned []Revision
	confirmed := observation.Basis == "confirmed"
	for _, row := range observation.Observed {
		previous, exists := known[row.Code]
		if exists && ((previous.confirmed && !confirmed) ||
			(sameValues(previous.values, row.values()) && (!confirmed || previous.confirmed))) {
			continue
		}
		planned = append(planned, Revision{Investor: row, Seq: previous.seq + 1, Basis: observation.Basis})
	}
	return planned
}

func appendRevisions(ctx context.Context, tx pgx.Tx, observation Confirmation, day string) error {
	key := "kr_market_investor_revision:" + observation.Market + ":" + day
	if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))", key); err != nil {
		return err
	}
	// Numeric text preserves exact values and coerces historical NULL to a
	// sentinel which cannot equal a valid provider decimal.
	const numbers = "net_amount::text, buy_amount::text, sell_amount::text, buy_quantity::text, sell_quantity::text"
	query := "SELECT investor_code, " + numbers + ", 0 AS revision_seq, false AS confirmed FROM public." + baseTable +
		" WHERE market=$1 AND trade_date=$2::text::date UNION ALL SELECT investor_code, " + numbers +
		", revision_seq, basis='confirmed' FROM public." + revisionTable +
		" WHERE market=$1 AND trade_date=$2::text::date ORDER BY revision_seq"
	rows, err := tx.Query(ctx, query, observation.Market, day)
	if err != nil {
		return err
	}
	defer rows.Close()
	known := map[string]knownValue{}
	for rows.Next() {
		var code string
		var values [5]*string
		var latest knownValue
		if err := rows.Scan(&code, &values[0], &values[1], &values[2], &values[3], &values[4], &latest.seq, &latest.confirmed); err != nil {
			return err
		}
		for i, v := range values {
			if v != nil {
				latest.values[i] = strings.TrimSpace(*v)
			}
		}
		latest.confirmed = latest.confirmed || known[code].confirmed
		known[code] = latest
	}
	if err := rows.Err(); err != nil {
		return err
	}
	return insertRows(ctx, tx, revisionTable, revisionColumns, planRevisions(known, observation))
}
