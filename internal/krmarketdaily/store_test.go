package krmarketdaily

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

type breadthTx struct {
	pgx.Tx
	t    *testing.T
	key  string
	rows []Breadth
}

func (tx *breadthTx) Exec(_ context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
	tx.t.Helper()
	switch {
	case strings.Contains(sql, "pg_advisory_xact_lock"):
		tx.key = args[0].(string)
	case strings.HasPrefix(sql, "INSERT INTO public.kr_market_breadth "):
		var rows []Breadth
		if err := json.Unmarshal(args[0].([]byte), &rows); err != nil {
			tx.t.Fatal(err)
		}
		tx.rows = append(tx.rows, rows...)
	default:
		tx.t.Fatalf("unexpected SQL: %s", sql)
	}
	return pgconn.CommandTag{}, nil
}

type existsRow bool

func (r existsRow) Scan(dest ...any) error {
	*dest[0].(*bool) = bool(r)
	return nil
}

func (tx *breadthTx) QueryRow(_ context.Context, sql string, args ...any) pgx.Row {
	tx.t.Helper()
	from, to := args[3].(time.Time), args[4].(time.Time)
	if tx.key != "kr_market_breadth_slot:"+from.UTC().Format(time.RFC3339) {
		tx.t.Fatalf("slot lookup lacks its transaction lock: %s", tx.key)
	}
	if !strings.Contains(sql, "SELECT 1 FROM public.kr_market_breadth") ||
		!strings.Contains(sql, "market=$1 AND trade_date=$2::text::date AND source=$3") ||
		!strings.Contains(sql, "observed_at >= $4 AND observed_at < $5") ||
		to.Sub(from) != 15*time.Minute {
		tx.t.Fatalf("unexpected lookup: %s %v", sql, args)
	}
	for _, row := range tx.rows {
		if row.Market == args[0] && row.Day == args[1] && row.Source == args[2] &&
			!row.ObservedAt.Before(from) && row.ObservedAt.Before(to) {
			return existsRow(true)
		}
	}
	return existsRow(false)
}

func TestBreadthRetryPreservesFirstReceipt(t *testing.T) {
	slot := kstAt(t, "2026-12-21 18:30:00")
	first := slot.Add(time.Second)
	capture := Capture{Mode: Daily, Slot: slot, Day: "2026-12-21", Breadth: []Breadth{
		{Market: "KOSPI", Day: "2026-12-21", ObservedAt: first, Receipt: Receipt{Source: "naver", ReceivedAt: first}},
	}}
	tx := &breadthTx{t: t}
	if err := saveSlotBreadth(context.Background(), tx, capture); err != nil {
		t.Fatal(err)
	}
	// Model a new transaction after the first committed, with no scheduler
	// checkpoint and a new provider response timestamp.
	tx.key = ""
	capture.Breadth[0].ObservedAt = slot.Add(time.Minute)
	capture.Breadth[0].ReceivedAt = capture.Breadth[0].ObservedAt
	capture.Breadth = append(capture.Breadth, Breadth{Market: "KOSDAQ", Day: "2026-12-21", ObservedAt: first, Receipt: Receipt{Source: "naver", ReceivedAt: first}})
	if err := saveSlotBreadth(context.Background(), tx, capture); err != nil {
		t.Fatal(err)
	}
	if len(tx.rows) != 2 || tx.rows[0].Market != "KOSPI" || !tx.rows[0].ReceivedAt.Equal(first) || tx.rows[1].Market != "KOSDAQ" {
		t.Fatalf("retry must preserve KOSPI receipt and fill missing KOSDAQ: %+v", tx.rows)
	}
}
