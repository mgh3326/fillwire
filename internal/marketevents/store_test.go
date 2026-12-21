package marketevents

import (
	"context"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/mgh3326/fillwire/internal/krdisclosure"
)

type dartReplayTx struct {
	pgx.Tx
	prior  map[string]any
	raw    map[string]any
	update string
}

type dartReplayRows struct {
	pgx.Rows
	prior map[string]any
	read  bool
}

func (r *dartReplayRows) Next() bool {
	available := !r.read
	r.read = true
	return available
}

func (r *dartReplayRows) Scan(args ...any) error {
	*args[0].(*int64) = 1
	*args[1].(*map[string]any) = r.prior
	return nil
}

func (r *dartReplayRows) Close()     {}
func (r *dartReplayRows) Err() error { return nil }

func (tx *dartReplayTx) Query(context.Context, string, ...any) (pgx.Rows, error) {
	return &dartReplayRows{prior: tx.prior}, nil
}

func (tx *dartReplayTx) Exec(_ context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
	if strings.HasPrefix(sql, "UPDATE public.market_events") {
		tx.update = sql
		tx.raw = args[len(args)-1].(map[string]any)
	}
	return pgconn.NewCommandTag("UPDATE 1"), nil
}

func TestDARTPreservedDetailKeepsNewReceiptTime(t *testing.T) {
	prior := map[string]any{"rcept_dt": "20261124", "dart_reset_floor_basis": "stored"}
	tx := &dartReplayTx{prior: prior}
	timed := krdisclosure.Event{
		SourceEventID: "20261124000001", EventDate: "2026-11-24",
		RawPayload: map[string]any{"rcept_dt": "2026-11-24 09:15:00", "other": "incoming"},
	}
	if _, err := upsertDART(context.Background(), tx, Filing{Event: timed, PreserveDetail: true}); err != nil {
		t.Fatal(err)
	}
	if text(tx.raw, "rcept_dt") != "2026-11-24 09:15:00" || text(tx.raw, "dart_reset_floor_basis") != "stored" || tx.raw["other"] != nil || text(prior, "rcept_dt") != "20261124" {
		t.Fatalf("unexpected UPDATE receipt evidence: %+v", tx.raw)
	}
	if !strings.Contains(tx.update, "raw_payload_json=$17") {
		t.Fatal("UPDATE does not use merged receipt evidence")
	}
}
