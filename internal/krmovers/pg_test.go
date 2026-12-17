package krmovers

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

type recordedExec struct {
	sql  string
	args []any
}

type fakeDB struct {
	tx *fakeTx
}

func (db *fakeDB) Begin(context.Context) (pgx.Tx, error) { return db.tx, nil }

type fakeTx struct {
	pgx.Tx
	execs      []recordedExec
	committed  bool
	rolledBack bool
	failRows   bool
	runExists  bool
	rollback   func(context.Context) error
}

func (tx *fakeTx) Exec(_ context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
	tx.execs = append(tx.execs, recordedExec{sql: sql, args: append([]any(nil), args...)})
	if strings.Contains(sql, "invest_momentum_event_runs") {
		if tx.runExists {
			return pgconn.NewCommandTag("INSERT 0 0"), nil
		}
		return pgconn.NewCommandTag("INSERT 0 1"), nil
	}
	if tx.failRows {
		return pgconn.CommandTag{}, errors.New("secret database detail")
	}
	return pgconn.NewCommandTag("INSERT 0 2"), nil
}

func (tx *fakeTx) Commit(context.Context) error { tx.committed = true; return nil }
func (tx *fakeTx) Rollback(ctx context.Context) error {
	if tx.rollback != nil {
		if err := tx.rollback(ctx); err != nil {
			return err
		}
	}
	if !tx.committed {
		tx.rolledBack = true
	}
	return nil
}

func moverSurfaceRows(count int) SurfaceReport {
	price := "78500"
	rows := make([]Row, 0, count)
	for i := 0; i < count; i++ {
		received := time.Date(2026, 11, 24, 1, 0, 1, 0, time.UTC)
		rows = append(rows, Row{
			SnapshotAt: time.Date(2026, 11, 24, 1, 0, 0, 0, time.UTC), TradingDate: "2026-11-24",
			Source: NaverSource, Surface: "domestic_market_stock_default", Market: "kr",
			TradeType: "KRX", MarketType: "ALL", OrderType: "up", Rank: i + 1,
			Symbol: "005930", Price: &price, FirstReceivedAt: &received,
		})
	}
	return SurfaceReport{Surface: "stock:KRX:ALL:up", Status: StatusOK, RowCount: count, Rows: rows}
}

func TestWriteSurfaceUsesOneTransactionAndOneBatchedRowInsert(t *testing.T) {
	tx := &fakeTx{}
	store := NewStore(&fakeDB{tx: tx})
	surface := moverSurfaceRows(50)
	inserted, already, err := store.WriteSurface(context.Background(), uuid.MustParse("138f9937-f3e8-5a14-ad10-1d3d0e93777e"), surface.Rows[0].SnapshotAt, "2026-11-24", surface)
	if err != nil || already || inserted != 2 || !tx.committed || tx.rolledBack {
		t.Fatalf("inserted=%d already=%v err=%v commit=%v rollback=%v", inserted, already, err, tx.committed, tx.rolledBack)
	}
	if len(tx.execs) != 2 {
		t.Fatalf("exec count = %d, want status + one batched row insert", len(tx.execs))
	}
	if !strings.Contains(tx.execs[0].sql, "invest_momentum_event_runs") || !strings.Contains(tx.execs[0].sql, "ON CONFLICT ON CONSTRAINT uq_invest_momentum_event_runs_run_surface DO NOTHING") {
		t.Fatalf("status SQL = %s", tx.execs[0].sql)
	}
	if !strings.Contains(tx.execs[1].sql, "ON CONFLICT ON CONSTRAINT uq_invest_momentum_event_snapshots_surface_params_symbol_at DO NOTHING") {
		t.Fatalf("rows SQL lacks conflict target: %s", tx.execs[1].sql)
	}
	if strings.Count(tx.execs[1].sql, "), (") != 49 {
		t.Fatalf("batched insert does not carry 50 tuples: %s", tx.execs[1].sql[:200])
	}
	for _, cast := range []string{"$1::timestamptz", "$2::date", "$12::numeric", "$15::bigint", "$20::jsonb", "$21::jsonb"} {
		if !strings.Contains(tx.execs[1].sql, cast) {
			t.Errorf("rows SQL lacks explicit cast %s", cast)
		}
	}
	if len(tx.execs[1].args) != 50*21 {
		t.Fatalf("row args = %d, want %d", len(tx.execs[1].args), 50*21)
	}
	if tx.execs[1].args[3] != "domestic_market_stock_default" || tx.execs[1].args[20] != nil {
		t.Fatalf("surface/raw payload args = %#v/%#v", tx.execs[1].args[3], tx.execs[1].args[20])
	}
}

func TestWriteSurfaceAlreadyRecordedRollsBackBeforeRows(t *testing.T) {
	tx := &fakeTx{runExists: true}
	inserted, already, err := NewStore(&fakeDB{tx: tx}).WriteSurface(context.Background(), uuid.New(), time.Now().UTC(), "2026-11-24", moverSurfaceRows(2))
	if err != nil || !already || inserted != 0 || tx.committed || !tx.rolledBack || len(tx.execs) != 1 {
		t.Fatalf("inserted=%d already=%v err=%v tx=%+v execs=%d", inserted, already, err, tx, len(tx.execs))
	}
}

func TestWriteSurfaceRowFailureRollsBackStatusToo(t *testing.T) {
	tx := &fakeTx{failRows: true}
	inserted, already, err := NewStore(&fakeDB{tx: tx}).WriteSurface(context.Background(), uuid.New(), time.Now().UTC(), "2026-11-24", moverSurfaceRows(2))
	if err == nil || already || inserted != 0 || tx.committed || !tx.rolledBack {
		t.Fatalf("inserted=%d already=%v err=%v tx=%+v", inserted, already, err, tx)
	}
	if strings.Contains(err.Error(), "secret database detail") == false {
		t.Fatalf("test setup error missing: %v", err)
	}
}

func TestInsertRowsSQLShapeIsStable(t *testing.T) {
	sql := InsertRowsSQL(1)
	for _, column := range []string{"snapshot_at", "first_received_at", "field_reasons", "raw_payload"} {
		if !strings.Contains(sql, column) {
			t.Errorf("SQL lacks %s", column)
		}
	}
	if strings.Contains(sql, "updated_at") || strings.Contains(sql, "collected_at") {
		t.Fatalf("SQL touches server-owned timestamps: %s", sql)
	}
}

func TestWriteSurfaceRollbackUsesBoundedCleanupContext(t *testing.T) {
	called := false
	tx := &fakeTx{runExists: true, rollback: func(ctx context.Context) error {
		called = true
		if _, ok := ctx.Deadline(); !ok {
			t.Error("rollback context has no deadline")
		}
		if ctx.Err() != nil {
			t.Errorf("rollback context is already canceled: %v", ctx.Err())
		}
		return nil
	}}
	parent, cancel := context.WithCancel(context.Background())
	cancel()
	_, already, err := NewStore(&fakeDB{tx: tx}).WriteSurface(parent, uuid.New(), time.Now().UTC(), "2026-11-24", moverSurfaceRows(1))
	if err != nil || !already || !called {
		t.Fatalf("already=%v err=%v called=%v", already, err, called)
	}
}
