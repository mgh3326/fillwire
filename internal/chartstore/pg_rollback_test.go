package chartstore

import (
	"context"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/mgh3326/fillwire/internal/chartapi"
)

// rollbackTx records the context its Rollback runs under, what that context
// says about its deadline and cancellation, and, when block is set, holds the
// Rollback until the context ends (a stalled database).
type rollbackTx struct {
	*fakeTx
	t           *testing.T
	block       bool
	deadline    time.Time
	hasDeadline bool
	ctxErr      error
}

func (tx *rollbackTx) Rollback(ctx context.Context) error {
	tx.deadline, tx.hasDeadline = ctx.Deadline()
	tx.ctxErr = ctx.Err()
	if tx.block {
		select {
		case <-ctx.Done():
		case <-time.After(5 * time.Second):
			tx.t.Errorf("rollback still blocked after 5s: its context has no limit")
		}
	}
	return nil
}

// rollbackDB begins rollbackTx values and keeps the last one for inspection.
type rollbackDB struct {
	*fakeDB
	block bool
	tx    *rollbackTx
}

func (d *rollbackDB) BeginTx(_ context.Context, opts pgx.TxOptions) (pgx.Tx, error) {
	d.txs = append(d.txs, opts)
	d.tx = &rollbackTx{fakeTx: &fakeTx{db: d.fakeDB, version: d.version}, t: d.t, block: d.block}
	return d.tx, nil
}

// minuteReadDB answers a 1m read with two bars and one certified no-trade
// range, the shape the walk test uses.
func minuteReadDB(t *testing.T) *fakeDB {
	db := &fakeDB{t: t}
	db.on("FROM public.crypto_candles_1m", func([]any, int) ([][]any, error) {
		return [][]any{
			{t0, "1", "2", "0.5", "1.5", "10", "15", "upbit_rest_1m", t0.Add(time.Second), true},
			{t0.Add(time.Minute), "1", "1", "1", "1", "0", nil, "upbit_ws_1m", nil, false},
		}, nil
	})
	db.on("upbit_minute_collection_coverage", func([]any, int) ([][]any, error) {
		return [][]any{{t0.Add(2 * time.Minute), t0.Add(5 * time.Minute)}}, nil
	})
	return db
}

var minuteRange = chartapi.Range{From: t0, Until: t0.Add(10 * time.Minute)}

// The rollback of a request that is already cancelled still runs under a
// context that is not cancelled, with a deadline at most 2 seconds away.
func TestRollbackIsBoundedAndNotCancelledWithTheRequest(t *testing.T) {
	db := &rollbackDB{fakeDB: minuteReadDB(t)}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := NewPG(db, nil).Read(ctx, minuteSeries, minuteRange); err != nil {
		t.Fatal(err)
	}
	if db.tx == nil {
		t.Fatal("no transaction began")
	}
	if !db.tx.hasDeadline || db.tx.deadline.After(time.Now().Add(2*time.Second)) {
		t.Fatalf("rollback deadline = %v (set %v); want one at most 2s away", db.tx.deadline, db.tx.hasDeadline)
	}
	if db.tx.ctxErr != nil {
		t.Fatalf("rollback context already ended when the rollback began: %v", db.tx.ctxErr)
	}
}

// A rollback that never returns on its own is cut off by its limit, and the
// read still returns the bars and no-trade ranges it already decided.
func TestBlockedRollbackStillReturnsTheReadBars(t *testing.T) {
	prev := rollbackLimit
	rollbackLimit = 20 * time.Millisecond
	t.Cleanup(func() { rollbackLimit = prev })

	db := &rollbackDB{fakeDB: minuteReadDB(t), block: true}
	start := time.Now()
	got, err := NewPG(db, nil).Read(context.Background(), minuteSeries, minuteRange)
	if err != nil {
		t.Fatal(err)
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("read took %v behind a blocked rollback; want it bounded by the limit", elapsed)
	}
	if len(got.Bars) != 2 || got.Bars[0].Value != "15" || len(got.NoTrade) != 1 {
		t.Fatalf("read = %+v; want the bars and the no-trade range already read", got)
	}
}
