package main

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/mgh3326/fillwire/internal/bracketexec"
	"github.com/mgh3326/fillwire/internal/bracketjournal"
	"github.com/mgh3326/fillwire/internal/bracketplan"
)

const (
	// journalTimeout covers one whole run, the wait for another one included.
	journalTimeout = 30 * time.Second
	// evaluationLock is held to the end of the transaction.
	evaluationLock int64 = 9561
)

// planList returns every approved plan or an error, never a part.
type planList func(context.Context) ([]bracketplan.Plan, error)

// journalTx is one journal transaction. Rollback after Commit does nothing.
type journalTx interface {
	bracketjournal.Conn
	Commit(context.Context) error
	Rollback(context.Context) error
}

// evaluateRecorded judges the approved list against the journal and records
// what is new: plans that may wait for an entry, and recorded plans that ended
// without one. It never writes an order claim, which a sender would have to
// read as an order that may exist.
//
// The lock comes before the list. Otherwise a slower run could hold an older
// list and record a version that another run just added as cancelled.
func evaluateRecorded(ctx context.Context, tx journalTx, list planList, now func() time.Time) ([]bracketexec.Decision, []bracketexec.End, error) {
	defer tx.Rollback(context.WithoutCancel(ctx))
	if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock($1)", evaluationLock); err != nil {
		return nil, nil, errors.New("실행 저널을 잠글 수 없습니다")
	}
	plans, err := list(ctx)
	if err != nil {
		return nil, nil, err
	}
	recorded, err := bracketjournal.Plans(ctx, tx)
	if err != nil {
		return nil, nil, err
	}
	decisions, ends := bracketexec.Evaluate(plans, recorded, now())
	store := bracketjournal.NewStore(tx)
	for _, d := range decisions {
		if d.Refusal != nil {
			continue
		}
		if err := store.RecordPlan(ctx, d.Plan.Key, d.SHA256); err != nil && !errors.Is(err, bracketjournal.ErrPlanSeen) {
			return nil, nil, err
		}
	}
	for _, end := range ends {
		if err := store.RecordEvent(ctx, end.Plan, end.Kind); err != nil {
			return nil, nil, err
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, nil, errors.New("실행 저널 커밋에 실패했습니다")
	}
	return decisions, ends, nil
}

func journalPlans(ctx context.Context, dsn string, list planList, now func() time.Time) ([]bracketexec.Decision, []bracketexec.End, error) {
	ctx, cancel := context.WithTimeout(ctx, journalTimeout)
	defer cancel()
	config, err := pgx.ParseConfig(dsn)
	if err != nil || dsn == "" {
		return nil, nil, errors.New("실행 저널 DSN이 없거나 올바르지 않습니다")
	}
	config.RuntimeParams["application_name"] = "fillwire-bracketrun"
	db, err := pgx.ConnectConfig(ctx, config)
	if err != nil {
		return nil, nil, errors.New("실행 저널 DB에 연결할 수 없습니다")
	}
	defer db.Close(context.WithoutCancel(ctx))
	tx, err := db.Begin(ctx)
	if err != nil {
		return nil, nil, errors.New("실행 저널 트랜잭션을 시작할 수 없습니다")
	}
	return evaluateRecorded(ctx, tx, list, now)
}
