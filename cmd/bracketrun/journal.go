package main

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/mgh3326/fillwire/internal/bracketexec"
	"github.com/mgh3326/fillwire/internal/bracketjournal"
	"github.com/mgh3326/fillwire/internal/bracketplan"
)

const (
	// journalTimeout covers one whole run, the wait for another one included.
	journalTimeout = 30 * time.Second
	// closeTimeout bounds rollback and close on a connection that may be dead.
	closeTimeout = 5 * time.Second
	// maxSourceSkew is how far Factortrail's clock may be from this host's.
	// Factortrail drops expired plans by its own clock, so beyond this a
	// missing plan does not prove a cancellation.
	maxSourceSkew = 2 * time.Minute
	// evaluationLock is held to the end of the transaction.
	evaluationLock int64 = 9561
)

// planList returns every approved plan or an error, never a part.
type planList func(context.Context) (bracketplan.Response, error)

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
	defer func() {
		// The caller's deadline may be gone; the lock must still be released.
		ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), closeTimeout)
		defer cancel()
		tx.Rollback(ctx)
	}()
	if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock($1)", evaluationLock); err != nil {
		return nil, nil, errors.New("실행 저널을 잠글 수 없습니다")
	}
	response, err := list(ctx)
	if err != nil {
		return nil, nil, err
	}
	at := now()
	readAt, err := time.Parse(time.RFC3339, response.ReadAt)
	if err != nil || at.Sub(readAt).Abs() > maxSourceSkew {
		return nil, nil, fmt.Errorf("Factortrail read_at %q과 이 호스트의 시각 %s이 %s 넘게 다릅니다. 저널에 기록하지 않습니다",
			response.ReadAt, at.UTC().Format(time.RFC3339), maxSourceSkew)
	}
	recorded, err := bracketjournal.Plans(ctx, tx)
	if err != nil {
		return nil, nil, err
	}
	decisions, ends := bracketexec.Evaluate(response.Plans, recorded, at)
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
	defer func() {
		ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), closeTimeout)
		defer cancel()
		db.Close(ctx)
	}()
	tx, err := db.Begin(ctx)
	if err != nil {
		return nil, nil, errors.New("실행 저널 트랜잭션을 시작할 수 없습니다")
	}
	// The server ends the transaction, and with it the lock, of a host that
	// disappeared.
	if _, err := tx.Exec(ctx, "SET LOCAL idle_in_transaction_session_timeout = '60s'"); err != nil {
		return nil, nil, errors.New("실행 저널 트랜잭션을 설정할 수 없습니다")
	}
	return evaluateRecorded(ctx, tx, list, now)
}
