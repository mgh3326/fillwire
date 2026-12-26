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
	"github.com/mgh3326/fillwire/internal/dbconn"
	"github.com/mgh3326/fillwire/internal/marketminute"
)

const (
	// journalTimeout covers one whole run, the wait for another one included.
	journalTimeout = 30 * time.Second
	// closeTimeout bounds rollback and close on a connection that may be dead.
	closeTimeout = 5 * time.Second
	// evaluationLock is held to the end of the transaction.
	evaluationLock = bracketjournal.EvaluationLock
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
	defer rollbackJournal(ctx, tx)
	if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock($1)", evaluationLock); err != nil {
		return nil, nil, errors.New("실행 저널을 잠글 수 없습니다")
	}
	response, err := list(ctx)
	if err != nil {
		return nil, nil, err
	}
	at := now()
	if err := validatePageTimes(response, at); err != nil {
		return nil, nil, err
	}
	recorded, err := bracketjournal.Plans(ctx, tx)
	if err != nil {
		return nil, nil, err
	}
	decisions, ends := bracketexec.Evaluate(response.Plans, recorded, at)
	store := bracketjournal.NewStore(tx)
	for _, d := range decisions {
		if d.Refusal != nil || d.Claimed {
			continue
		}
		if err := store.RecordPlan(ctx, d.Plan.Key, d.SHA256, d.Plan.ValidUntil); err != nil && !errors.Is(err, bracketjournal.ErrPlanSeen) {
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

func journalPlans(ctx context.Context, dsn string, list planList, read quoteReader,
	calendar *marketminute.Calendar, now func() time.Time) ([]bracketexec.Decision, []bracketexec.End, []bracketjournal.Preview, error) {
	journalCtx, cancel := context.WithTimeout(ctx, journalTimeout)
	defer cancel()
	db, err := openJournal(journalCtx, dsn)
	if err != nil {
		return nil, nil, nil, err
	}
	defer closeJournal(ctx, db)
	tx, err := beginJournal(journalCtx, db)
	if err != nil {
		return nil, nil, nil, err
	}
	decisions, ends, err := evaluateRecorded(journalCtx, tx, list, now)
	cancel()
	if err != nil {
		return nil, nil, nil, err
	}
	previews, err := previewPlans(ctx, decisions, read, calendar, now)
	if err != nil {
		return nil, nil, nil, err
	}
	writeCtx, cancelWrite := context.WithTimeout(ctx, journalTimeout)
	defer cancelWrite()
	if err := bracketjournal.NewStore(db).RecordPreviews(writeCtx, previews); err != nil {
		return nil, nil, nil, err
	}
	return decisions, ends, previews, nil
}

func openJournal(ctx context.Context, dsn string) (*pgx.Conn, error) {
	config, err := dbconn.ParseConn(dsn, dbconn.AllowPlaintext)
	if err != nil {
		return nil, errors.New("실행 저널 DSN이 없거나 올바르지 않습니다")
	}
	config.RuntimeParams["application_name"] = "fillwire-bracketrun"
	db, err := pgx.ConnectConfig(ctx, config)
	if err != nil {
		return nil, errors.New("실행 저널 DB에 연결할 수 없습니다")
	}
	return db, nil
}

func beginJournal(ctx context.Context, db *pgx.Conn) (pgx.Tx, error) {
	tx, err := db.Begin(ctx)
	if err != nil {
		return nil, errors.New("실행 저널 트랜잭션을 시작할 수 없습니다")
	}
	if err := bracketjournal.LimitTransaction(ctx, tx); err != nil {
		rollbackJournal(ctx, tx)
		return nil, err
	}
	return tx, nil
}

func rollbackJournal(ctx context.Context, tx journalTx) {
	cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), closeTimeout)
	defer cancel()
	tx.Rollback(cleanup)
}

func closeJournal(ctx context.Context, conn *pgx.Conn) {
	cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), closeTimeout)
	defer cancel()
	conn.Close(cleanup)
}

func validatePageTimes(response bracketplan.Response, at time.Time) error {
	// Each page is filtered by the clock that served it.
	if len(response.PageReadAts) == 0 {
		return errors.New("Factortrail 응답에 read_at이 없습니다")
	}
	for _, raw := range response.PageReadAts {
		readAt, err := time.Parse(time.RFC3339, raw)
		if err != nil || at.Sub(readAt).Abs() > bracketexec.MaxClockSkew {
			return fmt.Errorf("Factortrail read_at %q과 이 호스트의 시각 %s이 %s 넘게 다릅니다. 저널에 기록하지 않습니다",
				raw, at.UTC().Format(time.RFC3339), bracketexec.MaxClockSkew)
		}
	}
	return nil
}
