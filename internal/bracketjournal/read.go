package bracketjournal

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

// EventKind is why a plan version that never claimed an entry ended. The
// version never enters afterwards.
type EventKind string

// EvaluationLock serializes execution claims with plan-end evaluation.
const EvaluationLock int64 = 9561

const (
	EntryCancelled  EventKind = "entry_cancelled"
	EntrySuperseded EventKind = "entry_superseded"
	EntryExpired    EventKind = "entry_expired"
)

// Conn is a connection that can both append to and read the journal.
type Conn interface {
	Execer
	Query(context.Context, string, ...any) (pgx.Rows, error)
}

// PlanRecord is a recorded plan version. Claimed means an order claim exists;
// Ended means the version ended without one.
type PlanRecord struct {
	Key            PlanKey
	SHA256         string
	Claimed, Ended bool
	ValidUntil     time.Time // zero when the row has none
}

// LimitTransaction makes the server end this transaction, and release its
// locks, when the client is gone: while it waits for a statement, while one
// runs, and while a result cannot be delivered.
func LimitTransaction(ctx context.Context, db Execer) error {
	if _, err := db.Exec(ctx, `
SELECT set_config('idle_in_transaction_session_timeout', '60s', true),
       set_config('statement_timeout', '30s', true),
       set_config('tcp_user_timeout', '30s', true)`); err != nil {
		return fmt.Errorf("실행 저널 트랜잭션 제한 설정 실패: %w", err)
	}
	return nil
}

// RecordEvent keeps the first observation of a plan's end. A repeat is a no-op.
func (s *Store) RecordEvent(ctx context.Context, plan PlanKey, kind EventKind) error {
	if _, err := s.db.Exec(ctx, `
INSERT INTO fillwire_exec.plan_events (plan_id, version, kind)
VALUES ($1, $2, $3)
ON CONFLICT (plan_id, version) DO NOTHING`, plan.ID, plan.Version, string(kind)); err != nil {
		return fmt.Errorf("계획 이벤트 기록 실패: %w", err)
	}
	return nil
}

// Plans reads every recorded plan version.
func Plans(ctx context.Context, conn Conn) ([]PlanRecord, error) {
	rows, err := conn.Query(ctx, `
SELECT p.plan_id::text, p.version, p.sha256, p.valid_until,
       EXISTS (SELECT 1 FROM fillwire_exec.claims c WHERE c.plan_id = p.plan_id AND c.version = p.version),
       EXISTS (SELECT 1 FROM fillwire_exec.plan_events e WHERE e.plan_id = p.plan_id AND e.version = p.version)
FROM fillwire_exec.plans_seen p ORDER BY p.plan_id, p.version`)
	if err != nil {
		return nil, fmt.Errorf("실행 저널 조회 실패: %w", err)
	}
	plans, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (PlanRecord, error) {
		var r PlanRecord
		var id string
		var until *time.Time
		err := row.Scan(&id, &r.Key.Version, &r.SHA256, &until, &r.Claimed, &r.Ended)
		if err == nil {
			r.Key.ID, err = uuid.Parse(id)
		}
		if until != nil {
			r.ValidUntil = until.UTC()
		}
		return r, err
	})
	if err != nil {
		return nil, fmt.Errorf("실행 저널 조회 실패: %w", err)
	}
	return plans, nil
}
