package bracketjournal

import (
	"context"
	"fmt"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

// EventKind is why a plan version that never claimed an entry ended. The
// version never enters afterwards.
type EventKind string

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
SELECT p.plan_id::text, p.version, p.sha256,
       EXISTS (SELECT 1 FROM fillwire_exec.claims c WHERE c.plan_id = p.plan_id AND c.version = p.version),
       EXISTS (SELECT 1 FROM fillwire_exec.plan_events e WHERE e.plan_id = p.plan_id AND e.version = p.version)
FROM fillwire_exec.plans_seen p ORDER BY p.plan_id, p.version`)
	if err != nil {
		return nil, fmt.Errorf("실행 저널 조회 실패: %w", err)
	}
	plans, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (PlanRecord, error) {
		var r PlanRecord
		var id string
		err := row.Scan(&id, &r.Key.Version, &r.SHA256, &r.Claimed, &r.Ended)
		if err == nil {
			r.Key.ID, err = uuid.Parse(id)
		}
		return r, err
	})
	if err != nil {
		return nil, fmt.Errorf("실행 저널 조회 실패: %w", err)
	}
	return plans, nil
}
