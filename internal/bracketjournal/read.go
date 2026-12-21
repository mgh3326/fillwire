package bracketjournal

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

// EventKind is a plan-level fact that belongs to no single order.
type EventKind string

const (
	// StopLatched starts the automatic stop. It survives a restart, so a bid
	// that recovers cannot cancel a stop that already began.
	StopLatched EventKind = "stop_latched"
	// StopManual records a stop condition seen while automatic stops are off.
	StopManual EventKind = "stop_triggered_manual"
	// The entry kinds end a plan version that never claimed an entry. They
	// are final: the version never enters afterwards.
	EntryCancelled  EventKind = "entry_cancelled"
	EntrySuperseded EventKind = "entry_superseded"
	EntryExpired    EventKind = "entry_expired"
)

var (
	ErrAccountMismatch = errors.New("이 실행 저널은 다른 모의계좌에 연결되어 있습니다")
	ErrAccountUnbound  = errors.New("클레임이 있는 실행 저널에 계좌 연결 기록이 없습니다")
)

// Conn is a connection that can both append to and read the journal.
type Conn interface {
	Execer
	Query(context.Context, string, ...any) (pgx.Rows, error)
}

// Journal is the runner's append and read access.
type Journal struct {
	*Store
	conn Conn
}

func NewJournal(conn Conn) *Journal {
	return &Journal{Store: NewStore(conn), conn: conn}
}

// ClaimRecord is one claim with its observations, oldest first.
type ClaimRecord struct {
	ID            uuid.UUID
	Key           ClaimKey
	ClientOrderID string
	Payload       json.RawMessage
	ClaimedAt     time.Time
	CancelTarget  uuid.UUID // uuid.Nil unless the leg is Cancel
	Outcomes      []Outcome
}

type EventRecord struct {
	Plan PlanKey
	Kind EventKind
}

// PlanRecord is a recorded version and the hash of its content.
type PlanRecord struct {
	Key    PlanKey
	SHA256 string
}

// Snapshot is the journal as committed at one read.
type Snapshot struct {
	Plans  []PlanRecord
	Claims []ClaimRecord
	Events []EventRecord
}

// RecordEvent keeps the first observation of a plan event. A repeat is a no-op.
func (s *Store) RecordEvent(ctx context.Context, plan PlanKey, kind EventKind, evidence json.RawMessage, at time.Time) error {
	_, err := s.db.Exec(ctx, `
INSERT INTO fillwire_exec.plan_events (plan_id, version, kind, evidence, observed_at)
VALUES ($1, $2, $3, $4::jsonb, $5)
ON CONFLICT (plan_id, version, kind) DO NOTHING`, plan.ID, plan.Version, string(kind), evidence, at)
	if err != nil {
		return fmt.Errorf("계획 이벤트 기록 실패: %w", err)
	}
	return nil
}

// Load reads every claim, observation and event.
func (j *Journal) Load(ctx context.Context) (Snapshot, error) {
	fail := func(err error) (Snapshot, error) {
		return Snapshot{}, fmt.Errorf("실행 저널 조회 실패: %w", err)
	}
	rows, err := j.conn.Query(ctx, `
SELECT claim_id::text, plan_id::text, version, leg, seq, client_order_id, payload::text, claimed_at,
       coalesce(cancel_target_claim_id::text, '')
FROM fillwire_exec.claims ORDER BY claimed_at, claim_id`)
	if err != nil {
		return fail(err)
	}
	claims, err := pgx.CollectRows(rows, scanClaim)
	if err != nil {
		return fail(err)
	}
	index := make(map[uuid.UUID]int, len(claims))
	for i, claim := range claims {
		index[claim.ID] = i
	}
	rows, err = j.conn.Query(ctx, `
SELECT claim_id::text, outcome, broker_order_id, filled_qty::text, avg_price::text, evidence::text, observed_at
FROM fillwire_exec.outcomes ORDER BY observed_at, observation_id`)
	if err != nil {
		return fail(err)
	}
	outcomes, err := pgx.CollectRows(rows, scanOutcome)
	if err != nil {
		return fail(err)
	}
	for _, outcome := range outcomes {
		i, ok := index[outcome.ClaimID]
		if !ok {
			return fail(fmt.Errorf("클레임 %s의 기록이 없습니다", outcome.ClaimID))
		}
		claims[i].Outcomes = append(claims[i].Outcomes, outcome)
	}
	rows, err = j.conn.Query(ctx, `SELECT plan_id::text, version, kind FROM fillwire_exec.plan_events`)
	if err != nil {
		return fail(err)
	}
	events, err := pgx.CollectRows(rows, scanEvent)
	if err != nil {
		return fail(err)
	}
	rows, err = j.conn.Query(ctx, `SELECT plan_id::text, version, sha256 FROM fillwire_exec.plans_seen`)
	if err != nil {
		return fail(err)
	}
	seen, err := pgx.CollectRows(rows, scanEvent)
	if err != nil {
		return fail(err)
	}
	out := Snapshot{Claims: claims, Events: events}
	for _, plan := range seen {
		out.Plans = append(out.Plans, PlanRecord{Key: plan.Plan, SHA256: string(plan.Kind)})
	}
	return out, nil
}

// BindAccount ties the journal to one broker account, given as a digest, and
// refuses any other. Only a journal without claims can be bound: the account
// of an existing claim is unknown.
func (j *Journal) BindAccount(ctx context.Context, digest string) error {
	if _, err := j.conn.Exec(ctx, `
INSERT INTO fillwire_exec.journal_account (account_sha256)
SELECT $1::text WHERE NOT EXISTS (SELECT 1 FROM fillwire_exec.claims)
ON CONFLICT DO NOTHING`, digest); err != nil {
		return fmt.Errorf("실행 저널 계좌 연결 실패: %w", err)
	}
	rows, err := j.conn.Query(ctx, `SELECT account_sha256 FROM fillwire_exec.journal_account`)
	if err != nil {
		return fmt.Errorf("실행 저널 계좌 조회 실패: %w", err)
	}
	bound, err := pgx.CollectRows(rows, pgx.RowTo[string])
	switch {
	case err != nil:
		return fmt.Errorf("실행 저널 계좌 조회 실패: %w", err)
	case len(bound) == 0:
		return ErrAccountUnbound
	case bound[0] != digest:
		return ErrAccountMismatch
	}
	return nil
}

func scanClaim(row pgx.CollectableRow) (ClaimRecord, error) {
	var c ClaimRecord
	var id, plan, leg, payload, target string
	if err := row.Scan(&id, &plan, &c.Key.Plan.Version, &leg, &c.Key.Sequence, &c.ClientOrderID,
		&payload, &c.ClaimedAt, &target); err != nil {
		return c, err
	}
	c.Key.Leg, c.Payload = Leg(leg), json.RawMessage(payload)
	var err error
	if c.ID, err = uuid.Parse(id); err != nil {
		return c, err
	}
	if c.Key.Plan.ID, err = uuid.Parse(plan); err != nil {
		return c, err
	}
	if target != "" {
		c.CancelTarget, err = uuid.Parse(target)
	}
	return c, err
}

func scanOutcome(row pgx.CollectableRow) (Outcome, error) {
	var o Outcome
	var id, kind, evidence string
	if err := row.Scan(&id, &kind, &o.BrokerOrderID, &o.FilledQty, &o.AvgPrice, &evidence, &o.ObservedAt); err != nil {
		return o, err
	}
	o.Kind, o.Evidence = OutcomeKind(kind), json.RawMessage(evidence)
	var err error
	o.ClaimID, err = uuid.Parse(id)
	return o, err
}

func scanEvent(row pgx.CollectableRow) (EventRecord, error) {
	var e EventRecord
	var plan, kind string
	if err := row.Scan(&plan, &e.Plan.Version, &kind); err != nil {
		return e, err
	}
	e.Kind = EventKind(kind)
	var err error
	e.Plan.ID, err = uuid.Parse(plan)
	return e, err
}
