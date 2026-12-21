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

var (
	ErrAccountMismatch = errors.New("이 실행 저널은 다른 모의계좌에 연결되어 있습니다")
	ErrAccountUnbound  = errors.New("클레임이 있는 실행 저널에 계좌 연결 기록이 없습니다")
)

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

type StopKind string

const (
	StopLatched StopKind = "stop_latched"
	StopManual  StopKind = "stop_manual"
)

// StopEvent records the quote and proven position that triggered a stop.
type StopEvent struct {
	Plan                     PlanKey
	Kind                     StopKind
	QuoteAt                  time.Time
	Bid, StopPrice, Position int64
}

type Snapshot struct {
	Claims []ClaimRecord
	Stops  []StopEvent
}

func (s *Store) RecordStop(ctx context.Context, e StopEvent) error {
	_, err := s.db.Exec(ctx, `
INSERT INTO fillwire_exec.stop_events (plan_id, version, kind, quote_at, bid, stop_price, position)
VALUES ($1, $2, $3, $4, $5, $6, $7)
ON CONFLICT (plan_id, version, kind) DO NOTHING`, e.Plan.ID, e.Plan.Version, string(e.Kind), e.QuoteAt, e.Bid, e.StopPrice, e.Position)
	if err != nil {
		return fmt.Errorf("손절 이벤트 기록 실패: %w", err)
	}
	return nil
}

// Load reads the execution journal. The sender holds its exclusive session lock.
func (j *Journal) Load(ctx context.Context) (Snapshot, error) {
	fail := func(err error) (Snapshot, error) {
		return Snapshot{}, fmt.Errorf("실행 저널 조회 실패: %w", err)
	}
	rows, err := j.conn.Query(ctx, `
SELECT claim_id::text, plan_id::text, version, leg, seq, client_order_id, payload::text, claimed_at,
       coalesce(cancel_target_claim_id::text, '')
FROM fillwire_exec.claims ORDER BY plan_id, version, CASE WHEN leg = 'entry' THEN 0 ELSE 1 END, leg, seq`)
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
FROM fillwire_exec.outcomes ORDER BY observation_id`)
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
	rows, err = j.conn.Query(ctx, `SELECT plan_id, version, kind FROM fillwire_exec.stop_events`)
	if err != nil {
		return fail(err)
	}
	stops, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (StopEvent, error) {
		var stop StopEvent
		err := row.Scan(&stop.Plan.ID, &stop.Plan.Version, &stop.Kind)
		return stop, err
	})
	if err != nil {
		return fail(err)
	}
	return Snapshot{Claims: claims, Stops: stops}, nil
}

// BindAccount ties the journal to one broker account, given as a digest, and
// refuses any other. Call inside the transaction that inserts the first
// claim, so the binding and its first order commit or roll back together.
func (j *Journal) BindAccount(ctx context.Context, digest string) error {
	if _, err := j.conn.Exec(ctx, `
INSERT INTO fillwire_exec.journal_account (account_sha256)
SELECT $1::text WHERE NOT EXISTS (SELECT 1 FROM fillwire_exec.claims)
ON CONFLICT DO NOTHING`, digest); err != nil {
		return fmt.Errorf("실행 저널 계좌 연결 실패: %w", err)
	}
	return j.CheckAccount(ctx, digest)
}

// CheckAccount permits an empty journal with no account binding. It never writes.
func (j *Journal) CheckAccount(ctx context.Context, digest string) error {
	rows, err := j.conn.Query(ctx, `
SELECT (SELECT account_sha256 FROM fillwire_exec.journal_account),
       EXISTS (SELECT 1 FROM fillwire_exec.claims)`)
	if err != nil {
		return fmt.Errorf("실행 저널 계좌 조회 실패: %w", err)
	}
	var bound *string
	var claimed bool
	_, err = pgx.CollectExactlyOneRow(rows, func(row pgx.CollectableRow) (struct{}, error) {
		return struct{}{}, row.Scan(&bound, &claimed)
	})
	switch {
	case err != nil:
		return fmt.Errorf("실행 저널 계좌 조회 실패: %w", err)
	case bound == nil && claimed:
		return ErrAccountUnbound
	case bound != nil && *bound != digest:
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

// MayClaim is called after taking the same transaction lock as dry-run
// evaluation. Entry also checks the recorded body, newer versions, older
// claims and the database clock immediately before inserting its claim.
func MayClaim(ctx context.Context, tx Conn, key ClaimKey, sha string, validUntil time.Time) (bool, error) {
	rows, err := tx.Query(ctx, `
SELECT NOT EXISTS (
    SELECT 1 FROM fillwire_exec.plan_events e WHERE e.plan_id = $1 AND e.version = $2
) AND ($3 <> 'entry' OR (
    EXISTS (SELECT 1 FROM fillwire_exec.plans_seen p
        WHERE p.plan_id = $1 AND p.version = $2 AND p.sha256 = $4
          AND $5::timestamptz > clock_timestamp() + interval '2 seconds')
    AND NOT EXISTS (SELECT 1 FROM fillwire_exec.plans_seen p WHERE p.plan_id = $1 AND p.version > $2)
    AND NOT EXISTS (SELECT 1 FROM fillwire_exec.claims c WHERE c.plan_id = $1)
))`, key.Plan.ID, key.Plan.Version, string(key.Leg), sha, validUntil)
	if err == nil {
		return pgx.CollectExactlyOneRow(rows, pgx.RowTo[bool])
	}
	return false, fmt.Errorf("계획 클레임 가능 여부 조회 실패: %w", err)
}
