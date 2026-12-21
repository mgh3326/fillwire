// Package bracketjournal appends bracket execution evidence in fillwire_exec.
package bracketjournal

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgconn"
)

type Leg string

const (
	Entry  Leg = "entry"
	Target Leg = "target"
	Stop   Leg = "stop"
	Cancel Leg = "cancel"
)

type OutcomeKind string

const (
	Accepted  OutcomeKind = "accepted"
	Rejected  OutcomeKind = "rejected"
	Uncertain OutcomeKind = "uncertain"
	Filled    OutcomeKind = "filled"
	Partial   OutcomeKind = "partial"
	Cancelled OutcomeKind = "cancelled"
	Expired   OutcomeKind = "expired"
)

var (
	ErrDuplicateClaim  = errors.New("이 계획 버전, 주문 단계 및 순번의 클레임이 이미 있습니다")
	ErrIneligibleClaim = errors.New("계획 버전에 주문 클레임을 추가할 수 없습니다")
	ErrPlanSeen        = errors.New("이 계획 버전이 이미 기록되었습니다")
)

type Execer interface {
	Exec(context.Context, string, ...any) (pgconn.CommandTag, error)
}

type Store struct {
	db Execer
}

func NewStore(db Execer) *Store {
	return &Store{db: db}
}

type PlanKey struct {
	ID      uuid.UUID
	Version int64
}

type ClaimKey struct {
	Plan     PlanKey
	Leg      Leg
	Sequence int64
}

// ClientOrderID derives the journal correlation key from a canonical UUID,
// version, leg and sequence. It does not depend on clocks or process state.
func (k ClaimKey) ClientOrderID() string {
	raw := fmt.Sprintf("%s/%d/%s/%d", k.Plan.ID, k.Plan.Version, k.Leg, k.Sequence)
	digest := sha256.Sum256([]byte(raw))
	return hex.EncodeToString(digest[:])
}

type Claim struct {
	ID            uuid.UUID
	ClientOrderID string
}

type Outcome struct {
	ClaimID       uuid.UUID
	Kind          OutcomeKind
	BrokerOrderID *string
	FilledQty     *string
	AvgPrice      *string
	Evidence      json.RawMessage
	ObservedAt    time.Time
}

// RecordPlan records the initial observation of an armable plan version.
// A duplicate never overwrites its SHA or first-seen time.
func (s *Store) RecordPlan(ctx context.Context, key PlanKey, sha string, validUntil time.Time) error {
	tag, err := s.db.Exec(ctx, `
INSERT INTO fillwire_exec.plans_seen (plan_id, version, sha256, valid_until)
VALUES ($1, $2, $3, $4)
ON CONFLICT (plan_id, version) DO NOTHING`, key.ID, key.Version, sha, validUntil)
	if err != nil {
		return fmt.Errorf("계획 기록 실패: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return ErrPlanSeen
	}
	return nil
}

// InsertClaim must succeed and commit before the caller can send an order.
// A duplicate returns no usable claim. With a transaction-backed Store,
// committing that transaction is the caller's responsibility.
func (s *Store) InsertClaim(ctx context.Context, key ClaimKey, payload json.RawMessage) (Claim, error) {
	return s.insertClaim(ctx, key, payload, nil)
}

// InsertCancelClaim links the cancellation to the specific journal order.
func (s *Store) InsertCancelClaim(ctx context.Context, plan PlanKey, sequence int64, target uuid.UUID, payload json.RawMessage) (Claim, error) {
	return s.insertClaim(ctx, ClaimKey{Plan: plan, Leg: Cancel, Sequence: sequence}, payload, &target)
}

func (s *Store) insertClaim(ctx context.Context, key ClaimKey, payload json.RawMessage, target *uuid.UUID) (Claim, error) {
	id, err := uuid.NewRandom()
	if err != nil {
		return Claim{}, fmt.Errorf("클레임 ID 생성 실패: %w", err)
	}
	claim := Claim{ID: id, ClientOrderID: key.ClientOrderID()}
	tag, err := s.db.Exec(ctx, `
INSERT INTO fillwire_exec.claims (claim_id, plan_id, version, leg, seq, client_order_id, payload, cancel_target_claim_id)
VALUES ($1, $2, $3, $4, $5, $6, $7::jsonb, $8)
ON CONFLICT DO NOTHING`,
		claim.ID, key.Plan.ID, key.Plan.Version, string(key.Leg), key.Sequence, claim.ClientOrderID, payload, target)
	if err != nil {
		return Claim{}, fmt.Errorf("클레임 기록 실패: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return Claim{}, ErrDuplicateClaim
	}
	return claim, nil
}

// AppendOutcome records a new observation without rewriting earlier evidence.
// Fill quantities and average prices are exact decimal text sent as numeric.
func (s *Store) AppendOutcome(ctx context.Context, outcome Outcome) error {
	_, err := s.db.Exec(ctx, `
INSERT INTO fillwire_exec.outcomes (claim_id, outcome, broker_order_id, filled_qty, avg_price, evidence, observed_at)
VALUES ($1, $2, $3, $4::text::numeric, $5::text::numeric, $6::jsonb, $7)`,
		outcome.ClaimID, string(outcome.Kind), outcome.BrokerOrderID, outcome.FilledQty,
		outcome.AvgPrice, outcome.Evidence, outcome.ObservedAt)
	if err != nil {
		return fmt.Errorf("클레임 결과 기록 실패: %w", err)
	}
	return nil
}
