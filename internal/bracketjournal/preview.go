package bracketjournal

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

// OrderEvidence is existing journal data for a dry-run preview.
type OrderEvidence struct {
	Claim             uuid.UUID
	Leg               Leg
	Seq               int64
	ClaimedAt         time.Time
	CancelOf          *uuid.UUID
	Status            OutcomeKind
	Price             string
	Filled            string
	FillAt            *time.Time
	FillObservationID *int64
	Unsent            bool
}

func OrdersForPreview(ctx context.Context, conn Conn, key PlanKey) ([]OrderEvidence, error) {
	rows, err := conn.Query(ctx, `
SELECT c.claim_id, c.leg, c.seq, c.claimed_at, c.cancel_target_claim_id,
       coalesce(o.outcome, ''), coalesce(c.payload->>'price', ''),
       coalesce(f.filled_qty::text, '0'), f.observed_at, f.observation_id, coalesce(o.evidence->>'source' = 'not_sent', false)
FROM fillwire_exec.claims c
LEFT JOIN LATERAL (
    SELECT outcome, evidence FROM fillwire_exec.outcomes
    WHERE claim_id = c.claim_id
    ORDER BY (c.leg = 'cancel' AND outcome = 'cancelled') DESC, observed_at DESC, observation_id DESC LIMIT 1
) o ON true
LEFT JOIN LATERAL (
    SELECT filled_qty, observed_at, observation_id FROM fillwire_exec.outcomes
    WHERE claim_id = c.claim_id AND filled_qty IS NOT NULL
      AND (c.leg <> 'cancel' OR (outcome = 'cancelled' AND filled_qty > 0))
    ORDER BY observed_at DESC, observation_id DESC LIMIT 1
) f ON true
WHERE c.plan_id = $1 AND c.version = $2
ORDER BY c.claimed_at, c.seq, c.claim_id`, key.ID, key.Version)
	if err != nil {
		return nil, fmt.Errorf("모의 판정용 주문 증거 조회 실패: %w", err)
	}
	orders, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (OrderEvidence, error) {
		var o OrderEvidence
		err := row.Scan(&o.Claim, &o.Leg, &o.Seq, &o.ClaimedAt, &o.CancelOf, &o.Status, &o.Price, &o.Filled, &o.FillAt, &o.FillObservationID, &o.Unsent)
		return o, err
	})
	if err != nil {
		return nil, fmt.Errorf("모의 판정용 주문 증거 읽기 실패: %w", err)
	}
	return orders, nil
}

// Preview is a hypothetical decision observed at one instant. It has no effect
// on the order journal or on the plan's terminal state.
type Preview struct {
	PlanID   uuid.UUID  `json:"plan_id"`
	Version  int64      `json:"version"`
	At       time.Time  `json:"observed_at"`
	Kind     string     `json:"kind"`
	Reason   string     `json:"reason"`
	QuoteAt  *time.Time `json:"quote_at,omitempty"`
	Bid      int64      `json:"bid,omitempty"`
	Ask      int64      `json:"ask,omitempty"`
	Quantity int64      `json:"quantity,omitempty"`
	Price    int64      `json:"price,omitempty"`
}

// RecordPreviews appends the tick's observations with a single atomic insert.
func (s *Store) RecordPreviews(ctx context.Context, previews []Preview) error {
	if len(previews) == 0 {
		return nil
	}
	payload, err := json.Marshal(previews)
	if err != nil {
		return fmt.Errorf("모의 판정 인코딩 실패: %w", err)
	}
	_, err = s.db.Exec(ctx, `
INSERT INTO fillwire_exec.dry_run_decisions
    (plan_id, version, observed_at, kind, reason, quote_at, bid, ask, quantity, price)
SELECT plan_id, version, observed_at, kind, reason, quote_at, bid, ask, quantity, price
FROM jsonb_to_recordset($1::jsonb) AS r (
    plan_id uuid, version bigint, observed_at timestamptz, kind text, reason text,
    quote_at timestamptz, bid bigint, ask bigint, quantity bigint, price bigint
)`, payload)
	if err != nil {
		return fmt.Errorf("모의 판정 기록 실패: %w", err)
	}
	return nil
}
