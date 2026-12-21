package bracketjournal

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/google/uuid"
)

// Preview is a hypothetical decision observed at one instant. It has no effect
// on the order journal or on the plan's terminal state.
type Preview struct {
	PlanID      uuid.UUID  `json:"plan_id"`
	Version     int64      `json:"version"`
	At          time.Time  `json:"observed_at"`
	Kind        string     `json:"kind"`
	Reason      string     `json:"reason"`
	QuoteAt     *time.Time `json:"quote_at,omitempty"`
	Bid         int64      `json:"bid,omitempty"`
	Ask         int64      `json:"ask,omitempty"`
	Quantity    int64      `json:"quantity,omitempty"`
	Price       int64      `json:"price,omitempty"`
	TargetPrice int64      `json:"target_price,omitempty"`
	StopPrice   int64      `json:"stop_price,omitempty"`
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
    (plan_id, version, observed_at, kind, reason, quote_at, bid, ask, quantity, price, target_price, stop_price)
SELECT plan_id, version, observed_at, kind, reason, quote_at, bid, ask, quantity, price, target_price, stop_price
FROM jsonb_to_recordset($1::jsonb) AS r (
    plan_id uuid, version bigint, observed_at timestamptz, kind text, reason text,
    quote_at timestamptz, bid bigint, ask bigint, quantity bigint, price bigint, target_price bigint, stop_price bigint
)
ON CONFLICT (plan_id, version) WHERE reason = 'claimed_version_not_judged' DO NOTHING`, payload)
	if err != nil {
		return fmt.Errorf("모의 판정 기록 실패: %w", err)
	}
	return nil
}
