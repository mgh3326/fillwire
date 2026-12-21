package bracketexec

import (
	"encoding/json"
	"fmt"
	"strconv"
	"strings"

	"github.com/google/uuid"
	"github.com/mgh3326/fillwire/internal/bracketjournal"
	"github.com/mgh3326/fillwire/internal/bracketplan"
)

// claimPayload is the request a claim commits. The entry claim also carries
// the plan: an approved plan leaves Factortrail's list when it is cancelled,
// and its exits must keep the approved prices after a restart.
type claimPayload struct {
	Symbol   string            `json:"symbol"`
	Side     string            `json:"side"`
	Quantity int64             `json:"quantity"`
	Price    int64             `json:"price"`
	Reason   string            `json:"reason"`
	QuoteAt  string            `json:"quote_at,omitempty"`
	Plan     *bracketplan.Plan `json:"plan,omitempty"`
}

// evidence is what an outcome row keeps about the broker's answer.
type evidence struct {
	Source     string `json:"source"` // place_response, cancel_response, order_readback, not_sent
	Reason     string `json:"reason,omitempty"`
	HTTPStatus int    `json:"http_status,omitempty"`
	RtCd       string `json:"rt_cd,omitempty"`
	MsgCd      string `json:"msg_cd,omitempty"`
	OrgNo      string `json:"krx_forward_order_org_no,omitempty"`
	OrderDay   string `json:"order_day,omitempty"`
	OrderTime  string `json:"order_time,omitempty"`
}

const sourceNotSent = "not_sent"

// episodes folds the journal into plan versions, in first-claim order.
func episodes(snapshot bracketjournal.Snapshot) ([]*Episode, error) {
	byKey := map[bracketjournal.PlanKey]*Episode{}
	var out []*Episode
	for _, claim := range snapshot.Claims {
		var payload claimPayload
		if err := json.Unmarshal(claim.Payload, &payload); err != nil {
			return nil, fmt.Errorf("클레임 %s의 요청을 읽을 수 없습니다", claim.ID)
		}
		e := byKey[claim.Key.Plan]
		if e == nil {
			e = &Episode{Plan: Plan{Key: claim.Key.Plan}}
			byKey[claim.Key.Plan] = e
			out = append(out, e)
		}
		if claim.Key.Leg == bracketjournal.Entry {
			if payload.Plan == nil {
				return nil, fmt.Errorf("진입 클레임 %s에 계획이 없습니다", claim.ID)
			}
			plan, err := ParsePlan(*payload.Plan)
			if err != nil || plan.Key != claim.Key.Plan {
				return nil, fmt.Errorf("진입 클레임 %s의 계획이 올바르지 않습니다", claim.ID)
			}
			e.Plan = plan
		}
		order := Order{Claim: claim.ID, Leg: claim.Key.Leg, Seq: claim.Key.Sequence, Symbol: payload.Symbol,
			Side: payload.Side, Qty: payload.Quantity, Price: payload.Price, ClaimedAt: claim.ClaimedAt, CancelOf: claim.CancelTarget}
		if err := order.apply(claim.Outcomes); err != nil {
			return nil, fmt.Errorf("클레임 %s: %w", claim.ID, err)
		}
		e.Orders = append(e.Orders, order)
	}
	for _, e := range out {
		if e.Plan.Symbol == "" {
			return nil, fmt.Errorf("계획 %s/%d에 진입 클레임이 없습니다", e.Plan.Key.ID, e.Plan.Key.Version)
		}
	}
	for _, event := range snapshot.Events {
		if e := byKey[event.Plan]; e != nil {
			e.Latched = e.Latched || event.Kind == bracketjournal.StopLatched
			e.ManualStop = e.ManualStop || event.Kind == bracketjournal.StopManual
		}
	}
	return out, nil
}

func (o *Order) apply(outcomes []bracketjournal.Outcome) error {
	for _, outcome := range outcomes {
		o.Status, o.UpdatedAt = outcome.Kind, outcome.ObservedAt
		if outcome.BrokerOrderID != nil {
			o.BrokerID = *outcome.BrokerOrderID
		}
		if outcome.FilledQty != nil {
			filled, ok := wholeNumber(*outcome.FilledQty, false)
			if !ok || filled > o.Qty {
				return fmt.Errorf("체결 수량 %q이 올바르지 않습니다", *outcome.FilledQty)
			}
			if filled > 0 && o.FilledAt.IsZero() {
				o.FilledAt = outcome.ObservedAt
			}
			o.Filled = max(o.Filled, filled)
		}
		var detail evidence
		if json.Unmarshal(outcome.Evidence, &detail) == nil {
			if orderNumber(detail.OrgNo) != "" {
				o.OrgNo = detail.OrgNo
			}
			o.Unsent = detail.Source == sourceNotSent
		}
	}
	return nil
}

func (e *Episode) order(claim uuid.UUID) *Order {
	for i := range e.Orders {
		if e.Orders[i].Claim == claim {
			return &e.Orders[i]
		}
	}
	return nil
}

func orderNumber(raw string) string { return strings.TrimLeft(strings.TrimSpace(raw), "0") }

func won(value int64) string { return strconv.FormatInt(value, 10) }
