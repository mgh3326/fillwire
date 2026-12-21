package bracketexec

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/mgh3326/fillwire/internal/bracketjournal"
	"github.com/mgh3326/fillwire/internal/kisread"
	"github.com/mgh3326/fillwire/internal/kst"
)

// Reconcile binds an order number confirmed by the operator to an unresolved
// placement. The caller holds the same exclusive journal lock as the sender.
func (r *Runner) Reconcile(ctx context.Context, claim uuid.UUID, number string) error {
	normalized := orderNumber(number)
	if claim == uuid.Nil || normalized == "" || len(normalized) > 10 {
		return errors.New("클레임 ID 또는 KIS 주문번호가 올바르지 않습니다")
	}
	snapshot, err := r.Journal.Load(ctx)
	if err != nil {
		return err
	}
	active, err := episodes(snapshot)
	if err != nil {
		return err
	}
	var order *Order
	for _, e := range active {
		if o := e.order(claim); o != nil {
			order = o
			break
		}
	}
	if order == nil || !order.unresolved() || order.BrokerID != "" || order.Leg == bracketjournal.Cancel {
		return errors.New("주문번호를 연결할 수 있는 미확정 주문 클레임이 아닙니다")
	}
	for _, e := range active {
		for _, other := range e.Orders {
			if other.day() == order.day() && orderNumber(other.BrokerID) == normalized {
				return errors.New("이 주문번호는 이미 다른 클레임에 연결되어 있습니다")
			}
		}
	}
	readCtx, cancel := context.WithTimeout(ctx, ioTimeout)
	defer cancel()
	candidate := *order
	candidate.BrokerID = fmt.Sprintf("%010s", normalized)
	rows, err := r.Orders(readCtx, OrderQuery{Day: order.day(), Symbol: order.Symbol, Side: order.Side, Number: candidate.BrokerID})
	if err != nil {
		return fmt.Errorf("주문 조회 실패: %w", err)
	}
	row, err := bind(candidate, rows)
	if err != nil {
		return err
	}
	if row == nil {
		return errors.New("KIS 일별 조회에 이 클레임과 일치하는 주문이 없습니다")
	}
	placed, err := time.ParseInLocation("20060102150405", row.Day+row.Clock, kst.Zone)
	// Reservation and POST each have one I/O deadline. An exact match
	// outside that window could belong to a separate manual order.
	deadline := order.ClaimedAt.Add(2*ioTimeout + kisread.BookClockSkew)
	if err != nil || placed.Before(order.ClaimedAt.Truncate(time.Second).Add(-kisread.BookClockSkew)) ||
		placed.After(deadline) || placed.After(r.Now().Add(kisread.BookClockSkew)) {
		return errors.New("KIS 주문 시각이 클레임의 전송 가능 시각과 일치하지 않습니다")
	}
	kind, err := observe(candidate, *row, r.Now())
	if err != nil {
		return err
	}
	return r.append(ctx, order.Claim, kind, row.Number, row.Filled, row.Average, evidence{
		Source: "order_readback", Reason: "operator_reconciled", OrgNo: row.Branch, OrderDay: row.Day, OrderTime: row.Clock,
	})
}
