package bracketexec

import (
	"context"
	"time"

	"github.com/mgh3326/fillwire/internal/bracketjournal"
)

func (r *Runner) readOne(ctx context.Context, active []*Episode) error {
	now := r.Now()
	var next *Order
	var oldest time.Time
	for _, e := range active {
		for i := range e.Orders {
			o := &e.Orders[i]
			if o.Leg == bracketjournal.Cancel || o.terminal() || o.BrokerID == "" {
				continue
			}
			last := r.lastRead[o.Claim]
			for _, c := range e.Orders {
				if c.CancelOf == o.Claim {
					if c.ClaimedAt.After(last) {
						last = c.ClaimedAt
					}
					if c.UpdatedAt.After(last) {
						last = c.UpdatedAt
					}
				}
			}
			if now.Sub(last) >= readEvery && (next == nil || last.Before(oldest)) {
				next, oldest = o, last
			}
		}
	}
	if next != nil {
		if err := r.poll(ctx, next); err != nil {
			return err
		}
	}
	// The original order's terminal readback also settles its pending cancels.
	// This runs even after restart if only the original outcome was committed.
	for _, e := range active {
		for i := range e.Orders {
			c := &e.Orders[i]
			if c.Leg != bracketjournal.Cancel || c.terminal() {
				continue
			}
			o := e.order(c.CancelOf)
			if o == nil || !o.terminal() {
				continue
			}
			kind := bracketjournal.Rejected
			if o.Status == bracketjournal.Cancelled {
				kind = bracketjournal.Cancelled
			}
			if err := r.append(ctx, c.Claim, kind, "", 0, "", evidence{Source: "order_readback", Reason: "order_" + string(o.Status)}); err != nil {
				return err
			}
			c.Status = kind
		}
	}
	return nil
}

func (r *Runner) poll(ctx context.Context, o *Order) error {
	if err := r.pace(ctx); err != nil {
		return err
	}
	readCtx, cancel := context.WithTimeout(ctx, ioTimeout)
	defer cancel()
	rows, err := r.Orders(readCtx, OrderQuery{Day: o.day(), Symbol: o.Symbol, Side: o.Side, Number: o.BrokerID})
	r.lastCall = r.Now()
	r.lastRead[o.Claim] = r.lastCall
	if err != nil {
		r.Logger.Warn("KIS 모의 주문 조회 실패", "claim_id", o.Claim, "error", err)
		return ctx.Err()
	}
	row, err := bind(*o, rows)
	if err != nil || row == nil {
		r.Logger.Warn("주문 조회에서 주문 상태를 확인하지 못했습니다", "claim_id", o.Claim, "error", err)
		return nil
	}
	kind, err := observe(*o, *row, r.Now())
	if err != nil {
		r.Logger.Warn("주문 조회 결과가 저널과 일치하지 않습니다", "claim_id", o.Claim, "error", err)
		return nil
	}
	r.proven[o.Claim] = r.Now()
	learnedBranch := orderNumber(o.OrgNo) == "" && orderNumber(row.Branch) != ""
	if kind == o.Status && row.Filled == o.Filled && !learnedBranch {
		return nil
	}
	d := evidence{Source: "order_readback", OrgNo: row.Branch, OrderDay: row.Day, OrderTime: row.Clock}
	if err := r.append(ctx, o.Claim, kind, o.BrokerID, row.Filled, row.Average, d); err != nil {
		return err
	}
	o.Status, o.Filled = kind, row.Filled
	if learnedBranch {
		o.OrgNo = row.Branch
	}
	return nil
}

// Run evaluates continuously until cancellation or a journal/send error.
func (r *Runner) Run(ctx context.Context) error {
	tick := time.NewTicker(time.Second)
	defer tick.Stop()
	for {
		if err := r.Pass(ctx); err != nil {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-tick.C:
		}
	}
}
