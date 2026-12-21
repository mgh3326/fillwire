package bracketexec

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/google/uuid"
	contracts "github.com/mgh3326/fillwire/execution_contracts"
	"github.com/mgh3326/fillwire/internal/bracketjournal"
	"github.com/mgh3326/fillwire/internal/ctxwait"
	"github.com/mgh3326/fillwire/internal/kismockedge"
	"github.com/mgh3326/fillwire/internal/kisread"
)

const (
	readEvery = 10 * time.Second
	callGap   = 1100 * time.Millisecond
	ioTimeout = 15 * time.Second
)

type ExecutionJournal interface {
	Load(context.Context) (bracketjournal.Snapshot, error)
	Reserve(context.Context, bracketjournal.ClaimKey, uuid.UUID, string, time.Time, json.RawMessage) (bracketjournal.Claim, error)
	AppendOutcome(context.Context, bracketjournal.Outcome) error
	RecordStop(context.Context, bracketjournal.StopEvent) error
}

type MockBroker interface {
	kismockedge.Broker
	kismockedge.CancelBroker
}

// ApprovedList is produced by evaluating a complete Factortrail response under
// the journal lock. Listed includes versions that already have claims.
type ApprovedList struct {
	Decisions []Decision
	Listed    map[bracketjournal.PlanKey]string
}

type Runner struct {
	sleep   func(context.Context, time.Duration) error
	Journal ExecutionJournal
	Broker  MockBroker
	Orders  OrderReader
	Plans   func(context.Context) (ApprovedList, error)
	Quote   func(context.Context, string, func() time.Time) (kisread.Orderbook, error)
	Session func(time.Time) Session
	Now     func() time.Time
	Logger  *slog.Logger

	lastCall time.Time
	lastRead map[uuid.UUID]time.Time
	proven   map[uuid.UUID]time.Time
	noted    map[bracketjournal.PlanKey]Reason
}

func (r *Runner) Pass(ctx context.Context) error {
	snapshot, err := r.Journal.Load(ctx)
	if err != nil {
		return err
	}
	active, err := episodes(snapshot)
	if err != nil {
		return err
	}
	if r.lastRead == nil {
		r.lastRead = make(map[uuid.UUID]time.Time)
		r.proven = make(map[uuid.UUID]time.Time)
		r.noted = make(map[bracketjournal.PlanKey]Reason)
		// Persisted orders may have been polled just before a restart,
		// including inquiries that did not produce a journal observation.
		started := r.Now()
		for _, e := range active {
			for _, o := range e.Orders {
				if o.Leg != bracketjournal.Cancel && !o.terminal() && o.BrokerID != "" {
					r.lastRead[o.Claim] = started
				}
			}
		}
	}
	if err := r.readOne(ctx, active); err != nil {
		return err
	}
	list, planErr := r.Plans(ctx)
	if planErr != nil && ctx.Err() == nil {
		r.Logger.Warn("승인 목록을 확인하지 못해 새 진입을 보류합니다", "error", planErr)
	}
	for _, e := range active {
		currentSHA, listed := list.Listed[e.Plan.Key]
		block := planErr == nil && (!listed || currentSHA != e.SHA256)
		if err := r.step(ctx, *e, Decision{}, block); err != nil {
			return err
		}
	}
	if planErr != nil {
		return ctx.Err()
	}
	for _, d := range list.Decisions {
		if d.Refusal == nil && !d.Claimed {
			if err := r.step(ctx, Episode{Plan: d.Plan}, d, false); err != nil {
				return err
			}
		}
	}
	return ctx.Err()
}

func (r *Runner) step(ctx context.Context, e Episode, wire Decision, block bool) error {
	if len(e.Orders) > 0 && e.Position() <= 0 {
		active := false
		for _, order := range e.Orders {
			active = active || !order.terminal()
		}
		if !active {
			return nil
		}
	}
	in := Input{Now: r.Now(), AutoStop: e.Plan.AutoStop, EntryBlock: block}
	in.Session = r.Session(in.Now)
	if in.Session.Contains(in.Now) && (len(e.Orders) > 0 || in.Now.Before(e.Plan.ValidUntil)) {
		if err := r.pace(ctx); err != nil {
			return err
		}
		book, err := r.Quote(ctx, e.Plan.Symbol, r.Now)
		r.lastCall = r.Now()
		in.Now, in.QuoteErr = r.lastCall, err
		in.Session = r.Session(in.Now)
		if err == nil {
			in.Quote = &book
		}
	}
	result := Decide(e, in)
	if r.noted[e.Plan.Key] != result.Reason {
		r.Logger.Info("브래킷 실행 판정", "plan_id", e.Plan.Key.ID, "version", e.Plan.Key.Version, "reason", result.Reason)
		if result.Reason == QuoteAhead {
			r.Logger.Warn("호가 시각이 판정 시각보다 앞서 진입·청산 판정을 보류합니다", "plan_id", e.Plan.Key.ID, "symbol", e.Plan.Symbol)
		}
		r.noted[e.Plan.Key] = result.Reason
	}
	for _, a := range result.Actions {
		if a.Kind == RecordEvent {
			event := bracketjournal.StopEvent{Plan: e.Plan.Key, Kind: bracketjournal.StopManual, QuoteAt: in.Quote.At,
				Bid: in.Quote.Bid, StopPrice: e.Plan.Stop, Position: e.Position()}
			if a.Event == StopLatched {
				event.Kind = bracketjournal.StopLatched
			}
			if err := r.Journal.RecordStop(ctx, event); err != nil {
				return err
			}
			continue
		}
		// Re-evaluate after one action. No stale decision can place two exits.
		return r.execute(ctx, e, wire, in, a)
	}
	return nil
}

func (r *Runner) pace(ctx context.Context) error {
	if r.lastCall.IsZero() {
		return ctx.Err()
	}
	sleep := r.sleep
	if sleep == nil {
		sleep = ctxwait.Sleep
	}
	return sleep(ctx, callGap-r.Now().Sub(r.lastCall))
}

func (r *Runner) execute(ctx context.Context, e Episode, wire Decision, in Input, a Action) error {
	if err := r.pace(ctx); err != nil {
		return err
	}
	sendCtx, stop := context.WithTimeout(ctx, ioTimeout)
	defer stop()
	key := bracketjournal.ClaimKey{Plan: e.Plan.Key, Leg: a.Leg, Sequence: a.Seq}
	payload := claimPayload{Symbol: e.Plan.Symbol, Side: a.Side, Quantity: a.Qty, Price: a.Price, Reason: string(a.Reason)}
	if in.Quote != nil {
		payload.QuoteAt = in.Quote.At.Format(time.RFC3339Nano)
	}
	if a.Leg == bracketjournal.Entry {
		payload.Plan = &wire.Source
		// The target has the highest limit. Verify that selling the maximum
		// possible fill will fit the same fixed cap before buying any shares.
		if e.Plan.Target > kismockedge.MaxOrderNotionalKRW/payload.Quantity {
			r.Logger.Warn("목표 매도 금액이 KIS 모의 주문 한도를 넘어서 진입을 보류합니다", "plan_id", e.Plan.Key.ID)
			return nil
		}
	}

	var send func(context.Context) (bracketjournal.OutcomeKind, string, evidence)
	var target uuid.UUID
	var code string
	if a.Kind == CancelOrder {
		order := a.Target
		// A refused cancel can be retried only after a new bound readback.
		for _, c := range e.legs(bracketjournal.Cancel) {
			if c.CancelOf == order.Claim && !r.proven[order.Claim].After(c.UpdatedAt) {
				return nil
			}
		}
		target = order.Claim
		payload.Side, payload.Quantity, payload.Price = order.Side, order.Qty-order.Filled, order.Price
		send, code = r.prepareCancel(sendCtx, order)
	} else {
		send, code = r.prepareOrder(sendCtx, key, payload)
	}
	if send == nil {
		r.Logger.Warn("KIS 모의 주문을 준비할 수 없습니다", "leg", key.Leg, "code", code)
		return ctx.Err()
	}
	eligible := func() bool {
		now := r.Now()
		if ctx.Err() != nil || sendCtx.Err() != nil || !r.Session(now).Contains(now) {
			return false
		}
		if a.Kind == CancelOrder {
			return a.Target.day() == day(now)
		}
		if a.Leg == bracketjournal.Entry && !now.Add(kisread.BookClockSkew).Before(e.Plan.ValidUntil) {
			return false
		}
		return in.Quote != nil && !in.Quote.At.After(now) && now.Sub(in.Quote.At) <= QuoteMaxAge
	}
	if !eligible() {
		return ctx.Err()
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	claim, err := r.Journal.Reserve(sendCtx, key, target, wire.SHA256, e.Plan.ValidUntil, raw)
	if errors.Is(err, bracketjournal.ErrDuplicateClaim) || errors.Is(err, bracketjournal.ErrIneligibleClaim) {
		return nil
	}
	if err != nil {
		return err
	}
	kind, number, detail := bracketjournal.Rejected, "", evidence{Source: sourceNotSent, Reason: "ineligible_after_claim"}
	if eligible() {
		// Once sending starts, preserve the broker's result through shutdown.
		postCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), ioTimeout)
		kind, number, detail = send(postCtx)
		cancel()
		r.lastCall = r.Now()
	}
	return r.append(ctx, claim.ID, kind, number, 0, "", detail)
}

func (r *Runner) prepareOrder(ctx context.Context, key bracketjournal.ClaimKey, p claimPayload) (func(context.Context) (bracketjournal.OutcomeKind, string, evidence), string) {
	c := contracts.ExecutionCommandV1{SchemaVersion: contracts.ExecutionCommandV1SchemaVersion, CommandID: key.ClientOrderID(),
		AccountScope: contracts.AccountScopeKISMock, Side: p.Side, StockCode: p.Symbol, Quantity: won(p.Quantity),
		Price: won(p.Price), OrderType: "limit", IssuedAt: r.Now().UTC().Format(time.RFC3339)}
	if code := kismockedge.ValidateCommand(c); code != "" {
		return nil, code
	}
	if code := kismockedge.ValidateOrderCaps(c); code != "" {
		return nil, code
	}
	prepared, code := r.Broker.Prepare(ctx, c)
	if prepared == nil || code != "" {
		return nil, code
	}
	return func(ctx context.Context) (bracketjournal.OutcomeKind, string, evidence) {
		res := prepared.Send(ctx)
		d := evidence{Source: "place_response", OrgNo: res.KRXForwardOrderOrgNo, Reason: res.ErrorCode}
		kind := responseKind(&d, res.Accepted && orderNumber(res.BrokerOrderID) != "", res.Rejection)
		if kind == bracketjournal.Accepted {
			return kind, res.BrokerOrderID, d
		}
		return kind, "", d
	}, ""
}

func (r *Runner) prepareCancel(ctx context.Context, o Order) (func(context.Context) (bracketjournal.OutcomeKind, string, evidence), string) {
	prepared, code := r.Broker.PrepareCancel(ctx, kismockedge.CancelTarget{CommandID: o.Claim.String(),
		AccountScope: contracts.AccountScopeKISMock, BrokerOrderID: o.BrokerID, KRXForwardOrderOrgNo: o.OrgNo,
		Side: o.Side, StockCode: o.Symbol, Quantity: won(o.Qty - o.Filled), Price: won(o.Price)})
	if prepared == nil || code != "" {
		return nil, code
	}
	return func(ctx context.Context) (bracketjournal.OutcomeKind, string, evidence) {
		res := prepared.SendCancel(ctx)
		d := evidence{Source: "cancel_response", Reason: res.ErrorCode}
		kind := responseKind(&d, res.State == kismockedge.CancelStateCancelled, res.Rejection)
		if res.State == kismockedge.CancelStateRejectedThrottled {
			kind = bracketjournal.Rejected
		}
		return kind, "", d
	}, ""
}

func responseKind(d *evidence, accepted bool, rejection *contracts.BrokerRejectionV1) bracketjournal.OutcomeKind {
	if rejection != nil {
		d.HTTPStatus, d.RtCd, d.MsgCd = rejection.HTTPStatus, rejection.RtCd, rejection.MsgCd
		if d.HTTPStatus >= 200 && d.HTTPStatus < 300 && len(d.RtCd) == 1 && d.RtCd != "0" && d.MsgCd != "" {
			return bracketjournal.Rejected
		}
	}
	if accepted {
		return bracketjournal.Accepted
	}
	return bracketjournal.Uncertain
}

func (r *Runner) append(ctx context.Context, id uuid.UUID, kind bracketjournal.OutcomeKind, number string, filled int64, average string, d evidence) error {
	raw, err := json.Marshal(d)
	if err != nil {
		return err
	}
	o := bracketjournal.Outcome{ClaimID: id, Kind: kind, ObservedAt: r.Now(), Evidence: raw}
	if number != "" {
		o.BrokerOrderID = &number
	}
	if filled > 0 {
		qty := won(filled)
		o.FilledQty, o.AvgPrice = &qty, &average
	}
	write, cancel := context.WithTimeout(context.WithoutCancel(ctx), ioTimeout)
	defer cancel()
	if err := r.Journal.AppendOutcome(write, o); err != nil {
		return err
	}
	r.Logger.Info("KIS 모의 주문 결과 기록", "claim_id", id, "outcome", kind, "source", d.Source, "reason", d.Reason)
	if kind == bracketjournal.Uncertain && number == "" {
		r.Logger.Warn("주문 결과를 확인할 수 없어 재전송하지 않습니다", "claim_id", id, "source", d.Source)
	}
	if d.HTTPStatus == 401 || d.HTTPStatus == 403 || d.HTTPStatus == 429 {
		return fmt.Errorf("KIS 인증 또는 호출 한도 오류 (HTTP %d)", d.HTTPStatus)
	}
	return nil
}
