package bracketexec

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"sync"
	"time"

	"github.com/google/uuid"
	executioncontracts "github.com/mgh3326/fillwire/execution_contracts"
	"github.com/mgh3326/fillwire/internal/bookfeed"
	"github.com/mgh3326/fillwire/internal/bracketjournal"
	"github.com/mgh3326/fillwire/internal/bracketplan"
	"github.com/mgh3326/fillwire/internal/ctxwait"
	"github.com/mgh3326/fillwire/internal/kismockedge"
	"github.com/mgh3326/fillwire/internal/kismockws"
	"github.com/mgh3326/fillwire/internal/kisread"
	"github.com/mgh3326/fillwire/internal/marketminute"
)

const (
	// callGap spaces every broker call: KIS rejects orders above its
	// per-second limit, and a refused stop would spend one of three legs.
	callGap = 1100 * time.Millisecond
	// readEvery is the routine readback of a quiet working order. A fill
	// notice or an open cancel makes the order due on every pass.
	readEvery = 10 * time.Second
	// noticeWindow keeps reading after a notice until the history shows it.
	noticeWindow = 30 * time.Second
	// closeGrace keeps reading after the close for closing-auction fills.
	closeGrace  = 10 * time.Minute
	sendTimeout = 15 * time.Second
	readTimeout = 5 * time.Second
)

// ErrAborted ends the run: the broker refused the credential or the rate.
var ErrAborted = errors.New("KIS가 인증 또는 호출 한도를 거부해 실행을 중단합니다")

// Journal is the append-only execution journal.
type Journal interface {
	Load(context.Context) (bracketjournal.Snapshot, error)
	RecordPlan(context.Context, bracketjournal.PlanKey, string) error
	RecordEvent(context.Context, bracketjournal.PlanKey, bracketjournal.EventKind, json.RawMessage, time.Time) error
	InsertClaim(context.Context, bracketjournal.ClaimKey, json.RawMessage) (bracketjournal.Claim, error)
	InsertCancelClaim(context.Context, bracketjournal.PlanKey, int64, uuid.UUID, json.RawMessage) (bracketjournal.Claim, error)
	AppendOutcome(context.Context, bracketjournal.Outcome) error
}

// Broker is the KIS mock order surface: prepare, then one send.
type Broker interface {
	kismockedge.Broker
	kismockedge.CancelBroker
}

// Config is the runner's collaborators. Now and Sleep default to real time.
type Config struct {
	Plans    func(context.Context) ([]bracketplan.Plan, error)
	Journal  Journal
	Book     func(context.Context, string) (bookfeed.Snapshot, bool, error)
	Broker   Broker
	Orders   OrderReader
	Calendar *marketminute.Calendar
	AutoStop bool
	Logger   *slog.Logger
	Now      func() time.Time
	Sleep    func(context.Context, time.Duration) error
}

// Runner is the only writer of its journal, so it keeps the last snapshot and
// reloads after its own writes. Pass runs on one goroutine; OnFill and
// SetFeed may be called from another.
type Runner struct {
	cfg      Config
	episodes []*Episode
	stale    bool
	recorded map[bracketjournal.PlanKey]bool
	lastRead map[uuid.UUID]time.Time
	lastCall time.Time
	notes    map[string]string

	mu      sync.Mutex
	feedUp  bool
	noticed map[string]time.Time // order number → last fill notice
	reread  bool
}

func NewRunner(cfg Config) *Runner {
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	if cfg.Sleep == nil {
		cfg.Sleep = ctxwait.Sleep
	}
	return &Runner{cfg: cfg, stale: true, recorded: map[bracketjournal.PlanKey]bool{},
		lastRead: map[uuid.UUID]time.Time{}, notes: map[string]string{}, noticed: map[string]time.Time{}}
}

// OnFill marks the order for an immediate readback. The notice itself never
// changes a quantity: a repeated or foreign notice costs at most a read.
func (r *Runner) OnFill(fill kismockws.Fill) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.noticed[orderNumber(fill.OrderNo)] = r.cfg.Now()
}

// SetFeed reports the fill-notice session. While it is down no entry starts;
// exits continue on readbacks. A new session may have missed notices, so
// every working order is read again.
func (r *Runner) SetFeed(up bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.feedUp, r.reread = up, r.reread || up
}

// Run repeats Pass on every tick until ctx ends or a pass fails.
func (r *Runner) Run(ctx context.Context, ticks <-chan time.Time) error {
	for {
		if err := r.Pass(ctx); err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return err
		}
		select {
		case <-ctx.Done():
			return nil
		case <-ticks:
		}
	}
}

// Pass reads plans, resolves at most one order from the broker, then decides
// and acts on every plan. An error is fatal to the run; anything a later pass
// can repair is logged and skipped.
func (r *Runner) Pass(ctx context.Context) error {
	plans, plansErr := r.cfg.Plans(ctx)
	if plansErr != nil {
		r.note("plans", "계획 조회 실패, 새 진입 보류: "+plansErr.Error())
	} else {
		r.note("plans", "")
	}
	if err := r.load(ctx); err != nil {
		return err
	}
	if err := r.readBroker(ctx); err != nil {
		return err
	}
	if err := r.settleCancels(ctx); err != nil {
		return err
	}
	current := map[uuid.UUID]int64{}
	for _, p := range plans {
		if id, err := uuid.Parse(p.ID); err == nil && p.State == "approved" {
			current[id] = max(current[id], p.Version)
		}
	}
	for _, e := range r.episodes {
		block := ""
		if version, listed := current[e.Plan.Key.ID]; plansErr == nil && !listed {
			block = "cancelled"
		} else if plansErr == nil && version != e.Plan.Key.Version {
			block = "superseded"
		}
		if err := r.step(ctx, *e, block); err != nil {
			return err
		}
	}
	if plansErr != nil {
		return nil
	}
	for _, p := range plans {
		if err := r.arm(ctx, p, current); err != nil {
			return err
		}
	}
	return nil
}

func (r *Runner) load(ctx context.Context) error {
	if !r.stale {
		return nil
	}
	snapshot, err := r.cfg.Journal.Load(ctx)
	if err != nil {
		return err
	}
	loaded, err := episodes(snapshot)
	if err != nil {
		return err
	}
	r.episodes, r.stale = loaded, false
	return nil
}

// arm considers the entry of a plan version that has no entry claim yet.
func (r *Runner) arm(ctx context.Context, wire bracketplan.Plan, current map[uuid.UUID]int64) error {
	note := fmt.Sprintf("arm/%s/%d", wire.ID, wire.Version)
	if err := wire.Refusal(r.cfg.Now()); err != nil {
		r.note(note, "진입 거부: "+err.Error())
		return nil
	}
	plan, err := ParsePlan(wire)
	if err != nil {
		r.note(note, "진입 거부: "+err.Error())
		return nil
	}
	block := ""
	if current[plan.Key.ID] != plan.Key.Version {
		block = "superseded"
	}
	for _, e := range r.episodes {
		if e.Plan.Key == plan.Key {
			return nil // already entered; step manages it
		}
		if e.Plan.Key.ID != plan.Key.ID {
			continue
		}
		// One plan buys once. An edit must not add a second position, and
		// must not race the cancel of the older version's entry.
		for _, entry := range e.legs(bracketjournal.Entry) {
			if entry.Filled > 0 {
				block = "같은 계획의 이전 버전이 이미 체결됨"
			} else if !entry.terminal() {
				block = "같은 계획의 이전 버전 진입 주문이 끝나지 않음"
			}
		}
	}
	if !r.recorded[plan.Key] {
		sha, err := wire.SHA256()
		if err != nil {
			return err
		}
		if err := r.cfg.Journal.RecordPlan(ctx, plan.Key, sha); err != nil && !errors.Is(err, bracketjournal.ErrPlanSeen) {
			return err
		}
		r.recorded[plan.Key] = true
	}
	r.mu.Lock()
	if !r.feedUp && block == "" {
		block = "체결 통보 웹소켓이 연결되지 않음"
	}
	r.mu.Unlock()
	return r.step(ctx, Episode{Plan: plan}, block)
}

func (r *Runner) session(now time.Time) Session {
	open, closeAt, ok := r.cfg.Calendar.KRRegularBounds(now)
	if !ok {
		return Session{}
	}
	return Session{Open: open, Close: closeAt}
}

// step decides one episode against a book read now, then acts in order.
func (r *Runner) step(ctx context.Context, e Episode, block string) error {
	note := fmt.Sprintf("plan/%s/%d", e.Plan.Key.ID, e.Plan.Key.Version)
	now := r.cfg.Now()
	in := Input{Now: now, Session: r.session(now), AutoStop: r.cfg.AutoStop, EntryBlock: block}
	if in.Session.contains(now) {
		in.Quote = r.quote(ctx, e.Plan.Symbol)
		in.Now = r.cfg.Now()
	}
	decision := Decide(e, in)
	r.note(note, decision.Reason, "plan_id", e.Plan.Key.ID, "version", e.Plan.Key.Version, "symbol", e.Plan.Symbol)
	for _, action := range decision.Actions {
		var err error
		switch action.Kind {
		case RecordEvent:
			err = r.recordEvent(ctx, e, action, *in.Quote)
		case Place:
			err = r.place(ctx, e, action)
		case CancelOrder:
			err = r.cancel(ctx, e, action)
		}
		if err != nil {
			return err
		}
	}
	return nil
}

func (r *Runner) quote(ctx context.Context, symbol string) *Quote {
	bookCtx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	book, ok, err := r.cfg.Book(bookCtx, symbol)
	if err != nil {
		r.note("book/"+symbol, "호가 조회 실패: "+err.Error())
		return nil
	}
	r.note("book/"+symbol, "")
	if !ok || book.Symbol != symbol {
		return nil
	}
	q := &Quote{At: book.At()}
	if book.Bids[0].Qty > 0 {
		q.Bid = book.Bids[0].Price
	}
	if book.Asks[0].Qty > 0 {
		q.Ask = book.Asks[0].Price
	}
	return q
}

func (r *Runner) recordEvent(ctx context.Context, e Episode, a Action, q Quote) error {
	raw, err := json.Marshal(map[string]any{"bid": q.Bid, "stop_price": e.Plan.Stop, "position": e.Position(),
		"quote_at": q.At.Format(time.RFC3339Nano)})
	if err != nil {
		return err
	}
	if err := r.cfg.Journal.RecordEvent(ctx, e.Plan.Key, a.Event, raw, r.cfg.Now()); err != nil {
		return err
	}
	r.stale = true
	message := "손절 조건 도달: 자동 손절을 시작합니다"
	if a.Event == bracketjournal.StopManual {
		message = "손절 조건 도달: auto_stop이 꺼져 있어 주문을 보내지 않습니다"
	}
	r.cfg.Logger.Warn(message, "event", string(a.Event), "plan_id", e.Plan.Key.ID, "version", e.Plan.Key.Version,
		"symbol", e.Plan.Symbol, "bid", q.Bid, "stop_price", e.Plan.Stop, "position", e.Position())
	return nil
}

// place commits the claim and then sends once. Everything that can refuse
// without contacting the broker happens before the claim.
func (r *Runner) place(ctx context.Context, e Episode, a Action) error {
	key := bracketjournal.ClaimKey{Plan: e.Plan.Key, Leg: a.Leg, Sequence: a.Seq}
	note := fmt.Sprintf("place/%s", key.ClientOrderID())
	command := executioncontracts.ExecutionCommandV1{
		SchemaVersion: executioncontracts.ExecutionCommandV1SchemaVersion, CommandID: key.ClientOrderID(),
		AccountScope: executioncontracts.AccountScopeKISMock, Side: a.Side, StockCode: e.Plan.Symbol,
		Quantity: won(a.Qty), Price: won(a.Price), OrderType: "limit", IssuedAt: r.cfg.Now().UTC().Format(time.RFC3339),
	}
	code := kismockedge.ValidateCommand(command)
	if code == "" && a.Side == "buy" {
		// The locked caps bound what may be bought. An exit sells at most that
		// quantity, and a cap must not strand it at a higher target price.
		code = kismockedge.ValidateOrderCaps(command)
	}
	if code != "" {
		r.note(note, "주문 거부: "+code)
		return nil
	}
	if err := r.pace(ctx); err != nil {
		return err
	}
	// From here a shutdown must not cut a send short and lose its answer.
	sendCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), sendTimeout)
	defer cancel()
	prepared, code := r.cfg.Broker.Prepare(sendCtx, command)
	if code != "" || prepared == nil {
		r.note(note, "주문 준비 실패: "+code)
		return nil
	}
	now := r.cfg.Now()
	if !r.session(now).contains(now) || !a.QuoteAt.IsZero() && now.Sub(a.QuoteAt) > QuoteMaxAge {
		r.note(note, "주문 직전 호가 또는 정규장 조건이 만료되어 보류")
		return nil
	}
	payload := claimPayload{Symbol: e.Plan.Symbol, Side: a.Side, Quantity: a.Qty, Price: a.Price, Reason: a.Reason}
	if !a.QuoteAt.IsZero() {
		payload.QuoteAt = a.QuoteAt.Format(time.RFC3339Nano)
	}
	if a.Leg == bracketjournal.Entry {
		payload.Plan = &e.Plan.Source
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	r.stale = true
	claim, err := r.cfg.Journal.InsertClaim(sendCtx, key, raw)
	if errors.Is(err, bracketjournal.ErrDuplicateClaim) {
		return nil
	}
	if err != nil {
		return err
	}
	result := prepared.Send(sendCtx)
	r.lastCall = r.cfg.Now()

	outcome := bracketjournal.Outcome{ClaimID: claim.ID, Kind: bracketjournal.Uncertain}
	detail := evidence{Source: "place_response", Reason: a.Reason, OrgNo: result.KRXForwardOrderOrgNo}
	switch {
	case result.Accepted && orderNumber(result.BrokerOrderID) != "":
		outcome.Kind, outcome.BrokerOrderID = bracketjournal.Accepted, &result.BrokerOrderID
	case refused(result.Rejection):
		outcome.Kind = bracketjournal.Rejected
	}
	return r.answered(sendCtx, e, a, outcome, detail, result.ErrorCode, result.Rejection)
}

func (r *Runner) cancel(ctx context.Context, e Episode, a Action) error {
	o := a.Target
	if err := r.pace(ctx); err != nil {
		return err
	}
	sendCtx, stop := context.WithTimeout(context.WithoutCancel(ctx), sendTimeout)
	defer stop()
	remaining := o.Qty - o.Filled
	prepared, code := r.cfg.Broker.PrepareCancel(sendCtx, kismockedge.CancelTarget{
		CommandID: o.Claim.String(), AccountScope: executioncontracts.AccountScopeKISMock, BrokerOrderID: o.BrokerID,
		KRXForwardOrderOrgNo: o.OrgNo, Side: o.Side, StockCode: o.Symbol, Quantity: won(remaining), Price: won(o.Price)})
	if code != "" || prepared == nil {
		r.note("cancel/"+o.Claim.String(), "취소 준비 실패: "+code)
		return nil
	}
	raw, err := json.Marshal(claimPayload{Symbol: o.Symbol, Side: o.Side, Quantity: remaining, Price: o.Price, Reason: a.Reason})
	if err != nil {
		return err
	}
	r.stale = true
	claim, err := r.cfg.Journal.InsertCancelClaim(sendCtx, e.Plan.Key, a.Seq, o.Claim, raw)
	if errors.Is(err, bracketjournal.ErrDuplicateClaim) {
		return nil
	}
	if err != nil {
		return err
	}
	result := prepared.SendCancel(sendCtx)
	r.lastCall = r.cfg.Now()

	outcome := bracketjournal.Outcome{ClaimID: claim.ID, Kind: bracketjournal.Uncertain}
	switch {
	case result.State == kismockedge.CancelStateCancelled:
		// The broker took the request. Only a readback proves the order closed.
		outcome.Kind = bracketjournal.Accepted
	case result.State == kismockedge.CancelStateRejectedThrottled || refused(result.Rejection):
		outcome.Kind = bracketjournal.Rejected
	}
	return r.answered(sendCtx, e, a, outcome, evidence{Source: "cancel_response", Reason: a.Reason}, result.ErrorCode, result.Rejection)
}

// refused reports a definite business refusal: KIS answered 2xx with its own
// failure code, so it created nothing. Every other failure is ambiguous.
func refused(rejection *executioncontracts.BrokerRejectionV1) bool {
	return rejection != nil && rejection.HTTPStatus >= 200 && rejection.HTTPStatus < 300 &&
		len(rejection.RtCd) == 1 && rejection.RtCd != "0" && rejection.MsgCd != ""
}

func abortStatus(status int) bool {
	return status == http.StatusUnauthorized || status == http.StatusForbidden || status == http.StatusTooManyRequests
}

// answered journals the broker's response, then stops the run on 401/403/429.
func (r *Runner) answered(ctx context.Context, e Episode, a Action, outcome bracketjournal.Outcome, detail evidence, code string, rejection *executioncontracts.BrokerRejectionV1) error {
	if rejection != nil {
		detail.HTTPStatus, detail.RtCd, detail.MsgCd = rejection.HTTPStatus, rejection.RtCd, rejection.MsgCd
	}
	if code != "" {
		detail.Reason = code
	}
	raw, err := json.Marshal(detail)
	if err != nil {
		return err
	}
	outcome.Evidence, outcome.ObservedAt = raw, r.cfg.Now()
	r.cfg.Logger.Info("KIS 모의 주문 응답", "plan_id", e.Plan.Key.ID, "version", e.Plan.Key.Version, "symbol", e.Plan.Symbol,
		"leg", string(a.Leg), "seq", a.Seq, "qty", a.Qty, "price", a.Price, "reason", a.Reason,
		"outcome", string(outcome.Kind), "code", code, "msg_cd", detail.MsgCd)
	if err := r.cfg.Journal.AppendOutcome(ctx, outcome); err != nil {
		return err
	}
	if abortStatus(detail.HTTPStatus) {
		return fmt.Errorf("%w (HTTP %d)", ErrAborted, detail.HTTPStatus)
	}
	return nil
}

func (r *Runner) pace(ctx context.Context) error {
	if r.lastCall.IsZero() {
		return ctx.Err()
	}
	return r.cfg.Sleep(ctx, callGap-r.cfg.Now().Sub(r.lastCall))
}

// readBroker reads the order that has waited longest among those due.
func (r *Runner) readBroker(ctx context.Context) error {
	now := r.cfg.Now()
	session := r.session(now)
	if session.Open.IsZero() || now.Before(session.Open) || now.After(session.Close.Add(closeGrace)) {
		return nil
	}
	r.mu.Lock()
	if r.reread {
		clear(r.lastRead)
		r.reread = false
	}
	for number, at := range r.noticed {
		if now.Sub(at) > noticeWindow {
			delete(r.noticed, number)
		}
	}
	var order *Order
	for _, e := range r.episodes {
		for i := range e.Orders {
			o := &e.Orders[i]
			if o.Leg == bracketjournal.Cancel || o.terminal() {
				continue
			}
			_, urgent := r.noticed[orderNumber(o.BrokerID)]
			for _, c := range e.legs(bracketjournal.Cancel) {
				urgent = urgent || c.CancelOf == o.Claim && !c.terminal()
			}
			if last := r.lastRead[o.Claim]; !urgent && !last.IsZero() && now.Sub(last) < readEvery {
				continue
			}
			if order == nil || r.lastRead[o.Claim].Before(r.lastRead[order.Claim]) {
				order = o
			}
		}
	}
	r.mu.Unlock()
	if order == nil {
		return nil
	}
	if err := r.pace(ctx); err != nil {
		return err
	}
	note := "read/" + order.Claim.String()
	readCtx, cancel := context.WithTimeout(ctx, readTimeout)
	defer cancel()
	rows, err := r.cfg.Orders(readCtx, OrderQuery{Day: order.day(), Symbol: order.Symbol, Side: order.Side, Number: order.BrokerID})
	r.lastCall = r.cfg.Now()
	r.lastRead[order.Claim] = r.lastCall
	if err != nil {
		var status *kisread.HTTPError
		if errors.As(err, &status) && abortStatus(status.Status) {
			return fmt.Errorf("%w (HTTP %d)", ErrAborted, status.Status)
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		r.note(note, "주문 조회 실패: "+err.Error())
		return nil
	}
	row, err := bind(*order, r.episodes, rows)
	if err != nil {
		r.note(note, "주문 조회 불일치: "+err.Error())
		return nil
	}
	if row == nil {
		r.note(note, "주문 조회에 이 주문이 없음: 결과를 확정하지 않습니다", "leg", string(order.Leg), "order_day", order.day())
		return nil
	}
	return r.observe(ctx, *order, *row)
}

// observe journals what the readback newly proves about an order.
func (r *Runner) observe(ctx context.Context, o Order, row BrokerOrder) error {
	note := "read/" + o.Claim.String()
	kind, err := observe(o, row, r.cfg.Now())
	if err != nil {
		r.note(note, "주문 조회 불일치: "+err.Error())
		return nil
	}
	r.note(note, "")
	if kind == o.Status && row.Filled == o.Filled && o.BrokerID != "" {
		return nil
	}
	raw, err := json.Marshal(evidence{Source: "order_readback", OrderDay: row.Day, OrderTime: row.Clock})
	if err != nil {
		return err
	}
	number := row.Number
	if o.BrokerID != "" {
		number = o.BrokerID
	}
	outcome := bracketjournal.Outcome{ClaimID: o.Claim, Kind: kind, BrokerOrderID: &number, Evidence: raw, ObservedAt: r.cfg.Now()}
	if row.Filled > 0 {
		filled := won(row.Filled)
		outcome.FilledQty, outcome.AvgPrice = &filled, &row.Average
	}
	r.stale = true
	if err := r.cfg.Journal.AppendOutcome(ctx, outcome); err != nil {
		return err
	}
	r.cfg.Logger.Info("KIS 모의 주문 조회로 상태 확정", "leg", string(o.Leg), "seq", o.Seq, "symbol", o.Symbol,
		"outcome", string(kind), "filled", row.Filled, "qty", o.Qty)
	return r.load(ctx)
}

// settleCancels closes every cancel, answered or not, whose order a readback
// has proven closed.
func (r *Runner) settleCancels(ctx context.Context) error {
	for _, e := range r.episodes {
		for _, c := range e.legs(bracketjournal.Cancel) {
			target := e.order(c.CancelOf)
			if c.terminal() || target == nil || !target.terminal() {
				continue
			}
			kind := bracketjournal.Cancelled
			if target.Status != bracketjournal.Cancelled {
				kind = bracketjournal.Rejected
			}
			raw, err := json.Marshal(evidence{Source: "order_readback", Reason: "order_" + string(target.Status)})
			if err != nil {
				return err
			}
			r.stale = true
			if err := r.cfg.Journal.AppendOutcome(ctx, bracketjournal.Outcome{ClaimID: c.Claim, Kind: kind,
				Evidence: raw, ObservedAt: r.cfg.Now()}); err != nil {
				return err
			}
		}
	}
	return r.load(ctx)
}

// note logs a state once, when it changes. An empty message clears it.
func (r *Runner) note(key, message string, args ...any) {
	if r.notes[key] == message {
		return
	}
	r.notes[key] = message
	if message != "" {
		r.cfg.Logger.Info(message, append([]any{"subject", key}, args...)...)
	}
}
