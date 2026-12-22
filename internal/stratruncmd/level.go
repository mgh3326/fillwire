package stratruncmd

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"
	"time"

	"github.com/mgh3326/fillwire/internal/exec"
)

type levelLeg struct {
	Seq           int64
	Root, Working string
	// Base is the cumulative fill just before placing this working child.
	Base, Quantity, Price, Filled   int64
	CancelSent                      bool
	CancelRefusals                  int
	RetryCancelAt                   time.Time
	SubmittedQty, SubmittedNotional int64
	SubmitRefused                   bool
}

type levelState struct {
	Plan                levelPlan
	Entry, Target, Stop levelLeg
	Triggered, Done     bool
	Pending             *exec.Child
	MandateIDs          [3]string
	Residual            string
	// Highest is the newest plan version this symbol's journal has accepted.
	// Superseded keeps managing fills and exits but never enters again.
	Highest    int64
	Superseded bool
}

// errChildUnknown is the gateway's explicit "no such child key": the reserved
// child never reached it.
var errChildUnknown = errors.New("level gateway does not know the reserved child")

type levelGateway interface {
	lookup(context.Context, int, exec.Child) (exec.Outcome, error)
	send(int, exec.Child) (exec.Outcome, error)
	status(context.Context, int, string, int64) (exec.View, bool, error)
}

const (
	entryLeg = iota
	targetLeg
	stopLeg
)

type levelExecutor struct {
	state       levelState
	mandates    [3]exec.Intent
	gateway     levelGateway
	save        func(levelState) error
	log         *json.Encoder
	lastBook    time.Time
	book        *Book
	warn        io.Writer
	lastWarning string
	clock       func() time.Time
	maxAge      time.Duration
	// wants marks an entry trigger that passed the plan's own checks; the
	// ranker decides which wanting plans send. currentUntil is when the plan
	// version stops being confirmed as the newest; zero means no refresh.
	wants        bool
	wantBook     *Book // the quote that set wants
	currentUntil time.Time
}

// mayResend reports whether an unrecorded reservation may still be sent: a
// cancel always; a submit while the leg's mandate is live and, for the entry,
// the plan is unexpired, current and not superseded.
func (e *levelExecutor) mayResend(index int, child exec.Child, now time.Time) bool {
	if child.Action == exec.ActCancel {
		return true
	}
	if !now.Before(e.mandates[index].ExpiresAt) {
		return false
	}
	s := e.state
	return index != entryLeg || (now.Before(s.Plan.Expires) && e.planCurrent(now) && !s.Superseded)
}

// entryValid rechecks, at the moment of submission, everything that made the
// entry wanted: the observed quote, the plan expiry and the plan confirmation.
func (e *levelExecutor) entryValid(now time.Time) bool {
	s := e.state
	return e.wants && s.Entry.Seq == 0 && s.Pending == nil && !s.Done && !s.Superseded &&
		now.Before(s.Plan.Expires) && e.planCurrent(now) && e.usable(e.wantBook, now)
}

func (e *levelExecutor) usable(book *Book, ref time.Time) bool {
	return quoteUsable(e.state.Plan, book, ref, e.maxAge)
}

// stopFloor is the lowest stop price the stop's gateway mandate allows. The
// plan carries no slippage band, so Fillwire waits instead of choosing one.
func (e *levelExecutor) stopFloor() int64 {
	if e.gateway == nil {
		return 1
	}
	return e.mandates[stopLeg].Cap()
}

func (e *levelExecutor) planCurrent(now time.Time) bool {
	return e.currentUntil.IsZero() || now.Before(e.currentUntil)
}

func (e *levelExecutor) legs() [3]*levelLeg {
	return [3]*levelLeg{&e.state.Entry, &e.state.Target, &e.state.Stop}
}

func (e *levelExecutor) step(ctx context.Context, now time.Time, book *Book) error {
	s, p := &e.state, e.state.Plan
	e.wants = false
	if s.Done {
		return nil
	}
	if s.Pending != nil {
		child := *s.Pending
		index := slices.Index(s.MandateIDs[:], child.IntentID)
		if index < 0 || e.gateway == nil {
			return errors.New("invalid level pending reservation")
		}
		outcome, err := e.gateway.lookup(ctx, index, child)
		unsent := false
		if errors.Is(err, errChildUnknown) {
			// The gateway never recorded the reservation (a crash before the
			// POST, or a refused transport). A cancel is always sent again
			// under its reserved key; a submit only while every gate that
			// allowed it still holds. Otherwise the child is dropped unrecorded
			// and its sequence number stays consumed, so the key is never reused.
			if e.mayResend(index, child, now) {
				outcome, err = e.gateway.send(index, child)
			} else {
				e.warning("dropping unsent reservation " + child.Key + ": no longer allowed")
				s.Pending, unsent, err = nil, true, nil
				if err := e.save(*s); err != nil {
					return err
				}
			}
		}
		if !unsent {
			if err != nil || outcome.Key != child.Key || (outcome.Status != exec.StatusAccepted && outcome.Status != exec.StatusRefused) {
				e.warning("waiting for definitive gateway outcome for " + child.Key)
				return nil
			}
			if err := e.record(index, child, outcome.Status, now); err != nil {
				return err
			}
		}
	}
	legs := e.legs()
	fresh := book != nil
	if e.clock != nil {
		fresh = e.usable(book, now)
	}
	var bid, ask int64
	if fresh {
		bid, ask = decimal(book.Bid).Num().Int64(), decimal(book.Ask).Num().Int64()
	}
	previous := [3]levelLeg{*legs[0], *legs[1], *legs[2]}
	updated := previous
	var openAtGateway, readMissing [3]bool
	statusMissing := false
	for i := range updated {
		leg := &updated[i]
		if leg.Working == "" {
			continue
		}
		if e.gateway == nil {
			openAtGateway[i] = true
			if fresh && (i != entryLeg || now.Before(p.Expires)) && ((i == entryLeg && ask <= leg.Price) || (i != entryLeg && bid >= leg.Price)) {
				leg.Filled = leg.Base + leg.Quantity
				leg.Working = ""
			}
			continue
		}
		view, terminal, err := e.gateway.status(ctx, i, leg.Root, leg.Base)
		if err != nil {
			statusMissing, readMissing[i] = true, true
			continue
		}
		openAtGateway[i] = view.Order != nil
		if view.FilledQty < leg.Filled || view.FilledQty > leg.Base+leg.Quantity ||
			(view.Order != nil && (view.Order.Key != leg.Working || view.Order.Price != leg.Price || view.Order.Qty != leg.Quantity)) {
			return errors.New("level gateway status disagrees with journal")
		}
		leg.Filled = view.FilledQty
		if view.Order == nil && (terminal || view.FilledQty == leg.Base+leg.Quantity) {
			leg.Working = ""
		}
	}
	for i, leg := range legs {
		*leg = updated[i]
	}
	open := s.Entry.Filled - s.Target.Filled - s.Stop.Filled
	if open < 0 {
		return errors.New("level exit fills exceed entry fills")
	}
	triggeredNow := fresh && open > 0 && bid <= p.Stop && !s.Triggered
	s.Triggered = s.Triggered || triggeredNow
	if previous != updated || triggeredNow {
		if err := e.save(*s); err != nil {
			return err
		}
	}
	if e.clock != nil {
		now = e.clock()
		fresh = e.usable(book, now)
	}
	for _, index := range []int{entryLeg, targetLeg} {
		leg := legs[index]
		cancelDue := s.Triggered || (index == entryLeg && (!now.Before(p.Expires) || s.Superseded))
		// The first cancel can proceed during a read outage. A refused
		// cancel needs fresh evidence of that same open order before retry.
		canCancel := openAtGateway[index] || (readMissing[index] && leg.CancelRefusals == 0)
		if cancelDue && leg.Working != "" && !leg.CancelSent && canCancel &&
			leg.CancelRefusals < 3 && !now.Before(leg.RetryCancelAt) {
			if err := e.act(ctx, index, exec.ActCancel, 0, 0, now); err != nil || s.Pending != nil {
				return err
			}
		}
	}
	if statusMissing {
		e.warning("waiting for reconciled gateway status")
		return nil
	}
	for _, leg := range legs {
		if leg.Working != "" && leg.CancelSent && leg.Filled < leg.Base+leg.Quantity {
			e.warning("waiting for authoritative terminal quantity for " + leg.Working)
		}
	}
	switch {
	case s.Entry.Seq == 0 && s.Superseded:
		s.Done = true
		return e.save(*s)
	case s.Entry.Seq == 0 && now.Before(p.Expires):
		// A quote at or through the invalidation price voids the plan's
		// buy zone; a version not confirmed as newest never triggers.
		e.wants = fresh && ask <= p.TriggerPrice && ask > p.Invalidation && e.planCurrent(now)
		if e.wants {
			e.wantBook = book
		}
	case s.Entry.Working == "" && s.Target.Working == "" && s.Stop.Working == "" && open == 0:
		s.Done = true
		return e.save(*s)
	case s.Triggered:
		if s.Stop.Seq != 0 && s.Stop.Working == "" && open > 0 {
			return e.residual("stop terminal or refused with shares remaining")
		}
		if open > 0 && s.Entry.Working == "" && s.Target.Working == "" &&
			s.Stop.Seq == 0 && fresh && bid >= e.stopFloor() && bid == exec.FloorTick(bid) {
			if e.gateway != nil && !now.Before(e.mandates[stopLeg].ExpiresAt) {
				return e.residual("stop requires fresh authorization for remaining shares")
			}
			return e.act(ctx, stopLeg, exec.ActSubmit, open, min(bid, p.Stop), now)
		}
	case open > 0 && s.Target.Working == "":
		in := e.mandates[targetLeg]
		if e.gateway != nil && (s.Target.SubmitRefused || !now.Before(in.ExpiresAt) ||
			open > in.TargetQty()-s.Target.SubmittedQty ||
			open > (in.MaxNotionalKRW-s.Target.SubmittedNotional)/p.Target) {
			return e.residual("target requires fresh authorization for remaining shares")
		}
		return e.act(ctx, targetLeg, exec.ActSubmit, open, p.Target, now)
	}
	return nil
}

// submitEntry sends the plan's entry at its order price lower bound. Only the
// ranker calls it, after every wanting plan passed the account limits.
func (e *levelExecutor) submitEntry(ctx context.Context, now time.Time) error {
	e.wants = false
	p := e.state.Plan
	return e.act(ctx, entryLeg, exec.ActSubmit, p.Quantity, p.Buy, now)
}

func (e *levelExecutor) act(ctx context.Context, index int, action string, quantity, price int64, now time.Time) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s, leg := &e.state, e.legs()[index]
	in := e.mandates[index]
	if e.gateway != nil && action != exec.ActCancel &&
		(!now.Before(in.ExpiresAt) || quantity > in.TargetQty() || quantity > in.MaxNotionalKRW/price ||
			(in.Side == exec.Buy && price > in.Cap()) || (in.Side == exec.Sell && price < in.Cap())) {
		return errors.New("level action outside gateway mandate")
	}
	leg.Seq++
	child := exec.Child{Action: action, IntentID: in.IntentID, Key: fmt.Sprintf("%s:%d:%d", s.Plan.key(), index, leg.Seq), Qty: quantity, Price: price}
	if action != exec.ActSubmit {
		child.TargetKey = leg.Working
	}
	status := exec.StatusAccepted
	if e.gateway != nil {
		s.Pending = &child
		if err := e.save(*s); err != nil {
			return err
		}
		outcome, err := e.gateway.send(index, child)
		if err != nil || outcome.Key != child.Key || (outcome.Status != exec.StatusAccepted && outcome.Status != exec.StatusRefused) {
			e.warning("waiting for definitive gateway outcome for " + child.Key)
			return nil
		}
		status = outcome.Status
	}
	return e.record(index, child, status, now)
}

func (e *levelExecutor) warning(message string) {
	if message != e.lastWarning {
		fmt.Fprintf(e.warn, "stratrun: level %s: %s\n", e.state.Plan.Symbol, message)
		e.lastWarning = message
	}
}

func (e *levelExecutor) residual(reason string) error {
	if e.state.Residual != reason {
		e.state.Residual = reason
		if err := e.save(e.state); err != nil {
			return err
		}
	}
	e.warning(reason)
	return nil
}

func (e *levelExecutor) record(index int, child exec.Child, status string, now time.Time) error {
	s, leg := &e.state, e.legs()[index]
	if child.Action == exec.ActCancel {
		if status == exec.StatusAccepted {
			leg.CancelSent = true
			if e.gateway == nil {
				leg.Working = ""
			}
		} else {
			leg.CancelRefusals++
			leg.RetryCancelAt = now.Add(5 * time.Second)
			if leg.CancelRefusals >= 3 {
				e.warning("cancel retries exhausted for " + child.TargetKey)
			}
		}
	} else if status == exec.StatusAccepted {
		leg.Root = child.Key
		leg.Working, leg.Base, leg.Quantity, leg.Price = child.Key, leg.Filled, child.Qty, child.Price
		leg.CancelSent, leg.CancelRefusals, leg.RetryCancelAt = false, 0, time.Time{}
		leg.SubmittedQty += child.Qty
		leg.SubmittedNotional += child.Qty * child.Price
	} else {
		leg.SubmitRefused = true
	}
	s.Pending = nil
	if err := e.save(*s); err != nil {
		return err
	}
	return e.log.Encode(struct {
		Strategy string     `json:"strategy"`
		PlanID   string     `json:"plan_id"`
		Version  int64      `json:"version"`
		Dry      bool       `json:"dry_run"`
		Status   string     `json:"status"`
		Child    exec.Child `json:"child"`
	}{"level", s.Plan.ID, s.Plan.Version, e.gateway == nil, status, child})
}

func runLevel(ctx context.Context, opts options, input io.Reader, output, stderr io.Writer) error {
	switch opts.mode {
	case "dry":
	case "mock", "shadow":
		if opts.redisURL == "" || opts.journal == "" || opts.mandate == "" || opts.gatewayTokenEnv == "" {
			return errors.New("level mock/shadow requires Redis, gateway URL and token, mandate bundle and journal directory")
		}
	case "live":
		if !opts.allowLive {
			return errors.New("live requires -allow-live")
		}
		return errors.New("level live requires a KRX live gateway mandate and E1 route")
	default:
		return errors.New("unknown mode")
	}
	plans, retained, unconfirmed, err := startupLevelPlans(ctx, opts, stderr)
	if err != nil {
		return err
	}
	if len(plans) == 0 {
		return nil
	}
	var executors = map[Instrument]*levelExecutor{}
	var ordered []*levelExecutor
	var streams []string
	var bundles []levelMandate
	if opts.mode != "dry" {
		bundles, err = readLevelMandates(opts.mandate)
		if err != nil {
			return err
		}
	}
	log := json.NewEncoder(output)
	for _, p := range plans {
		e := &levelExecutor{state: levelState{Plan: p}, log: log, warn: stderr, save: func(levelState) error { return nil }, maxAge: opts.maxAge}
		if opts.mode != "dry" {
			e.clock = time.Now
			closeJournal, err := bindLevelExecutor(e, opts, bundles)
			if err != nil {
				return fmt.Errorf("level %s: %w", p.Symbol, err)
			}
			defer closeJournal()
			if retained[p.Symbol] && !e.state.Superseded {
				e.state.Superseded = true
				if err := e.save(e.state); err != nil {
					return err
				}
			}
			switch {
			case unconfirmed:
				e.currentUntil = time.Now() // no entry until a refresh confirms the version
			case opts.plansRefresh > 0:
				e.currentUntil = time.Now().Add(3 * opts.plansRefresh)
			}
		}
		executors[p.Instrument] = e
		ordered = append(ordered, e)
		streams = append(streams, "book:kis:"+p.Symbol)
	}
	ranker := &levelRanker{limit: opts.accountLimit, executors: ordered}
	if opts.redisURL != "" {
		ranker.clock = time.Now
	}
	var groupAt time.Time
	handle := func(event feedEvent) error {
		book := event.book
		if book == nil {
			return nil
		}
		e := executors[book.Instrument]
		if e == nil {
			return nil
		}
		received := event.bookReceived
		if received.IsZero() {
			received = book.At
		}
		// A duplicate or a replay after a reconnect is never a new trigger.
		if !received.After(e.lastBook) {
			return nil
		}
		// This strategy currently works whole-won KRX limit prices.
		for _, value := range []string{book.Bid, book.Ask} {
			price := positive(value)
			if price == nil || !price.IsInt() || !price.Num().IsInt64() || price.Num().Int64() > 10_000_000 {
				return errors.New("invalid KRX book price")
			}
		}
		e.lastBook = received
		if opts.redisURL == "" {
			// Replay: plans triggered by quotes received at one instant rank together.
			if !groupAt.IsZero() && !received.Equal(groupAt) {
				if err := ranker.admit(ctx, groupAt); err != nil {
					return err
				}
			}
			groupAt = received
			if event.bookEmpty || !e.usable(book, received) {
				book = nil
			}
			return e.step(ctx, received, book)
		}
		return e.redisBook(ctx, event, time.Now())
	}
	if opts.redisURL == "" {
		if err := readJSONL(ctx, opts.planMarket(), input, handle); err != nil {
			return err
		}
		return ranker.admit(ctx, groupAt)
	}
	slices.Sort(streams)
	refresh := newLevelRefresher(opts, ordered, stderr)
	return runLevelRedis(ctx, opts.redisURL, streams, handle, func() {
		for _, e := range ordered {
			e.dropBook()
		}
	}, func() error {
		now := time.Now()
		refresh.poll(ctx, now)
		for _, e := range ordered {
			if err := e.tick(ctx, now); err != nil {
				return err
			}
		}
		return ranker.admit(ctx, now)
	}, func() error { return ranker.admit(ctx, time.Now()) })
}

// dropBook invalidates the cached quote and any entry it made wanted.
func (e *levelExecutor) dropBook() { e.book, e.wants, e.wantBook = nil, false, nil }

// redisBook applies one live book: an empty or unusable book invalidates the
// cache and a pending entry signal; a usable one is stepped.
func (e *levelExecutor) redisBook(ctx context.Context, event feedEvent, now time.Time) error {
	if event.bookEmpty || !e.usable(event.book, now) {
		e.dropBook()
		return nil
	}
	e.book = event.book
	return e.step(ctx, now, event.book)
}

func (e *levelExecutor) tick(ctx context.Context, now time.Time) error {
	book := e.book
	if e.gateway == nil || !e.usable(book, now) {
		book = nil
	}
	return e.step(ctx, now, book)
}

// startupLevelPlans loads the plan batch and joins it with the journals. In
// mock and shadow a plan source failure must not stop the management of
// journaled orders and positions: the journaled plans then run unconfirmed
// (exits, cancels and expiry continue; no new entry until a refresh confirms
// the version). With nothing journaled the failure is returned.
func startupLevelPlans(ctx context.Context, opts options, stderr io.Writer) ([]levelPlan, map[string]bool, bool, error) {
	plans, skipped, err := loadLevelPlans(ctx, opts)
	var unread error
	switch {
	case err == nil:
	case opts.mode == "dry" && errors.Is(err, errNoBatch):
		err = nil
	case opts.mode == "dry":
		return nil, nil, false, err
	default:
		// An empty answer (no_batch) proves nothing about a watched plan, so
		// like an outage it leaves journaled plans running, unconfirmed.
		unread, plans, skipped = err, nil, nil
		fmt.Fprintf(stderr, "stratrun: level plans unavailable, managing journaled plans only: %v\n", err)
	}
	for _, reason := range skipped {
		fmt.Fprintf(stderr, "stratrun: level plan %s\n", reason)
	}
	retained := map[string]bool{}
	if opts.mode != "dry" {
		var resolveErr error
		if plans, retained, resolveErr = resolveLevelJournals(opts.journal, plans, unread == nil, stderr); resolveErr != nil {
			return nil, nil, false, resolveErr
		}
		if unread != nil && len(plans) == 0 {
			if errors.Is(unread, errNoBatch) {
				return nil, nil, false, nil // nothing stored yet and nothing journaled
			}
			return nil, nil, false, unread
		}
	}
	return plans, retained, unread != nil, nil
}
