package stratruncmd

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"slices"
	"time"

	"github.com/mgh3326/fillwire/internal/exec"
	"github.com/mgh3326/fillwire/internal/jsonx"
)

type levelPlan struct {
	Instrument
	ID       string    `json:"plan_id"`
	Version  int64     `json:"version"`
	Quantity int64     `json:"quantity"`
	Buy      int64     `json:"buy_limit_krw"`
	Target   int64     `json:"sell_target_krw"`
	Stop     int64     `json:"stop_price_krw"`
	Slippage int64     `json:"max_slippage_bps"`
	Expires  time.Time `json:"expires_at"`
}

func (p levelPlan) key() string {
	return fmt.Sprintf("level:%x", sha256.Sum256(fmt.Appendf(nil, "%s:%d", p.ID, p.Version)))
}

func (p levelPlan) stopFloor() int64 {
	return exec.CeilTick((p.Stop*(10000-p.Slippage) + 9999) / 10000)
}

func loadLevelPlans(ctx context.Context, opts options) ([]levelPlan, error) {
	var token string
	if opts.plansURL != "" {
		u, err := url.Parse(opts.plansURL)
		if err != nil || u.EscapedPath() != "/trading/api/level-plans" || u.RawQuery != "" || u.ForceQuery {
			return nil, errors.New("invalid level plans endpoint")
		}
		if opts.registryTokenEnv != "" {
			token = os.Getenv(opts.registryTokenEnv)
			if token == "" {
				return nil, errors.New("registry token environment variable is unset")
			}
		}
	}
	data, err := readRegistry(ctx, opts.plansURL, opts.plansFixture, token)
	if err != nil {
		return nil, err
	}
	var file struct {
		Plans []levelPlan `json:"plans"`
	}
	if jsonx.DecodeStrict(data, &file) != nil || file.Plans == nil {
		return nil, errors.New("invalid level plans JSON")
	}
	symbols, ids := map[string]bool{}, map[string]bool{}
	for _, p := range file.Plans {
		if p.Market != "kr" || p.Venue != "KRX" || !p.Instrument.valid() ||
			p.ID == "" || len(p.ID) > 128 || p.Version <= 0 || p.Quantity < 1 || p.Quantity > 1_000_000 ||
			p.Stop < 1 || p.Stop >= p.Buy || p.Buy >= p.Target || p.Target > 10_000_000 ||
			p.Buy != exec.FloorTick(p.Buy) || p.Target != exec.FloorTick(p.Target) || p.Stop != exec.FloorTick(p.Stop) ||
			p.Slippage < 0 || p.Slippage > 500 || p.Expires.IsZero() {
			return nil, errors.New("invalid KRX level plan")
		}
		if symbols[p.Symbol] || ids[p.ID] {
			return nil, errors.New("duplicate level plan symbol or ID")
		}
		symbols[p.Symbol], ids[p.ID] = true, true
	}
	return file.Plans, nil
}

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
	Seen                map[string]int64
}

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
}

func (e *levelExecutor) legs() [3]*levelLeg {
	return [3]*levelLeg{&e.state.Entry, &e.state.Target, &e.state.Stop}
}

func (e *levelExecutor) step(ctx context.Context, now time.Time, book *Book) error {
	s, p := &e.state, e.state.Plan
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
		if err != nil {
			e.warning("waiting for definitive gateway outcome for " + child.Key)
			return nil
		}
		if err := e.record(index, child, outcome.Status, now); err != nil {
			return err
		}
	}
	legs := e.legs()
	fresh := book != nil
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
		fresh = book != nil && now.Sub(book.At) >= 0 && now.Sub(book.At) <= e.maxAge
	}
	for _, index := range []int{entryLeg, targetLeg} {
		leg := legs[index]
		cancelDue := s.Triggered || (index == entryLeg && !now.Before(p.Expires))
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
	case s.Entry.Seq == 0 && now.Before(p.Expires):
		if fresh && ask <= p.Buy {
			return e.act(ctx, entryLeg, exec.ActSubmit, p.Quantity, p.Buy, now)
		}
	case s.Entry.Working == "" && s.Target.Working == "" && s.Stop.Working == "" && open == 0:
		s.Done = true
		return e.save(*s)
	case s.Triggered:
		if s.Stop.Seq != 0 && s.Stop.Working == "" && open > 0 {
			return e.residual("stop terminal or refused with shares remaining")
		}
		if open > 0 && s.Entry.Working == "" && s.Target.Working == "" &&
			s.Stop.Seq == 0 && fresh && bid >= p.stopFloor() && bid == exec.FloorTick(bid) {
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
	plans, err := loadLevelPlans(ctx, opts)
	if err != nil {
		return err
	}
	if opts.mode != "dry" {
		if err := checkLevelCoverage(opts.journal, plans); err != nil {
			return err
		}
	}
	if len(plans) == 0 {
		return nil
	}
	executors := map[Instrument]*levelExecutor{}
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
		e := &levelExecutor{state: levelState{Plan: p}, log: log, warn: stderr, save: func(levelState) error { return nil }}
		if opts.mode != "dry" {
			e.clock, e.maxAge = time.Now, opts.maxAge
			closeJournal, err := bindLevelExecutor(e, opts, bundles)
			if err != nil {
				return fmt.Errorf("level %s: %w", p.Symbol, err)
			}
			defer closeJournal()
		}
		executors[p.Instrument] = e
		ordered = append(ordered, e)
		streams = append(streams, "book:kis:"+p.Symbol)
	}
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
			if age := received.Sub(book.At); event.bookEmpty || age < 0 || age > opts.maxAge {
				book = nil
			}
			return e.step(ctx, received, book)
		}
		if event.bookEmpty {
			e.book = nil
			return nil
		}
		now := time.Now()
		if age := now.Sub(book.At); age < 0 || age > opts.maxAge {
			e.book = nil
			return nil
		}
		e.book = book
		return e.step(ctx, now, book)
	}
	if opts.redisURL == "" {
		return readJSONL(ctx, input, handle)
	}
	slices.Sort(streams)
	return runLevelRedis(ctx, opts.redisURL, streams, handle, func() {
		for _, e := range ordered {
			e.book = nil
		}
	}, func() error {
		for _, e := range ordered {
			now := time.Now()
			if err := e.tick(ctx, now, opts.maxAge); err != nil {
				return err
			}
		}
		return nil
	})
}

func (e *levelExecutor) tick(ctx context.Context, now time.Time, maxAge time.Duration) error {
	book := e.book
	if e.gateway == nil || (book != nil && now.Sub(book.At) > maxAge) {
		book = nil
	}
	return e.step(ctx, now, book)
}
