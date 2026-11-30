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
	Base, Quantity, Price, Filled int64
	CancelSent                    bool
}

type levelState struct {
	Plan                levelPlan
	Entry, Target, Stop levelLeg
	Triggered, Done     bool
	Pending             *exec.Child
	MandateIDs          [3]string
	Seen                map[string]int64
}

type levelGateway interface {
	send(int, exec.Child) (exec.Outcome, error)
	status(context.Context, int, string) (exec.View, bool, error)
}

const (
	entryLeg = iota
	targetLeg
	stopLeg
)

type levelExecutor struct {
	state      levelState
	mandates   [3]exec.Intent
	gateway    levelGateway
	save       func(levelState) error
	log        *json.Encoder
	lastBook   time.Time
	book       *Book
	warn       io.Writer
	readFailed bool
	clock      func() time.Time
	maxAge     time.Duration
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
		return fmt.Errorf("child %s requires gateway reconciliation", s.Pending.Key)
	}
	legs := e.legs()
	fresh := book != nil
	var bid, ask int64
	if fresh {
		bid, ask = decimal(book.Bid).Num().Int64(), decimal(book.Ask).Num().Int64()
	}
	if fresh && s.Entry.Filled > s.Target.Filled && bid <= p.Stop && !s.Triggered {
		s.Triggered = true
		if err := e.save(*s); err != nil {
			return err
		}
	}
	// Safety actions also run while the feed is silent or status is delayed.
	if s.Entry.Working != "" && !s.Entry.CancelSent && (s.Triggered || !now.Before(p.Expires)) {
		if err := e.act(ctx, entryLeg, exec.ActCancel, 0, 0, now); err != nil {
			return err
		}
	}
	if s.Triggered && s.Target.Working != "" && !s.Target.CancelSent {
		if err := e.act(ctx, targetLeg, exec.ActCancel, 0, 0, now); err != nil {
			return err
		}
	}
	previous := [3]levelLeg{*legs[0], *legs[1], *legs[2]}
	updated := previous
	for i := range updated {
		leg := &updated[i]
		if leg.Working == "" {
			continue
		}
		if e.gateway == nil {
			if fresh && ((i == entryLeg && ask <= leg.Price) || (i != entryLeg && bid >= leg.Price)) {
				leg.Filled = leg.Base + leg.Quantity
				leg.Working = ""
			}
			continue
		}
		view, terminal, err := e.gateway.status(ctx, i, leg.Root)
		if err != nil {
			if !e.readFailed {
				fmt.Fprintf(e.warn, "stratrun: level %s waiting for reconciled gateway status\n", p.Symbol)
			}
			e.readFailed = true
			return nil
		}
		if view.FilledQty < leg.Filled || view.FilledQty > leg.Base+leg.Quantity ||
			(view.Order != nil && (view.Order.Key != leg.Working || view.Order.Price != leg.Price || view.Order.Qty != leg.Quantity)) {
			return errors.New("level gateway status disagrees with journal")
		}
		leg.Filled = view.FilledQty
		if view.Order == nil && (terminal || view.FilledQty == leg.Base+leg.Quantity) {
			leg.Working = ""
		}
	}
	e.readFailed = false
	for i, leg := range legs {
		*leg = updated[i]
	}
	open := s.Entry.Filled - s.Target.Filled - s.Stop.Filled
	if open < 0 {
		return errors.New("level exit fills exceed entry fills")
	}
	if fresh && open > 0 && bid <= p.Stop && !s.Triggered {
		// The first fill can become visible on the same book that hits
		// the stop. Persist the trigger before considering a target sell.
		s.Triggered = true
		if err := e.save(*s); err != nil {
			return err
		}
		return e.step(ctx, now, book)
	}
	if previous != updated {
		if err := e.save(*s); err != nil {
			return err
		}
	}
	if e.clock != nil {
		now = e.clock()
		fresh = book != nil && now.Sub(book.At) >= 0 && now.Sub(book.At) <= e.maxAge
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
		if open > 0 && s.Entry.Working == "" && s.Target.Working == "" &&
			s.Stop.Seq == 0 && fresh && bid >= p.stopFloor() && bid == exec.FloorTick(bid) {
			return e.act(ctx, stopLeg, exec.ActSubmit, open, min(bid, p.Stop), now)
		}
	case open > 0 && s.Target.Working == "":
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
			return fmt.Errorf("child %s uncertain; reconcile at gateway", child.Key)
		}
		status = outcome.Status
	}
	if action == exec.ActCancel {
		leg.CancelSent = true
		if e.gateway == nil {
			leg.Working = ""
		}
	} else if status == exec.StatusAccepted {
		leg.Root = child.Key
		leg.Working, leg.Base, leg.Quantity, leg.Price = child.Key, leg.Filled, quantity, price
		leg.CancelSent = false
	}
	if status == exec.StatusRefused && action != exec.ActCancel {
		// Keep the reservation and prevent a restart from issuing replacement
		// risk against a refused mandate.
		return fmt.Errorf("level child %s refused by gateway", child.Key)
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
	if err != nil || len(plans) == 0 {
		return err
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
		if event.bookEmpty {
			e.book = nil
			return nil
		}
		if e.gateway == nil && opts.redisURL == "" {
			return e.step(ctx, received, book)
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
	return readRedisStreams(ctx, opts.redisURL, streams, handle, func() error {
		for _, e := range ordered {
			now := time.Now()
			book := e.book
			if book != nil && now.Sub(book.At) > opts.maxAge {
				book = nil
			}
			if err := e.step(ctx, now, book); err != nil {
				return err
			}
		}
		return nil
	})
}
