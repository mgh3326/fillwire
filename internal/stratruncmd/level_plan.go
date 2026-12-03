package stratruncmd

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/mgh3326/fillwire/internal/exec"
	"github.com/mgh3326/fillwire/internal/netpolicy"
)

type v3LevelPlan struct {
	row planRowV2
	levelPlan
	minBidDepth int64
}

func compileV3LevelPlan(row planRowV2) (v3LevelPlan, bool) {
	p := v3LevelPlan{row: row, levelPlan: levelPlan{
		Instrument: Instrument{levelPlansMarket, row.Venue, row.Symbol},
		Session:    row.Session, Version: row.PlanVersion,
	}}
	if row.State != "active" || row.V2Source != "stored" || row.AccountType != "mock" || !row.MockOnly ||
		row.Horizon != "short" || row.QuoteCurrency != "KRW" || row.Venue != "KRX" ||
		row.Session != "krx_regular" || !p.Instrument.valid() ||
		row.Expiry == nil || row.Expiry.IsZero() || row.Trigger == nil || row.OrderPrice == nil {
		return p, false
	}
	p.Expires = *row.Expiry
	params := row.Trigger.Params
	seconds, err := strconv.ParseInt(params["max_quote_age_seconds"], 10, 32)
	if err != nil || seconds < 1 || params["session"] != row.Session || params["venue"] != row.Venue {
		return p, false
	}
	p.MaxQuoteAge = time.Duration(seconds) * time.Second
	var quantityOK, lowerOK, upperOK bool
	p.Quantity, quantityOK = wholeWon(row.Quantity)
	p.Buy, lowerOK = wholeWon(&row.OrderPrice.LowerBound)
	p.BuyMax, upperOK = wholeWon(&row.OrderPrice.UpperBound)
	if !quantityOK || !lowerOK || !upperOK || p.Buy > p.BuyMax {
		return p, false
	}
	number := func(key string) int64 {
		value := params[key]
		n, _ := wholeWon(&value)
		return n
	}
	switch row.Side {
	case "buy":
		p.TriggerPrice = number("price")
		return p, row.Trigger.Kind == "ask_at_or_below" && row.OrderPrice.Method == "limit_at_plan" &&
			p.TriggerPrice == p.Buy
	case "reduce":
		p.Target, p.Stop, p.minBidDepth = number("target_price"), number("stop_price"), number("min_bid_depth")
		return p, row.Trigger.Kind == "bid_target_or_stop" && row.OrderPrice.Method == "limit_at_bid" &&
			p.Buy <= p.Stop && p.Stop < p.Target && p.Target == p.BuyMax && p.minBidDepth > 0
	}
	return p, false
}

func (p v3LevelPlan) trigger(event feedEvent, now time.Time, maxAge time.Duration) (string, int64) {
	if !now.Before(p.Expires) || !inSession(p.Session, now) ||
		!quoteUsable(p.levelPlan, event.book, now, maxAge) {
		return "", 0
	}
	book := event.book
	if p.row.Side == "buy" {
		if ask, ok := wholeWon(&book.Ask); ok && event.bookAskDepth > 0 && ask <= p.TriggerPrice {
			return "entry", p.Buy
		}
		return "", 0
	}
	bid, ok := wholeWon(&book.Bid)
	if !ok || event.bookBidDepth <= 0 {
		return "", 0
	}
	switch {
	case bid <= p.Stop:
		return "stop", max(bid, p.Buy)
	case bid >= p.Target && event.bookBidDepth >= p.minBidDepth:
		return "target", p.Target
	default:
		return "", 0
	}
}

// A marker is durable before the HTTP call. A crash, timeout or unknown response
// consumes the local attempt, including after a restart with the same directory.
func reserveLevelPlanChild(dir, key string) (bool, error) {
	f, err := os.OpenFile(filepath.Join(dir, key), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if errors.Is(err, os.ErrExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if err = errors.Join(f.Sync(), f.Close()); err != nil {
		return false, err
	}
	return true, syncLevelPlanJournal(dir)
}

func syncLevelPlanJournal(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	return errors.Join(d.Sync(), d.Close())
}

type v3PlanLeg struct {
	symbol  string
	version int64
	leg     string
}

type levelPlanRunner struct {
	at         *levelPlanAT
	now        func() time.Time
	maxAge     time.Duration
	journal    string
	log        *json.Encoder
	warn       io.Writer
	day        string
	handled    map[v3PlanLeg]bool
	issued     map[v3PlanLeg]levelIssuedIntent
	retryAt    map[v3PlanLeg]time.Time
	superseded map[string]int64
}

func (r *levelPlanRunner) handle(ctx context.Context, p v3LevelPlan, event feedEvent) error {
	now := r.now()
	day := now.In(krxZone).Format(time.DateOnly)
	if day != r.day {
		r.day = day
		r.handled = make(map[v3PlanLeg]bool)
		r.issued = make(map[v3PlanLeg]levelIssuedIntent)
		r.retryAt = make(map[v3PlanLeg]time.Time)
	}
	key := v3PlanLeg{p.Symbol, p.Version, ""}
	if p.Version <= r.superseded[p.Symbol] {
		return nil
	}
	leg, price := p.trigger(event, now, r.maxAge)
	if leg == "" {
		return nil
	}
	key.leg = leg
	if r.handled[key] || now.Before(r.retryAt[key]) {
		return nil
	}
	if r.at == nil || p.row.Side == "reduce" {
		r.handled[key] = true
		outcome := "shadow"
		if r.at != nil {
			outcome = "sellable_unproven"
		}
		return r.log.Encode(struct {
			Strategy string `json:"strategy"`
			Symbol   string `json:"symbol"`
			Version  int64  `json:"plan_version"`
			Leg      string `json:"leg"`
			Price    int64  `json:"limit_price_krw"`
			Outcome  string `json:"outcome"`
		}{"level_plan", p.Symbol, p.Version, leg, price, outcome})
	}
	intent, issued := r.issued[key]
	if !issued {
		r.retryAt[key] = now.Add(time.Second)
		var err error
		intent, err = r.at.issue(ctx, p.row, levelIssueBody{})
		if err != nil {
			fmt.Fprintf(r.warn, "stratrun: level_plan %s issue: %v\n", p.Symbol, err)
			return nil
		}
		if intent.Status == "refused" {
			if intent.Reason == "plan_version_stale" {
				r.superseded[p.Symbol] = p.Version
			}
			fmt.Fprintf(r.warn, "stratrun: level_plan %s issue refused: %s\n", p.Symbol, intent.Reason)
			return nil
		}
	}
	now = r.now()
	if intent.Expires.After(p.Expires) || intent.Expires.In(krxZone).Format(time.DateOnly) != day ||
		intent.Quantity > p.Quantity || intent.Limit != price ||
		exec.FloorTick(price) != price {
		return errors.New("level_plan issued intent does not match the triggered plan")
	}
	if !now.Before(intent.Expires) {
		fmt.Fprintf(r.warn, "stratrun: level_plan %s child %s expired before submit\n", p.Symbol, intent.Key)
		r.handled[key] = true
		delete(r.issued, key)
		return nil
	}
	r.issued[key] = intent
	delete(r.retryAt, key)
	if currentLeg, _ := p.trigger(event, now, r.maxAge); currentLeg != leg {
		return nil
	}
	reserved, err := reserveLevelPlanChild(r.journal, intent.Key)
	if err != nil {
		return fmt.Errorf("level_plan child journal: %w", err)
	}
	if !reserved {
		r.retryAt[key] = now.Add(time.Second)
		return nil
	}
	now = r.now()
	if currentLeg, _ := p.trigger(event, now, r.maxAge); currentLeg != leg || !now.Before(intent.Expires) {
		if err := os.Remove(filepath.Join(r.journal, intent.Key)); err != nil {
			return fmt.Errorf("release unused level_plan child reservation: %w", err)
		}
		return syncLevelPlanJournal(r.journal)
	}
	r.handled[key] = true
	delete(r.issued, key)
	if err := r.at.submit(ctx, intent, price); err != nil {
		fmt.Fprintf(r.warn, "stratrun: level_plan %s child %s: %v\n", p.Symbol, intent.Key, err)
		return nil
	}
	fmt.Fprintf(r.warn, "stratrun: level_plan %s child %s accepted\n", p.Symbol, intent.Key)
	return nil
}

func runLevelPlan(ctx context.Context, opts options, input io.Reader, output, stderr io.Writer) error {
	if (opts.plansURL == "") == (opts.plansFixture == "") || opts.plansRefresh <= 0 ||
		opts.registry != "" || opts.fixture != "" || opts.mandate != "" || opts.allowLive || opts.accountLimit != 0 {
		return errors.New("level_plan requires one level plan source and a positive refresh interval")
	}
	r := levelPlanRunner{now: time.Now, maxAge: opts.maxAge, journal: opts.journal,
		log: json.NewEncoder(output), warn: stderr, superseded: make(map[string]int64)}
	switch opts.mode {
	case "dry", "shadow":
		if opts.confirm {
			return errors.New("level_plan -confirm requires -mode mock")
		}
	case "mock":
		if !opts.confirm || opts.redisURL == "" || opts.plansURL == "" || opts.journal == "" {
			return errors.New("level_plan mock requires -confirm, Redis, level plans URL and a shared journal directory")
		}
		stat, err := os.Stat(opts.journal)
		if err != nil || !stat.IsDir() {
			return errors.New("level_plan requires an existing journal directory")
		}
		r.at, err = newLevelPlanAT(opts.gateway, os.Getenv(opts.gatewayTokenEnv))
		if err != nil {
			return err
		}
		defer r.at.http.CloseIdleConnections()
	default:
		return errors.New("level_plan supports shadow, dry and confirmed mock modes")
	}

	var plans map[Instrument]v3LevelPlan
	var streams []string
	var next time.Time
	refresh := func() error {
		next = time.Now().Add(opts.plansRefresh)
		plans = make(map[Instrument]v3LevelPlan)
		data, err := readLevelPlanRows(ctx, opts)
		if err != nil {
			return err
		}
		rows, _, err := decodeLevelPlanRows(data)
		if errors.Is(err, errNoBatch) {
			streams = nil
			return nil
		}
		if err != nil {
			return err
		}
		streams = nil
		for _, row := range rows {
			if p, ok := compileV3LevelPlan(row); ok {
				plans[p.Instrument] = p
				streams = append(streams, "book:kis:"+p.Symbol)
			}
		}
		slices.Sort(streams)
		return nil
	}
	handle := func(event feedEvent) error {
		if event.book != nil {
			if p, ok := plans[event.book.Instrument]; ok {
				return r.handle(ctx, p, event)
			}
		}
		return nil
	}
	if opts.redisURL == "" {
		if err := refresh(); err != nil {
			return err
		}
		return readJSONL(ctx, input, func(event feedEvent) error {
			r.now = func() time.Time { return event.bookReceived }
			return handle(event)
		})
	}
	if err := netpolicy.ValidateRedisURL(opts.redisURL); err != nil {
		return err
	}
	refreshFeed := func() {
		if err := refresh(); err != nil {
			fmt.Fprintf(stderr, "stratrun: level_plan refresh: %v\n", err)
		}
	}
	refreshFeed()
	changed := errors.New("level_plan subscriptions changed")
	var cursors sync.Map
	for ctx.Err() == nil {
		current := slices.Clone(streams)
		err := runLevelFeed(ctx, func(ctx context.Context, deliver func(feedEvent) error) error {
			return readRedisStreamsFrom(ctx, opts.redisURL, current, &cursors, deliver)
		}, func(event feedEvent) error {
			if event.redisError != nil {
				fmt.Fprintf(stderr, "stratrun: level_plan: %v\n", event.redisError)
			} else if err := handle(event); err != nil {
				return err
			}
			// Commit a cursor only after the consumer has handled the event.
			// A refresh can cancel the reader with events still queued.
			cursors.Store(event.redisStream, event.redisID)
			return nil
		}, func() {}, func() error {
			if !time.Now().Before(next) {
				refreshFeed()
				if !slices.Equal(current, streams) {
					return changed
				}
			}
			return nil
		}, func() error { return nil }, time.Second)
		if !errors.Is(err, changed) {
			return err
		}
		for _, key := range current {
			if _, kept := slices.BinarySearch(streams, key); !kept {
				cursors.Delete(key)
			}
		}
	}
	return ctx.Err()
}
