package stratruncmd

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/mgh3326/fillwire/internal/exec"
	upbitexec "github.com/mgh3326/fillwire/internal/exec/upbit"
	"github.com/mgh3326/fillwire/internal/kst"
	"github.com/mgh3326/fillwire/internal/marketminute"
	"github.com/mgh3326/fillwire/internal/netpolicy"
	"github.com/mgh3326/fillwire/internal/quote"
)

type v3LevelPlan struct {
	row planRowV2
	levelPlan
	minBidDepth int64
	usCalendar  *marketminute.Calendar
	// An Upbit plan sizes in decimals of the base asset: size and minBidSize
	// take the place of Quantity and minBidDepth.
	size, minBidSize upbitexec.Qty
}

func (p v3LevelPlan) upbit() bool { return p.Market == upbitMarket }

func (p v3LevelPlan) binance() bool { return p.Market == binanceMarket }

// crypto reports a plan sized in decimals of the base asset (size, minBidSize).
// A binance plan prices in 1e-8 USDT units where the others use whole won; every
// comparison below holds on either scale.
func (p v3LevelPlan) crypto() bool { return p.upbit() || p.binance() }

// live reports a plan for a live account: every Upbit plan, and a KRX plan that
// a -mode live run compiled.
func (p v3LevelPlan) live() bool { return p.row.AccountType == "live" }

func compileV3LevelPlan(row planRowV2) (v3LevelPlan, bool) { return compileV3LevelPlanFor(row, false) }

// compileV3LevelPlanFor compiles a mock plan, or with live a live-account plan.
// A live plan is issued for kis_live by AT (hk 8352), and only for a strategy the
// registry lists at stage live. Whether AT issues stays AT's decision: a refusal
// is recorded as a no-send.
func compileV3LevelPlanFor(row planRowV2, live bool) (v3LevelPlan, bool) {
	return compileV3Row(row, levelPlansMarket, "KRX", krxSession, live)
}

// compileUpbitLevelPlan compiles an Upbit row. Upbit has no mock account, so
// only live-account rows run.
func compileUpbitLevelPlan(row planRowV2) (v3LevelPlan, bool) {
	return compileV3Row(row, upbitMarket, upbitVenue, upbitSession, true)
}

// compileBinanceLevelPlan compiles a Binance row. AT stores every binance plan
// for the demo account (mock_only), quoted in USDT.
func compileBinanceLevelPlan(row planRowV2) (v3LevelPlan, bool) {
	return compileV3Row(row, binanceMarket, binanceVenue, upbitSession, false)
}

func compileV3Row(row planRowV2, market, venue, session string, live bool) (v3LevelPlan, bool) {
	account := "mock"
	if live {
		account = "live"
	}
	feedVenue := row.Venue
	if market == binanceMarket {
		feedVenue = binanceFeedVenue
	}
	p := v3LevelPlan{row: row, levelPlan: levelPlan{
		Instrument: Instrument{market, feedVenue, row.Symbol},
		Session:    row.Session, Version: row.PlanVersion,
	}}
	currency := "KRW"
	sessionOK := row.Session == session
	switch market {
	case usMarket:
		currency, sessionOK = "USD", usPlanSession(row.Session)
	case binanceMarket:
		// AT keeps every binance plan on the demo account, mock only.
		currency, account = "USDT", "demo"
	}
	if ((market == usMarket || market == binanceMarket) && row.RuleVersion == "") || row.State != "active" || row.V2Source != "stored" || row.AccountType != account || row.MockOnly == live ||
		row.Horizon != "short" || row.QuoteCurrency != currency || row.Venue != venue ||
		!sessionOK || !p.Instrument.valid() ||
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
	if p.crypto() {
		p.size, quantityOK = upbitSize(row.Quantity)
	} else {
		p.Quantity, quantityOK = wholeWon(row.Quantity)
	}
	price := wholeWon
	switch market {
	case usMarket:
		price = usdCents
	case binanceMarket:
		price = usdtPrice
	}
	p.Buy, lowerOK = price(&row.OrderPrice.LowerBound)
	p.BuyMax, upperOK = price(&row.OrderPrice.UpperBound)
	if !quantityOK || !lowerOK || !upperOK || p.Buy > p.BuyMax {
		return p, false
	}
	number := func(key string) int64 {
		value := params[key]
		n, _ := price(&value)
		return n
	}
	switch row.Side {
	case "buy":
		p.TriggerPrice = number("price")
		return p, row.Trigger.Kind == "ask_at_or_below" && row.OrderPrice.Method == "limit_at_plan" &&
			p.TriggerPrice == p.Buy
	case "reduce":
		p.Target, p.Stop = number("target_price"), number("stop_price")
		var depthOK bool
		if p.crypto() {
			depth := params["min_bid_depth"]
			p.minBidSize, depthOK = upbitSize(&depth)
		} else {
			depth := params["min_bid_depth"]
			p.minBidDepth, _ = wholeWon(&depth)
			depthOK = p.minBidDepth > 0
		}
		return p, row.Trigger.Kind == "bid_target_or_stop" && row.OrderPrice.Method == "limit_at_bid" &&
			p.Buy <= p.Stop && p.Stop < p.Target && p.Target == p.BuyMax && depthOK
	}
	return p, false
}

func (p v3LevelPlan) inSession(at time.Time) bool {
	if p.Market == usMarket {
		return inUSPlanSession(p.usCalendar, p.Session, at)
	}
	return inSession(p.Session, at)
}

func (p v3LevelPlan) quoteUsable(book *Book, now time.Time, maxAge time.Duration) bool {
	return book != nil && p.inSession(book.At) && quoteFresh(p.levelPlan, book, now, maxAge)
}

func (p v3LevelPlan) trigger(event feedEvent, now time.Time, maxAge time.Duration) (string, int64) {
	if !now.Before(p.Expires) || !p.inSession(now) || !p.quoteUsable(event.book, now, maxAge) {
		return "", 0
	}
	if p.Market == usMarket {
		return p.usTrigger(event)
	}
	t := p.touch(event)
	if p.row.Side == "buy" {
		if t.ask > 0 && t.askSized && t.ask <= p.TriggerPrice {
			return "entry", p.Buy
		}
		return "", 0
	}
	if t.bid == 0 || !t.bidSized {
		return "", 0
	}
	switch {
	case t.bid <= p.Stop:
		return "stop", max(t.bid, p.Buy)
	case t.bid >= p.Target && t.deepBid:
		return "target", p.Target
	default:
		return "", 0
	}
}

// bookTouch is the best bid and ask of a quote in whole won, or for a binance
// plan in 1e-8 USDT (0 for a price that is not), whether each side shows a size, and whether the best bid covers
// the reduce target's minimum.
type bookTouch struct {
	bid, ask                    int64
	bidSized, askSized, deepBid bool
}

func (p v3LevelPlan) touch(event feedEvent) bookTouch {
	if p.crypto() {
		units := upbitWon
		if p.binance() {
			units = usdtUnits
		}
		return bookTouch{units(event.book.Bid), units(event.book.Ask),
			!event.bookBidSize.IsZero(), !event.bookAskSize.IsZero(),
			event.bookBidSize.Cmp(p.minBidSize) >= 0}
	}
	t := bookTouch{bidSized: event.bookBidDepth > 0, askSized: event.bookAskDepth > 0,
		deepBid: event.bookBidDepth >= p.minBidDepth}
	if bid, ok := wholeWon(&event.book.Bid); ok {
		t.bid = bid
	}
	if ask, ok := wholeWon(&event.book.Ask); ok {
		t.ask = ask
	}
	return t
}

// issueBody is the AT issue request for a fired leg: empty for a buy, and for a
// reduce row the leg with the quote that fired it.
func (p v3LevelPlan) issueBody(leg string, event feedEvent) levelIssueBody {
	if p.row.Side != "reduce" {
		return levelIssueBody{}
	}
	quote := levelIssueQuote{
		Session: p.Session, Venue: event.book.Venue, ObservedAt: event.book.At,
		BestBid: event.book.Bid, BidDepth: event.bookBidDepth,
	}
	if p.upbit() {
		quote.BestBid = strconv.FormatInt(p.touch(event).bid, 10)
		quote.BidDepth = event.bookBidSize.String()
	}
	if p.binance() {
		// The plan's trigger names venue BINANCE; the book came from its Spot Demo.
		quote.Venue = p.row.Venue
		quote.BestBid = formatUSDT(p.touch(event).bid)
		quote.BidDepth = event.bookBidSize.String()
	}
	return levelIssueBody{Delivery: "trigger", Legs: []levelIssueLeg{{leg, quote}}}
}

// intentLimit is the limit_price_krw AT binds to the intent of a fired leg. A buy
// is sent at it. A reduce intent holds the leg's floor (the target, or for a stop
// the plan's lower bound) and its order goes at the triggered price above it.
func (p v3LevelPlan) intentLimit(leg string, price int64) int64 {
	switch leg {
	case "target":
		return p.Target
	case "stop":
		return p.Buy
	}
	return price
}

// childLimit checks an issued intent against the plan and the quote that fired
// leg, and returns the price its child is sent at. fresh means AT answered the
// request made for this quote; day is the KST day the leg is being worked.
func (p v3LevelPlan) childLimit(in levelIssuedIntent, leg string, price int64, fresh bool, now time.Time, day string) (int64, bool) {
	if p.upbit() {
		return p.upbitChildLimit(in, leg, price, fresh, now)
	}
	if p.binance() {
		return p.binanceChildLimit(in, leg, price, fresh, now)
	}
	reduce := p.row.Side == "reduce"
	// AT's order_price answers the quote of this request; a retained intent is
	// sent at the price of the later quote that fires it.
	priceDiffers := fresh && reduce && in.OrderPrice != nil && *in.OrderPrice != price
	// Only a buy is tick checked here: AT binds the reduce prices, and a stop goes
	// at the book's own bid.
	if p.Market == usMarket {
		return price, !in.Expires.After(p.Expires) && in.Expires.In(quote.Eastern).Format(time.DateOnly) == day &&
			in.Quantity <= p.Quantity && in.Limit == p.intentLimit(leg, price) && !priceDiffers
	}
	return price, !in.Expires.After(p.Expires) && in.Expires.In(kst.Zone).Format(time.DateOnly) == day &&
		in.Quantity <= p.Quantity && in.Limit == p.intentLimit(leg, price) && !priceDiffers &&
		(reduce || exec.FloorTick(price) == price)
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

// dropLevelPlanMarker durably removes a journal marker.
func dropLevelPlanMarker(dir, key string) error {
	if err := os.Remove(filepath.Join(dir, key)); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return syncLevelPlanJournal(dir)
}

// lockReduce takes the symbol's reduce lock without waiting. Runners that share a
// journal ask and send its reduce legs one at a time, so the stop markers below
// are read, written and cleared with no other runner in between, up to the POST.
func lockReduce(dir, symbol string) (unlock func(), locked bool, err error) {
	f, err := os.OpenFile(filepath.Join(dir, "lp-reduce-"+symbol+".lock"), os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return nil, false, err
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		_ = f.Close()
		if errors.Is(err, syscall.EWOULDBLOCK) {
			return nil, false, nil
		}
		return nil, false, err
	}
	return func() { _ = f.Close() }, true, nil
}

// While AT may hold a stop intent that was never sent, no target is sent. AT
// answers a stored intent without reading or cancelling earlier orders, so E1
// would refuse that stop beside a working target and consume its key. Two journal
// markers per plan version and session day track this: asked, from before the
// stop is requested unless AT definitely stored nothing, and sent, once the POST
// of its child has returned.
func stopMarkers(p v3LevelPlan, day string) (asked, sent string) {
	id := fmt.Sprintf("%s:%d:%s", p.Symbol, p.Version, day)
	return "lp-stop-asked:" + id, "lp-stop-sent:" + id
}

func (r *levelPlanRunner) stopUnsent(p v3LevelPlan, day string) (bool, error) {
	asked, sent := stopMarkers(p, day)
	exists := func(key string) (bool, error) {
		_, err := os.Stat(filepath.Join(r.journal, key))
		if errors.Is(err, os.ErrNotExist) {
			return false, nil
		}
		return err == nil, err
	}
	if done, err := exists(sent); done || err != nil {
		return false, err
	}
	return exists(asked)
}

type v3PlanLeg struct {
	symbol  string
	version int64
	leg     string
}

type levelPlanRunner struct {
	at           *levelPlanAT
	now          func() time.Time
	maxAge       time.Duration
	journal      string
	log          *json.Encoder
	warn         io.Writer
	day          string
	handled      map[v3PlanLeg]bool
	issued       map[v3PlanLeg]levelIssuedIntent
	retryAt      map[v3PlanLeg]time.Time
	superseded   map[string]int64
	gate         *registryGate
	refused      map[v3PlanLeg]string // last reason written for a leg's no-send
	unapproved   map[v3PlanLeg]string // the same for registry refusals
	quoteSeen    map[v3PlanLeg]time.Time
	quoteGone    map[v3PlanLeg]bool
	notWholeCent map[v3PlanLeg]bool // US stop bid_not_whole_cent diagnosis written
	status       *levelStatus       // Upbit dry and shadow runs: why a symbol did not trade
}

// registryRetry spaces the re-reads of a refusing registry for one leg.
const registryRetry = 10 * time.Second

type levelPlanRecord struct {
	Strategy string `json:"strategy"`
	Symbol   string `json:"symbol"`
	Version  int64  `json:"plan_version"`
	Leg      string `json:"leg"`
	Price    *int64 `json:"limit_price_krw,omitempty"`
	USDCents *int64 `json:"limit_price_usd_cents,omitempty"`
	USDT     string `json:"limit_price_usdt,omitempty"`
	Outcome  string `json:"outcome"`
	Reason   string `json:"reason,omitempty"`
}

func (r *levelPlanRunner) record(p v3LevelPlan, leg string, price int64, outcome, reason string) error {
	record := levelPlanRecord{
		Strategy: "level_plan", Symbol: p.Symbol, Version: p.Version, Leg: leg,
		Price: &price, Outcome: outcome, Reason: reason,
	}
	if p.Market == usMarket {
		record.Strategy, record.Price, record.USDCents = usPlanStrategy(p.row), nil, &price
	}
	if p.binance() {
		record.Price = nil
		if price != 0 {
			record.USDT = formatUSDT(price)
		}
	}
	return r.log.Encode(record)
}

// registryRefusal records a registry no-send once per reason and holds the leg
// back for registryRetry, then lets a still-valid trigger ask the registry again.
func (r *levelPlanRunner) registryRefusal(p v3LevelPlan, key v3PlanLeg, price int64, reason string, now time.Time) error {
	r.retryAt[key] = now.Add(registryRetry)
	if r.unapproved[key] == reason {
		return nil
	}
	r.unapproved[key] = reason
	return r.record(p, key.leg, price, reason, "")
}

// reduceRefusal records an AT no-send for a reduce leg once per reason. The leg
// stays open: a refusal sent no order, so the next quote that fires it asks again.
func (r *levelPlanRunner) reduceRefusal(p v3LevelPlan, key v3PlanLeg, price int64, reason string) error {
	if r.refused[key] == reason {
		return nil
	}
	r.refused[key] = reason
	fmt.Fprintf(r.warn, "stratrun: level_plan %s %s issue refused: %s\n", p.Symbol, key.leg, reason)
	return r.record(p, key.leg, price, "e1_refused", reason)
}

// issuesReduce reports whether this run asks AT for the reduce legs of p. AT
// proves position and sellable quantity for the KRX mock account, Upbit and the
// Binance demo account.
func (r *levelPlanRunner) issuesReduce(p v3LevelPlan) bool {
	return r.at != nil && p.row.Side == "reduce" && (p.row.AccountType == "mock" || p.crypto())
}

// gates reports whether the strategy registry must approve p before it is
// issued and again before it is sent. KRX reduce legs only lower exposure and
// go ungated; AT authorizes every upbit_live and binance_spot_demo intent by the
// registry, so those gate both reduce legs too.
func (r *levelPlanRunner) gates(p v3LevelPlan) bool {
	return r.gate != nil && (p.row.Side == "buy" || p.crypto() || p.Market == usMarket)
}

// quoteGap records that a reduce row cannot be judged, once until a usable quote
// returns. A usable quote that fires no leg leaves no row.
func (r *levelPlanRunner) quoteGap(p v3LevelPlan, reason string) error {
	key := v3PlanLeg{p.Symbol, p.Version, ""}
	if r.quoteGone[key] {
		return nil
	}
	r.quoteGone[key] = true
	return r.record(p, "", 0, "quote_unavailable", reason)
}

// watching reports whether a reduce row needs a quote now.
func (r *levelPlanRunner) watching(p v3LevelPlan, now time.Time) bool {
	return r.issuesReduce(p) && p.Version > r.superseded[p.Symbol] &&
		now.Before(p.Expires) && p.inSession(now)
}

func (p v3LevelPlan) hasBid(event feedEvent) bool {
	if p.Market == usMarket {
		return event.bookBidDepth > 0 && positive(event.book.Bid) != nil
	}
	touch := p.touch(event)
	return touch.bid > 0 && touch.bidSized
}

func (r *levelPlanRunner) watchQuote(p v3LevelPlan, event feedEvent, now time.Time) error {
	if !r.watching(p, now) {
		return nil
	}
	if !p.quoteUsable(event.book, now, r.maxAge) {
		return r.quoteGap(p, "stale")
	}
	if !p.hasBid(event) {
		return r.quoteGap(p, "missing")
	}
	key := v3PlanLeg{p.Symbol, p.Version, ""}
	r.quoteSeen[key] = event.book.At
	delete(r.quoteGone, key)
	return nil
}

// watchSilence records a reduce row whose feed has delivered no usable quote for
// longer than a quote may age. The clock starts at the first look in a session.
func (r *levelPlanRunner) watchSilence(p v3LevelPlan) error {
	now := r.now()
	r.startDay(planDay(p, now))
	if !r.watching(p, now) {
		return nil
	}
	key := v3PlanLeg{p.Symbol, p.Version, ""}
	seen, ok := r.quoteSeen[key]
	if !ok {
		r.quoteSeen[key] = now
		return nil
	}
	if now.Sub(seen) <= quoteMaxAge(p.levelPlan, r.maxAge) {
		return nil
	}
	return r.quoteGap(p, "missing")
}

// startDay clears per-session state on a new trading date.
func (r *levelPlanRunner) startDay(day string) {
	if day != r.day {
		r.day = day
		r.handled = make(map[v3PlanLeg]bool)
		r.issued = make(map[v3PlanLeg]levelIssuedIntent)
		r.retryAt = make(map[v3PlanLeg]time.Time)
		r.refused = make(map[v3PlanLeg]string)
		r.unapproved = make(map[v3PlanLeg]string)
		r.quoteSeen = make(map[v3PlanLeg]time.Time)
		r.quoteGone = make(map[v3PlanLeg]bool)
		r.notWholeCent = make(map[v3PlanLeg]bool)
	}
}

func planDay(p v3LevelPlan, now time.Time) string {
	zone := kst.Zone
	if p.Market == usMarket {
		zone = quote.Eastern
	}
	return now.In(zone).Format(time.DateOnly)
}

func (r *levelPlanRunner) handle(ctx context.Context, p v3LevelPlan, event feedEvent) error {
	now := r.now()
	day := planDay(p, now)
	r.startDay(day)
	key := v3PlanLeg{p.Symbol, p.Version, ""}
	if p.Version <= r.superseded[p.Symbol] {
		return nil
	}
	if err := r.watchQuote(p, event, now); err != nil {
		return err
	}
	stopKey := v3PlanLeg{p.Symbol, p.Version, "stop"}
	if r.notWholeCent[stopKey] && p.usStopNotWholeCentRearms(event, now, r.maxAge) {
		delete(r.notWholeCent, stopKey)
	}
	leg, price := p.trigger(event, now, r.maxAge)
	if leg == "" {
		if p.usStopNotWholeCent(event, now, r.maxAge) && !r.handled[stopKey] && !r.notWholeCent[stopKey] {
			r.notWholeCent[stopKey] = true
			return r.record(p, "stop", 0, "not_sent", "bid_not_whole_cent")
		}
		return nil
	}
	key.leg = leg
	if r.handled[key] || now.Before(r.retryAt[key]) {
		return nil
	}
	if r.gates(p) {
		if reason := r.gate.check(ctx); reason != "" {
			return r.registryRefusal(p, key, price, reason, now)
		}
		delete(r.unapproved, key)
	}
	reduce := p.row.Side == "reduce"
	if r.at == nil || (reduce && !r.issuesReduce(p)) {
		r.handled[key] = true
		outcome := "shadow"
		if r.at != nil {
			outcome = "sellable_unproven"
		}
		if err := r.record(p, leg, price, outcome, ""); err != nil {
			return err
		}
		return r.statusFired(p, leg, event)
	}
	if reduce {
		unlock, locked, err := lockReduce(r.journal, p.Symbol)
		if err != nil {
			return fmt.Errorf("level_plan reduce lock: %w", err)
		}
		if !locked {
			fmt.Fprintf(r.warn, "stratrun: level_plan %s %s: another runner holds the reduce lock; waiting for a later quote\n", p.Symbol, leg)
			return nil
		}
		defer unlock()
	}
	askedStop, sentStop := stopMarkers(p, day)
	if leg == "target" {
		unsent, err := r.stopUnsent(p, day)
		if err != nil {
			return fmt.Errorf("level_plan stop journal: %w", err)
		}
		if unsent {
			if r.gates(p) {
				// The hold can last the day; do not re-read the registry on every book.
				r.retryAt[key] = now.Add(time.Second)
			}
			if r.refused[key] == "stop_unsent" {
				return nil
			}
			r.refused[key] = "stop_unsent"
			return r.record(p, leg, price, "target_held", "stop_unsent")
		}
	}
	intent, issued := r.issued[key]
	if !issued {
		// The registry read above takes time: ask AT, which may settle or cancel an
		// earlier order, only about a quote that still fires the leg now.
		if currentLeg, _ := p.trigger(event, r.now(), r.maxAge); currentLeg != leg {
			return nil
		}
		var err error
		firstAsk := false
		if leg == "stop" {
			if firstAsk, err = reserveLevelPlanChild(r.journal, askedStop); err != nil {
				return fmt.Errorf("level_plan stop journal: %w", err)
			}
		}
		// The reservation syncs the marker and the directory, which can use up the
		// quote's last moments. Look again right before the request; nothing was
		// asked, so only a marker this call made is removed and the leg may ask at
		// the next quote.
		if currentLeg, _ := p.trigger(event, r.now(), r.maxAge); currentLeg != leg {
			if firstAsk {
				if err := dropLevelPlanMarker(r.journal, askedStop); err != nil {
					return fmt.Errorf("level_plan stop journal: %w", err)
				}
			}
			return nil
		}
		r.retryAt[key] = now.Add(time.Second)
		intent, err = r.at.issue(ctx, p.row, p.issueBody(leg, event))
		var httpErr *e1HTTPError
		// A refusal or a 4xx answer stored nothing. Only the request that made the
		// mark clears it: an earlier unanswered one may have stored an intent.
		nothingStored := err == nil && intent.Status == "refused" ||
			errors.As(err, &httpErr) && httpErr.status >= 400 && httpErr.status < 500
		if firstAsk && nothingStored {
			if err := dropLevelPlanMarker(r.journal, askedStop); err != nil {
				return fmt.Errorf("level_plan stop journal: %w", err)
			}
		}
		if err != nil {
			fmt.Fprintf(r.warn, "stratrun: level_plan %s issue: %v\n", p.Symbol, err)
			forbidden := errors.As(err, &httpErr) && httpErr.status == http.StatusForbidden
			if reduce && forbidden {
				return r.reduceRefusal(p, key, price, "http_403")
			}
			if r.gate != nil && forbidden {
				// The E1 gate is closed: a recorded no-send for this leg and session.
				r.handled[key] = true
				return r.record(p, leg, price, "e1_refused", "http_403")
			}
			return nil
		}
		if intent.Status == "refused" {
			if intent.Reason == "plan_version_stale" {
				r.superseded[p.Symbol] = p.Version
			}
			if reduce {
				// Includes prior_order_working and prior_intent_unsettled: AT is
				// cancelling or settling the other leg's order and sends nothing.
				return r.reduceRefusal(p, key, price, intent.Reason)
			}
			fmt.Fprintf(r.warn, "stratrun: level_plan %s issue refused: %s\n", p.Symbol, intent.Reason)
			if r.gate != nil && (intent.Reason != "plan_version_stale" || p.crypto()) {
				r.handled[key] = true
				return r.record(p, leg, price, "e1_refused", intent.Reason)
			}
			return nil
		}
	}
	now = r.now()
	limit, matches := p.childLimit(intent, leg, price, !issued, now, day)
	if !matches {
		return errors.New("level_plan issued intent does not match the triggered plan")
	}
	if !now.Before(intent.Expires) {
		fmt.Fprintf(r.warn, "stratrun: level_plan %s child %s expired before submit\n", p.Symbol, intent.Key)
		// Upbit has no session close: its authorizations end at AT's KST
		// midnight, which may trail this clock, so a later quote asks again.
		if !p.crypto() {
			r.handled[key] = true
		}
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
	release := func() error {
		if err := os.Remove(filepath.Join(r.journal, intent.Key)); err != nil {
			return fmt.Errorf("release unused level_plan child reservation: %w", err)
		}
		return syncLevelPlanJournal(r.journal)
	}
	if r.gates(p) {
		// The last look before the POST: the registry may have changed since the
		// plan was triggered and issued. Nothing was sent, so the marker is freed.
		if reason := r.gate.check(ctx); reason != "" {
			if err := release(); err != nil {
				return err
			}
			return r.registryRefusal(p, key, price, reason, r.now())
		}
	}
	now = r.now()
	if currentLeg, _ := p.trigger(event, now, r.maxAge); currentLeg != leg || !now.Before(intent.Expires) {
		return release()
	}
	r.handled[key] = true
	delete(r.issued, key)
	err = r.at.submit(ctx, intent, limit)
	if leg == "stop" {
		// The stop's key is used up whatever the answer: the target is free.
		if _, markErr := reserveLevelPlanChild(r.journal, sentStop); markErr != nil {
			return fmt.Errorf("level_plan stop journal: %w", markErr)
		}
	}
	if err != nil {
		fmt.Fprintf(r.warn, "stratrun: level_plan %s child %s: %v\n", p.Symbol, intent.Key, err)
		var refused *e1Refused
		if (r.gate != nil || reduce) && errors.As(err, &refused) {
			// E1 said no: a recorded no-send. The key stays consumed, so it is
			// never sent again, and no other route is tried.
			return r.record(p, leg, limit, "e1_refused", refused.reason)
		}
		// A closed children route on a live account is a recorded no-send too.
		var httpErr *e1HTTPError
		if (p.live() || p.binance()) && errors.As(err, &httpErr) && httpErr.status == http.StatusForbidden {
			return r.record(p, leg, limit, "e1_refused", "http_403")
		}
		return nil
	}
	fmt.Fprintf(r.warn, "stratrun: level_plan %s child %s accepted\n", p.Symbol, intent.Key)
	return nil
}

func runLevelPlan(ctx context.Context, opts options, input io.Reader, output, stderr io.Writer) error {
	source := opts.planSource()
	if (source != plansSourceHTTP && source != plansSourceDB) || !opts.hasPlanSource() || opts.plansRefresh <= 0 ||
		opts.registry != "" || opts.fixture != "" || opts.mandate != "" || (opts.allowLive && opts.mode != "live") || opts.accountLimit != 0 {
		return errors.New("level_plan requires one level plan source and a positive refresh interval")
	}
	us := opts.planMarket() == usMarket
	if us && (opts.redisURL != "" || opts.mode == "live") {
		return errors.New("-market us supports dry, shadow and mock with Alpaca IEX")
	}
	if us && opts.mode == "mock" && !opts.confirmAlpacaPaperE1 {
		return errors.New("US mock requires -confirm-alpaca-paper-e1 after deploying AT hk 8795")
	}
	var usCalendar *marketminute.Calendar
	if us {
		raw, err := os.ReadFile(opts.usCalendar)
		if err != nil {
			return errors.New("US level plans require a readable -us-calendar")
		}
		usCalendar, err = marketminute.LoadCalendar(raw)
		if err != nil {
			return err
		}
	}
	if us && opts.mode == "mock" && (opts.gate == nil ||
		!strings.HasPrefix(opts.strategyID, "level_plan.") || !strings.HasSuffix(opts.strategyID, usStrategySuffix)) {
		return errors.New("-market us mock requires the strategy registry and -strategy-id level_plan.<rule_version>.e1_alpaca")
	}
	usSymbols := map[string]bool{}
	if opts.usSymbols != "" {
		for _, symbol := range strings.Split(opts.usSymbols, ",") {
			if !us || !symbolPattern.MatchString(symbol) || usSymbols[symbol] {
				return errors.New("-us-symbols requires a comma-separated list of distinct US symbols")
			}
			usSymbols[symbol] = true
		}
	}
	r := levelPlanRunner{now: time.Now, maxAge: opts.maxAge, journal: opts.journal,
		log: json.NewEncoder(output), warn: stderr, superseded: make(map[string]int64), gate: opts.gate}
	if opts.clock != nil {
		r.now = opts.clock
	}
	upbit := opts.planMarket() == upbitMarket
	binance := opts.planMarket() == binanceMarket
	if upbit && (opts.redisURL != "" || opts.mode == "mock") {
		return errors.New("-market upbit reads the recorder feed on stdin and has no mock account: use dry, shadow or live without -redis")
	}
	if binance && (opts.mode == "live" || opts.allowLive) {
		return errors.New("-market binance has no live account: use dry, shadow or mock")
	}
	if binance && opts.mode == "mock" && (opts.gate == nil || !strings.HasPrefix(opts.strategyID, binanceStrategyPrefix)) {
		return errors.New("level_plan -market binance mock requires the strategy registry and -strategy-id " + binanceStrategyPrefix + "<rule_version>")
	}
	switch opts.mode {
	case "dry", "shadow":
		if opts.confirm {
			return errors.New("level_plan -confirm requires -mode mock")
		}
	case "mock", "live":
		if !opts.confirm || (opts.redisURL == "" && !upbit && !us) || !opts.hasConfirmedPlanSource() || opts.journal == "" {
			feed := "Redis, "
			if upbit || us {
				feed = ""
			}
			return errors.New("level_plan " + opts.mode + " requires -confirm, " + feed + "level plans URL and a shared journal directory")
		}
		if opts.mode == "live" && (!opts.allowLive || opts.gate == nil) {
			return errors.New("level_plan live requires -allow-live and the strategy registry")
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
		return errors.New("level_plan supports shadow, dry, confirmed mock and registry-approved live modes")
	}

	if upbit && (opts.mode == "dry" || opts.mode == "shadow") {
		r.status = newLevelStatus()
	}
	var plans map[Instrument]v3LevelPlan
	var streams []string
	var next time.Time
	refresh := func() error {
		next = time.Now().Add(opts.plansRefresh)
		plans = make(map[Instrument]v3LevelPlan)
		r.statusLoad(nil, nil, false)
		resp, err := levelPlansResponse(ctx, opts)
		if err != nil {
			return err
		}
		rows, _, err := planRowsFromResponse(resp, opts.planMarket())
		if errors.Is(err, errNoBatch) {
			streams = nil
			r.statusLoad(nil, plans, true)
			return nil
		}
		if err != nil {
			return err
		}
		streams = nil
		for _, row := range rows {
			p, ok := compileV3LevelPlanFor(row, opts.mode == "live")
			stream := "book:kis:"
			if upbit {
				p, ok = compileUpbitLevelPlan(row)
			} else if binance {
				// AT authorizes the strategy it derives from the row, so only that row
				// can run under the strategy the registry approved for this run.
				if opts.strategyID != "" && opts.strategyID != binanceStrategy(row) {
					continue
				}
				p, ok = compileBinanceLevelPlan(row)
				stream = binanceBookKey
			} else if us {
				if (len(usSymbols) > 0 && !usSymbols[row.Symbol]) ||
					(opts.strategyID != "" && opts.strategyID != usPlanStrategy(row)) {
					continue
				}
				p, ok = compileV3Row(row, usMarket, usVenue, "", false)
				p.usCalendar = usCalendar
			}
			if ok {
				plans[p.Instrument] = p
				if !us {
					streams = append(streams, stream+p.Symbol)
				}
			}
		}
		slices.Sort(streams)
		r.statusLoad(rows, plans, true)
		return nil
	}
	handle := func(event feedEvent) error {
		r.statusSee(event)
		if event.book != nil {
			if p, ok := plans[event.book.Instrument]; ok {
				return r.handle(ctx, p, event)
			}
		}
		return nil
	}
	refreshFeed := func() {
		if err := refresh(); err != nil {
			fmt.Fprintf(stderr, "stratrun: level_plan refresh: %v\n", err)
		}
	}
	watchSilence := func() error {
		for _, p := range plans {
			if err := r.watchSilence(p); err != nil {
				return err
			}
		}
		return nil
	}
	if upbit && opts.mode != "dry" {
		// Live and shadow follow the recorder as it writes: quote age is judged on
		// the wall clock, so lines replayed from earlier in the file trigger
		// nothing. Shadow writes a status record after each plan refresh.
		refreshFeed()
		if err := r.statusCycle(ctx); err != nil {
			return err
		}
		return runLevelRecorder(ctx, input, handle, func() error {
			if !time.Now().Before(next) {
				refreshFeed()
				if err := r.statusCycle(ctx); err != nil {
					return err
				}
			}
			return watchSilence()
		}, time.Second)
	}
	if us && (opts.mode != "dry" || opts.alpacaKeyEnv != "" || opts.alpacaSecretEnv != "") {
		feed, err := newAlpacaQuoteFeed(opts)
		if err != nil {
			return err
		}
		defer feed.http.CloseIdleConnections()
		ticker := time.NewTicker(time.Second)
		defer ticker.Stop()
		for ctx.Err() == nil {
			if !time.Now().Before(next) {
				refreshFeed()
			}
			if err := feed.poll(ctx, plans, r.now(), handle, stderr); err != nil {
				return err
			}
			if err := watchSilence(); err != nil {
				return err
			}
			select {
			case <-ctx.Done():
			case <-ticker.C:
			}
		}
		return ctx.Err()
	}
	if opts.redisURL == "" {
		if err := refresh(); err != nil {
			return err
		}
		return readJSONL(ctx, opts.planMarket(), input, func(event feedEvent) error {
			received := event.bookReceived
			if upbit {
				received = event.recordedAt
			}
			r.now = func() time.Time { return received }
			if err := handle(event); err != nil || event.book == nil || event.book.Market != upbitMarket {
				return err
			}
			return r.statusSymbol(ctx, event.book.Symbol)
		})
	}
	if err := netpolicy.ValidateRedisURL(opts.redisURL); err != nil {
		return err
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
			return watchSilence()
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
