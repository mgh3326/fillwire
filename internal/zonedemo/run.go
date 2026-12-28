package zonedemo

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"math/big"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/mgh3326/fillwire/internal/binancespotdemo"
	"github.com/mgh3326/fillwire/internal/zoneorders"
	"github.com/mgh3326/fillwire/internal/zoneplan"
)

const (
	passEvery    = 5 * time.Second
	filtersEvery = time.Hour
	maxSteps     = 12 // of one zone in one pass
	pauseFile    = "PAUSE"

	stopAtLeast     = time.Minute
	stopAtLeastAuth = 5 * time.Minute // HTTP 401 and 403

	trading = "TRADING"
)

// notTrading is why a zone of a symbol that takes no orders is not asked.
const notTrading zoneplan.Refusal = "symbol_not_trading"

// symbols are the ones zoneplan.Admit allows; their filters are read at the
// start.
var symbols = []string{"BTCUSDT", "ETHUSDT", "SOLUSDT", "XRPUSDT", "DOGEUSDT"}

// Exchange is the part of binancespotdemo.Client the command uses.
type Exchange interface {
	zoneorders.Client
	Account(ctx context.Context) (map[string]binancespotdemo.Balance, error)
	UID(ctx context.Context) (int64, error)
	Filters(ctx context.Context, symbol string) (binancespotdemo.Filters, error)
	BookTicker(ctx context.Context, symbol string) (binancespotdemo.BookTicker, error)
}

var _ Exchange = (*binancespotdemo.Client)(nil)

// Options says where the files are.
type Options struct {
	Signal string           // the zone report file
	State  string           // an existing directory
	Out    io.Writer        // JSON lines
	Now    func() time.Time // nil is time.Now
}

// Runner runs the passes of one state directory. It is not safe for concurrent
// use.
type Runner struct {
	signal  string
	state   string
	out     io.Writer
	client  Exchange
	manager *zoneorders.Manager // nil in a dry run
	now     func() time.Time
	log     *slog.Logger

	report         *report // the last signal file that was not refused
	balanceProblem string
	signalProblem  string // what was last logged about the signal file
	symbols        []string
	filters        map[string]binancespotdemo.Filters
	filtersAt      time.Time
	stopUntil      time.Time                   // no exchange call before it
	refreshed      map[string]time.Time        // by client order id: its last read that succeeded
	heldBack       map[string]bool             // zones whose newer target could not be applied
	refusals       map[string]zoneplan.Refusal // the last one logged of each zone
	written        []byte                      // results.json without updated_at
	writtenAt      time.Time
}

func newRunner(options Options, client Exchange) *Runner {
	r := &Runner{
		signal: options.Signal, state: options.State, out: options.Out, client: client, now: options.Now,
		log: slog.New(slog.NewJSONHandler(options.Out, nil)), symbols: slices.Clone(symbols),
		filters: map[string]binancespotdemo.Filters{}, refusals: map[string]zoneplan.Refusal{},
		refreshed: map[string]time.Time{}, heldBack: map[string]bool{},
	}
	if r.now == nil {
		r.now = time.Now
	}
	return r
}

// Open locks the journal, checks its account binding and reads the filters.
func Open(ctx context.Context, options Options, client Exchange) (*Runner, error) {
	r := newRunner(options, client)
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	manager, err := zoneorders.OpenChecked(options.State, sender{client}, r.now, func(hasOrders bool) error {
		return bindAccount(ctx, options.State, client, hasOrders)
	})
	if err != nil {
		return nil, err
	}
	r.manager = manager
	// An entered zone needs the filters of its symbol whatever the signal says.
	for _, e := range r.entries() {
		if e.entered() && !slices.Contains(r.symbols, e.symbol) {
			r.symbols = append(r.symbols, e.symbol)
		}
	}
	if err := r.firstFilters(ctx); err != nil {
		return nil, errors.Join(err, manager.Close())
	}
	return r, nil
}

// Close releases the journal.
func (r *Runner) Close() error { return r.manager.Close() }

// Run does a pass every five seconds until ctx is done. Its error is a runtime
// failure.
func (r *Runner) Run(ctx context.Context) error {
	ticker := time.NewTicker(passEvery)
	defer ticker.Stop()
	for ctx.Err() == nil {
		if err := r.Pass(ctx); err != nil {
			return err
		}
		select {
		case <-ctx.Done():
		case <-ticker.C:
		}
	}
	return nil
}

// Pass does one round: it refreshes the open orders, keeps the targets, takes
// the steps of the entered zones, admits new ones and writes the results. Its
// error is a runtime failure. Once ctx is done no further call is started; one
// that is under way finishes, so that no order is left unknown by it.
func (r *Runner) Pass(ctx context.Context) error {
	r.refreshFilters(ctx)
	entered := r.entered()
	if err := r.refreshOrders(ctx, entered); err != nil {
		return err
	}
	r.readSignal()
	orders := r.ordersByZone()
	for _, e := range entered {
		if err := r.keepTarget(e, orders[e.name]); err != nil {
			return err
		}
	}
	quotes := map[string]zoneplan.Quote{}
	for _, e := range entered {
		if err := r.stepZone(ctx, e.name, quotes); err != nil {
			return err
		}
	}
	if err := r.admit(ctx, quotes); err != nil {
		return err
	}
	r.writeResults(r.paused())
	return nil
}

// failed logs an error of one zone. It returns the error only when it is a
// runtime failure: the journal takes no more lines or cannot be trusted.
func (r *Runner) failed(zone, what string, err error) error {
	r.log.Error(what, "zone", zone, "error", err.Error())
	if errors.Is(err, zoneorders.ErrJournalFailed) || errors.Is(err, zoneorders.ErrCorruptJournal) ||
		errors.Is(err, zoneorders.ErrLocked) {
		return err
	}
	r.stop(err)
	return nil
}

// stop ends every exchange call for a while after a Stop of the exchange.
func (r *Runner) stop(err error) {
	var stop *binancespotdemo.Stop
	if !errors.As(err, &stop) {
		return
	}
	wait := max(stop.RetryAfter, stopAtLeast)
	if stop.Status == http.StatusUnauthorized || stop.Status == http.StatusForbidden {
		wait = max(wait, stopAtLeastAuth)
	}
	if until := r.now().Add(wait); until.After(r.stopUntil) {
		r.stopUntil = until
	}
}

func (r *Runner) stopped() bool { return r.now().Before(r.stopUntil) }

// firstFilters reads every symbol's filters.
func (r *Runner) firstFilters(ctx context.Context) error {
	for _, symbol := range r.symbols {
		if err := ctx.Err(); err != nil {
			return err
		}
		filters, err := r.client.Filters(context.WithoutCancel(ctx), symbol)
		if err != nil {
			if stopping := ctx.Err(); stopping != nil {
				return stopping // a signal came: the failure does not matter
			}
			return fmt.Errorf("first read of the %s filters: %w", symbol, err)
		}
		r.filters[symbol] = filters
	}
	r.filtersAt = r.now()
	return nil
}

// refreshFilters reads the filters again after an hour. A failed read keeps the
// old ones.
func (r *Runner) refreshFilters(ctx context.Context) {
	if r.now().Sub(r.filtersAt) < filtersEvery {
		return
	}
	for _, symbol := range r.symbols {
		if ctx.Err() != nil || r.stopped() {
			return // try again in a later pass
		}
		filters, err := r.client.Filters(context.WithoutCancel(ctx), symbol)
		if err != nil {
			r.stop(err)
			r.log.Error("filters", "symbol", symbol, "error", err.Error())
			continue
		}
		r.filters[symbol] = filters
	}
	r.filtersAt = r.now()
}

// readSignal reads the signal file. When it is missing or refused, the last
// good report stays in use.
func (r *Runner) readSignal() {
	next, err := readReport(r.signal)
	var problem string
	if err != nil {
		problem = "signal file refused: " + err.Error()
	} else {
		r.report = &next
		problem = strings.Join(next.skipped, "; ")
	}
	if problem != "" && problem != r.signalProblem {
		r.log.Error("signal", "error", problem)
	}
	r.signalProblem = problem
}

// keepTarget applies a listed target once its fill history is known. A final
// target and a marked zone's target no longer change, so such a zone is never
// held back.
func (r *Runner) keepTarget(e entry, orders []zoneorders.Order) error {
	if r.report != nil && !e.target.Final && e.marks.T1 == nil {
		if record, listed := r.report.records[e.name]; listed {
			if !r.fillsKnown(orders, record.AsOf) {
				r.holdTarget(e.name, record.AsOf.After(e.target.AsOf))
				return nil
			}
			next := e.target.Read(record, firstFill(orders), e.marks.T1 != nil)
			if next.T1 != e.target.T1 || next.Final != e.target.Final || !next.AsOf.Equal(e.target.AsOf) {
				if err := r.note(e.name, noteTarget+strconv.Itoa(e.targets+1), next); err != nil {
					r.holdTarget(e.name, true)
					return r.failed(e.name, "target", err)
				}
			}
		}
	}
	r.holdTarget(e.name, false)
	return nil
}

func (r *Runner) holdTarget(name string, held bool) {
	if r.heldBack[name] == held {
		return
	}
	if held {
		r.heldBack[name] = true
		r.log.Info("target held back", "zone", name)
	} else {
		delete(r.heldBack, name)
		r.log.Info("target hold cleared", "zone", name)
	}
}

// fillsKnown reports that every fill a zone had before asOf is in the journal:
// each order that may still fill was claimed or read at or after it. Only then
// may a record of asOf be read. With a fill missing it would be taken as one
// from before the first fill, and replace for good the target that fill fixed.
func (r *Runner) fillsKnown(orders []zoneorders.Order, asOf time.Time) bool {
	for _, o := range orders {
		switch o.State {
		case zoneorders.StateClaimed, zoneorders.StateUncertain, zoneorders.StateAccepted:
			if o.ClaimedAt.Before(asOf) && r.refreshed[o.ClientOrderID].Before(asOf) {
				return false
			}
		}
	}
	return true
}

// refreshOrders reads every accepted order of the entered zones.
func (r *Runner) refreshOrders(ctx context.Context, entered []entry) error {
	orders := r.ordersByZone()
	for _, e := range entered {
		for _, o := range orders[e.name] {
			if o.State != zoneorders.StateAccepted {
				continue
			}
			if ctx.Err() != nil || r.stopped() {
				return nil
			}
			at := r.now()
			if _, err := r.manager.Refresh(context.WithoutCancel(ctx), o.ClientOrderID); err != nil {
				if err := r.failed(e.name, "refresh", err); err != nil {
					return err
				}
				continue
			}
			r.refreshed[o.ClientOrderID] = at
		}
	}
	return nil
}

// quote reads a symbol's quote, once a pass, and again when it has grown too old
// to use, as it does while a call for an order times out. A failed or forbidden
// read is the zero Quote and is not tried again in the pass.
func (r *Runner) quote(ctx context.Context, symbol string, quotes map[string]zoneplan.Quote) zoneplan.Quote {
	// The zero Quote of a failed read has no time and is kept.
	if quote, read := quotes[symbol]; read &&
		(quote.ReceivedAt.IsZero() || r.now().Sub(quote.ReceivedAt) <= zoneplan.MaxQuoteAge) {
		return quote
	}
	var quote zoneplan.Quote
	if ctx.Err() == nil && !r.stopped() {
		ticker, err := r.client.BookTicker(context.WithoutCancel(ctx), symbol)
		if err != nil {
			r.stop(err)
			r.log.Error("quote", "symbol", symbol, "error", err.Error())
		} else {
			quote = zoneplan.Quote{Bid: ticker.BidPrice, Ask: ticker.AskPrice, ReceivedAt: r.now()}
		}
	}
	quotes[symbol] = quote
	return quote
}

// next asks zoneplan for the zone's next step.
func (r *Runner) next(e entry, quote zoneplan.Quote, stuck map[string]bool) (zoneplan.Step, error) {
	orders := r.ordersByZone()[e.name]
	planned, err := planOrders(orders, stuck)
	if err != nil {
		return zoneplan.Step{}, err
	}
	held, err := r.manager.Held(e.name)
	if err != nil {
		return zoneplan.Step{}, err
	}
	result, err := summarize(e.zone(), orders)
	if err != nil {
		return zoneplan.Step{}, err
	}
	return zoneplan.Next(zoneplan.Entered{
		Zone: e.zone(), T1: e.target.T1, Marks: e.marks, Orders: planned, Held: held,
		AveragePaid: result.AverageBuy, Quote: quote, Filters: r.filters[e.symbol],
	}, r.now())
}

// stepZone takes the steps of an entered zone until it waits or finishes, a
// step fails and do does not let it go on, an order would be resolved a second
// time, or maxSteps are done.
func (r *Runner) stepZone(ctx context.Context, name string, quotes map[string]zoneplan.Quote) error {
	resolved := map[string]bool{}
	stuck := map[string]bool{} // the buys whose resolve or cancel failed in this pass
	for range maxSteps {
		if ctx.Err() != nil || r.stopped() {
			return nil
		}
		e := r.read(name)
		if e.err != nil {
			r.log.Error("zone left alone", "zone", name, "error", e.err.Error())
			return nil
		}
		quote := r.quote(ctx, e.symbol, quotes)
		if r.stopped() {
			return nil
		}
		step, err := r.next(e, quote, stuck)
		if err != nil {
			r.log.Error("next step", "zone", name, "error", err.Error())
			return nil
		}
		switch step.Action {
		case zoneplan.StepWait:
			return nil
		case zoneplan.StepMarkT1:
			if r.heldBack[name] {
				return nil
			}
		case zoneplan.StepResolve:
			if resolved[step.OrderID] {
				return nil
			}
			resolved[step.OrderID] = true
		}
		// A signal may have come while the quote was read: no step starts after one.
		if ctx.Err() != nil {
			return nil
		}
		r.logStep(name, step)
		over, err := r.do(ctx, e, step, stuck)
		if over || err != nil {
			return err
		}
	}
	return nil
}

func (r *Runner) logStep(zone string, step zoneplan.Step) {
	attrs := []any{"zone", zone, "action", step.Action}
	if step.OrderID != "" {
		attrs = append(attrs, "order", step.OrderID)
	}
	if step.Leg != "" {
		attrs = append(attrs, "leg", step.Leg)
	}
	if step.Price.Sign() != 0 {
		attrs = append(attrs, "price", step.Price)
	}
	if step.Quantity.Sign() != 0 {
		attrs = append(attrs, "quantity", step.Quantity)
	}
	if step.Mark.Reason != "" {
		attrs = append(attrs, "reason", step.Mark.Reason)
	}
	r.log.Info("step", attrs...)
}

// do carries out one step. over is true when the zone takes no further step in
// this pass. A buy whose resolve or cancel fails is added to stuck instead, so
// that it holds up no sale.
func (r *Runner) do(ctx context.Context, e entry, step zoneplan.Step,
	stuck map[string]bool) (over bool, err error) {
	calls := context.WithoutCancel(ctx)
	switch step.Action {
	case zoneplan.StepResolve:
		at := r.now()
		var order zoneorders.Order
		order, err = r.manager.Resolve(calls, step.OrderID)
		if err == nil {
			if order.State == zoneorders.StateAccepted {
				r.refreshed[order.ClientOrderID] = at
			}
			return false, r.keepTarget(r.read(e.name), r.ordersByZone()[e.name])
		}
	case zoneplan.StepCancel:
		_, err = r.manager.Cancel(calls, step.OrderID)
	case zoneplan.StepMarkExit:
		err = r.note(e.name, noteMarkExit, step.Mark)
	case zoneplan.StepMarkT1:
		err = r.note(e.name, noteMarkT1, step.Mark)
	case zoneplan.StepMarkHalf:
		err = r.note(e.name, noteMarkHalf, step.Mark)
	case zoneplan.StepFinish:
		over = true
		err = r.note(e.name, noteFinished, finishedNote{At: r.now().UTC(), Unsold: step.Quantity})
	case zoneplan.StepBuy:
		i := slices.IndexFunc(e.facts.Buys, func(b buyFacts) bool { return b.Leg == step.Leg })
		if i < 0 {
			err = fmt.Errorf("the admission has no buy for %s", step.Leg)
			break
		}
		return r.place(context.WithValue(calls, runKey{}, ctx), e, zoneorders.Leg(step.Leg), binancespotdemo.Buy,
			e.facts.Buys[i].Price, e.facts.Buys[i].Quantity)
	case zoneplan.StepSell:
		return r.place(context.WithValue(calls, runKey{}, ctx), e, zoneorders.Exit, binancespotdemo.Sell,
			step.Price, step.Quantity)
	default:
		err = fmt.Errorf("unknown step %q", step.Action)
	}
	if err != nil {
		if err := r.failed(e.name, string(step.Action), err); err != nil {
			return true, err
		}
		// Only a buy's resolve or cancel lets the zone go on: not after a Stop,
		// and never a sell's, as a second sale could sell twice.
		if r.stopped() || !r.isBuy(step.OrderID) {
			return true, nil
		}
		stuck[step.OrderID] = true
		return false, nil
	}
	return over, nil
}

// isBuy reports that the journal has a buy of this client order id. Only resolve
// and cancel steps name one.
func (r *Runner) isBuy(id string) bool {
	return slices.ContainsFunc(r.manager.Orders(), func(o zoneorders.Order) bool {
		return o.ClientOrderID == id && o.Side == binancespotdemo.Buy
	})
}

// runKey holds the context of the run on the context of an order's send.
type runKey struct{}

// sender is the exchange as the journal's manager sees it. It sends no order
// once the run is over, also when the claim is already on disk: the order is
// then not_sent, and its leg keeps its other tries.
type sender struct{ Exchange }

func (s sender) Place(ctx context.Context, filters binancespotdemo.Filters,
	order binancespotdemo.NewOrder) (binancespotdemo.PlaceResult, error) {
	if run, ok := ctx.Value(runKey{}).(context.Context); ok && run.Err() != nil {
		return binancespotdemo.PlaceResult{}, fmt.Errorf("%w: zone-demo is stopping", binancespotdemo.ErrNotSent)
	}
	return s.Exchange.Place(ctx, filters, order)
}

// place sends one order. An order that is not accepted is a failed call.
func (r *Runner) place(ctx context.Context, e entry, leg zoneorders.Leg, side binancespotdemo.Side,
	price, quantity binancespotdemo.Decimal) (over bool, err error) {
	order, err := r.manager.Place(ctx, r.filters[e.symbol], zoneorders.Request{
		Zone: e.name, Leg: leg, Symbol: e.symbol, Side: side, Price: price, Quantity: quantity,
	})
	if err != nil {
		return true, r.failed(e.name, "place "+string(leg), err)
	}
	if order.State != zoneorders.StateAccepted {
		r.log.Error("order not accepted", "zone", e.name, "leg", leg, "state", order.State, "error", order.Reason)
		return true, nil
	}
	return false, nil
}

// paused reports that no new zone is wanted. A PAUSE file that cannot be looked
// at counts as one.
func (r *Runner) paused() bool {
	_, err := os.Stat(filepath.Join(r.state, pauseFile))
	return !errors.Is(err, fs.ErrNotExist)
}

// candidates lists the zones of the report that were never admitted or
// declined, in the order they are asked.
func (r *Runner) candidates() []zoneplan.Candidate {
	known := map[string]bool{}
	if r.manager != nil {
		for _, e := range r.entries() {
			known[e.name] = e.admitted || e.declined
		}
	}
	var out []zoneplan.Candidate
	for _, c := range r.report.zones {
		if !known[zoneName(c.Zone)] {
			out = append(out, c)
		}
	}
	zoneplan.SortCandidates(out)
	return out
}

// One account snapshot serves all candidates of a pass, including a failed read.
type admissionPass struct {
	zoneplan.Portfolio
	read bool
}

func (r *Runner) balance(ctx context.Context) *big.Rat {
	account, err := r.client.Account(context.WithoutCancel(ctx))
	usdt, ok := account["USDT"]
	if err == nil && !ok {
		err = errors.New("no USDT balance")
	}
	var available *big.Rat
	if err == nil {
		available = usdt.Free.Rat()
		if r.manager != nil {
			err = r.reservePending(available)
		}
	}
	if err != nil {
		r.stop(err)
		if err.Error() != r.balanceProblem {
			r.log.Error("account", "error", err.Error())
		}
		r.balanceProblem = err.Error()
		return nil
	}
	r.balanceProblem = ""
	return available
}

// ask answers for one candidate with the quote of its symbol. A zone of a
// symbol that is not trading is not asked.
func (r *Runner) ask(ctx context.Context, c zoneplan.Candidate, pass *admissionPass,
	quotes map[string]zoneplan.Quote) (zoneplan.Admission, error) {
	filters := r.filters[c.Zone.Symbol]
	var quote zoneplan.Quote
	// Without filters the symbol is one Admit refuses, and needs no quote.
	if filters.Symbol != "" {
		if filters.Status != trading {
			return zoneplan.Admission{Refusal: notTrading}, nil
		}
		quote = r.quote(ctx, c.Zone.Symbol, quotes)
	}
	admission, err := zoneplan.Admit(c, quote, pass.Portfolio, filters, r.now())
	// A nil balance lets Admit run all earlier checks before the signed read.
	if admission.Refusal != zoneplan.BalanceUnknown || pass.read || ctx.Err() != nil || r.stopped() || (r.manager != nil && r.paused()) {
		return admission, err
	}
	pass.read = true
	pass.Available = r.balance(ctx)
	return zoneplan.Admit(c, quote, pass.Portfolio, filters, r.now())
}

// admit asks for every candidate of the report and takes the first steps of
// each zone it admits.
func (r *Runner) admit(ctx context.Context, quotes map[string]zoneplan.Quote) error {
	if r.report == nil {
		return nil
	}
	pass := admissionPass{Portfolio: r.portfolio()}
	for _, c := range r.candidates() {
		if ctx.Err() != nil || r.stopped() || r.paused() {
			return nil
		}
		name := zoneName(c.Zone)
		admission, err := r.ask(ctx, c, &pass, quotes)
		if ctx.Err() != nil || r.stopped() || r.paused() {
			return nil // a signal, a Stop or PAUSE may have arrived during the quote or balance read
		}
		if err != nil {
			r.log.Error("admit", "zone", name, "error", err.Error())
			continue
		}
		if admission.Refusal != "" {
			r.refused(name, admission.Refusal)
			if admission.Refusal.Final() {
				if err := r.note(name, noteDeclined, declinedNote{Refusal: admission.Refusal, At: r.now().UTC()}); err != nil {
					if err := r.failed(name, "decline", err); err != nil {
						return err
					}
				}
			}
			continue
		}
		note := admittedNote{
			Zone:         zoneFacts(c.Zone),
			PlannedTotal: exact(admission.PlannedTotal),
			UsedTotal:    exact(admission.UsedTotal),
			Target:       zoneplan.Target{}.Read(c.Record, time.Time{}, false),
			At:           r.now().UTC(),
		}
		for _, buy := range admission.Buys {
			note.Buys = append(note.Buys, buyFacts(buy))
		}
		// The note is on disk before the zone's first order.
		if err := r.note(name, noteAdmitted, note); err != nil {
			if err := r.failed(name, "admit", err); err != nil {
				return err
			}
			continue
		}
		pass.count(c.Zone.Symbol, note.At, admission.Buys)
		delete(r.refusals, name)
		r.log.Info("admitted", "zone", name, "buys", note.Buys)
		if err := r.stepZone(ctx, name, quotes); err != nil {
			return err
		}
	}
	return nil
}

// count adds a zone admitted in this pass to the portfolio.
func (portfolio *admissionPass) count(symbol string, at time.Time, buys [3]zoneplan.Buy) {
	// The snapshot predates even the orders already sent in this pass.
	for _, buy := range buys {
		portfolio.Available.Sub(portfolio.Available, new(big.Rat).Mul(buy.Price.Rat(), buy.Quantity.Rat()))
	}
	portfolio.Unfinished = append(portfolio.Unfinished, symbol)
	portfolio.Admitted = append(portfolio.Admitted, at)
}

// refused logs a zone's refusal when it changed.
func (r *Runner) refused(name string, refusal zoneplan.Refusal) {
	if r.refusals[name] == refusal {
		return
	}
	r.refusals[name] = refusal
	r.log.Info("refused", "zone", name, "refusal", refusal)
}
