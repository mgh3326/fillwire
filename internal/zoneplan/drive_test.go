package zoneplan

import (
	"encoding/json"
	"fmt"
	"math/big"
	"slices"
	"testing"
	"time"

	"github.com/mgh3326/fillwire/internal/binancespotdemo"
)

// The driven test plays whole zones against a small simulated exchange. The
// zone is testZone("105", "103", "101", "100.45") with t1 110: it is admitted
// with 4.878 at 105, 4.878 at 103 and 9.756 at 101. A buy pays 0.1 % of its
// quantity in SOL and a sale 0.1 % of its value in USDT.

// tick is one look at the market.
type tick struct {
	at      time.Duration // after confirmed_at
	bid     string        // the ask is 0.01 above it
	fills   []Leg         // open buys the exchange filled since the last look
	steps   int           // take at most this many steps; 0 is until wait
	partial string        // the first sale sent at this look fills only this much
	racing  []Leg         // a buy of these legs fills while it is being canceled
}

// stored is the marks and order facts that survive between two steps of a
// restarting caller. The zone facts and buys of its admission survive too.
type stored struct {
	Marks  Marks       `json:"marks"`
	Orders []*simOrder `json:"orders"`
}

type simOrder struct {
	ID       string    `json:"id"`
	Leg      Leg       `json:"leg"`
	Price    string    `json:"price"`
	Quantity string    `json:"quantity"`
	Open     bool      `json:"open"`
	OpenedAt time.Time `json:"opened_at"`
	Fills    []simFill `json:"fills"`
}

type simFill struct {
	Fill Fill      `json:"fill"`
	At   time.Time `json:"at"`
}

// feed is how the reports differ from ones that carry the t1 fixed at the
// first fill. H is the hour of that fill, the one after confirmation.
type feed struct {
	name       string
	earlyTouch bool // the live market reached top an hour before H
	noReport   bool // nothing is published for H, and no report has a touch
	noT1       bool // no report from H on carries a t1
}

// lossyFeeds cannot give a restarted caller its target back.
var lossyFeeds = []feed{
	{name: "live touch an hour early", earlyTouch: true},
	{name: "no report for the fill's hour", noReport: true},
	{name: "no t1 from the fill's hour on", noT1: true},
}

// mode is how a path is played.
type mode struct {
	feed        feed
	restart     bool // drop everything but what is stored, before every step
	storeTarget bool // the Target is among what is stored
}

type sim struct {
	t       *testing.T
	zone    Zone
	buys    [3]Buy // the admitted plan
	store   stored
	target  Target // memory a restarting caller does not have
	mode    mode
	touched time.Time // the hour the live market first reached top
	now     time.Time
	tick    tick
	bid     string
	trace   []string
}

// record is the newest report: one is published three minutes into each hour.
// Its t1 is 108 at the zone's confirmation and 110 from the next hour on.
func (s *sim) record() Record {
	r := Record{AsOf: s.now.Add(-3 * time.Minute).Truncate(time.Hour), State: "waiting", Eligible: true, T1: dec("110")}
	fillHour := s.zone.ConfirmedAt.Add(time.Hour)
	if s.mode.feed.noReport && r.AsOf.Equal(fillHour) {
		r.AsOf = s.zone.ConfirmedAt // the report before it is still the newest
	}
	if !r.AsOf.After(s.zone.ConfirmedAt) {
		r.T1 = dec("108")
	}
	if s.mode.feed.noT1 && !r.AsOf.Before(fillHour) {
		r.T1 = dec("0")
	}
	if !s.mode.feed.noReport && !s.touched.IsZero() && r.AsOf.After(s.touched) {
		r.State, r.TouchOpen = "open", s.touched
	}
	return r
}

func newSim(t *testing.T, m mode) *sim {
	s := &sim{t: t, zone: testZone("105", "103", "101", "100.45"), mode: m, now: base.Add(5 * time.Minute)}
	// Every path's first fill that can lead to a t1 mark is in the hour after
	// confirmation.
	if m.feed.earlyTouch {
		s.touched = base
	}
	admitted, err := Admit(Candidate{Zone: s.zone, Record: s.record()}, quoteAt("106", "106.01", s.now),
		Portfolio{Available: rat("10000")}, solFilters(), s.now)
	if err != nil || admitted.Refusal != "" {
		t.Fatalf("Admit: %v %q", err, admitted.Refusal)
	}
	s.buys = admitted.Buys
	s.target = Target{}.Read(s.record(), time.Time{}, false)
	return s
}

// facts builds what Next takes from the stored marks and orders, the quote and
// the newest record.
func (s *sim) facts() Entered {
	var orders []Order
	var buys, sells []Fill
	var firstFill time.Time
	held := new(big.Rat)
	for _, o := range s.store.Orders {
		filled := new(big.Rat)
		for _, f := range o.Fills {
			quantity := f.Fill.Quantity.Rat()
			filled.Add(filled, quantity)
			if o.Leg == Exit {
				sells = append(sells, f.Fill)
				held.Sub(held, quantity)
				continue
			}
			buys = append(buys, f.Fill)
			held.Add(held, quantity.Sub(quantity, f.Fill.Commission.Rat()))
			if firstFill.IsZero() || f.At.Before(firstFill) {
				firstFill = f.At
			}
		}
		state := OrderFinal
		if o.Open {
			state = OrderOpen
		}
		orders = append(orders, Order{ID: o.ID, Leg: o.Leg, State: state, OpenedAt: o.OpenedAt, Filled: s.decimal(filled)})
	}
	result, err := Summarize(s.zone, buys, sells)
	if err != nil {
		s.t.Fatalf("Summarize: %v", err)
	}
	if held.Sign() < 0 {
		s.t.Fatalf("after %v: sold more than held", s.trace)
	}
	s.target = s.target.Read(s.record(), firstFill, s.store.Marks.T1 != nil)
	return Entered{Zone: s.zone, T1: s.target.T1, Marks: s.store.Marks, Orders: orders, Held: s.decimal(held),
		AveragePaid: result.AverageBuy, Quote: s.quote(), Filters: solFilters()}
}

func (s *sim) decimal(value *big.Rat) binancespotdemo.Decimal {
	out, err := decimal(value)
	if err != nil {
		s.t.Fatalf("decimal %s: %v", value, err)
	}
	return out
}

func (s *sim) quote() Quote {
	ask := s.decimal(new(big.Rat).Add(rat(s.bid), rat("0.01")))
	return Quote{Bid: dec(s.bid), Ask: ask, ReceivedAt: s.now}
}

func (s *sim) order(match func(*simOrder) bool) *simOrder {
	if i := slices.IndexFunc(s.store.Orders, match); i >= 0 {
		return s.store.Orders[i]
	}
	return nil
}

func (s *sim) fill(o *simOrder, price, quantity string) {
	commission, asset := new(big.Rat).Mul(rat(quantity), rat("0.001")), "SOL"
	if o.Leg == Exit {
		commission, asset = commission.Mul(commission, rat(price)), "USDT"
	}
	o.Fills = append(o.Fills, simFill{At: s.now,
		Fill: Fill{Price: dec(price), Quantity: dec(quantity), Commission: s.decimal(commission), CommissionAsset: asset}})
}

// apply does what a step says and checks what must hold for every step.
func (s *sim) apply(step Step, held *big.Rat) {
	marks := &s.store.Marks
	store := func(slot **Mark) {
		if *slot != nil {
			s.t.Fatalf("after %v: a mark is replaced by %+v", s.trace, step.Mark)
		}
		mark := step.Mark
		*slot = &mark
	}
	switch step.Action {
	case StepBuy:
		if marks.Exit != nil || marks.T1 != nil {
			s.t.Fatalf("after %v: a buy follows a mark", s.trace)
		}
		i := slices.IndexFunc(s.buys[:], func(b Buy) bool { return b.Leg == step.Leg })
		s.store.Orders = append(s.store.Orders, &simOrder{ID: fmt.Sprintf("b%d", i+1), Leg: step.Leg,
			Price: s.buys[i].Price.String(), Quantity: s.buys[i].Quantity.String(), Open: true, OpenedAt: s.now})
		s.log("buy %s", step.Leg)
	case StepSell:
		if step.Quantity.Rat().Cmp(held) > 0 || step.Quantity.Sign() == 0 {
			s.t.Fatalf("after %v: selling %s of %s held", s.trace, step.Quantity, held.FloatString(9))
		}
		sales := 0
		for _, o := range s.store.Orders {
			if o.Leg != Exit {
				continue
			}
			sales++
			if o.Open {
				s.t.Fatalf("after %v: a second open sale", s.trace)
			}
		}
		o := &simOrder{ID: fmt.Sprintf("s%d", sales+1), Leg: Exit, Price: step.Price.String(),
			Quantity: step.Quantity.String(), Open: true, OpenedAt: s.now}
		s.store.Orders = append(s.store.Orders, o)
		s.log("sell %s @ %s", step.Quantity, step.Price)
		if step.Price.Cmp(dec(s.bid)) > 0 {
			return
		}
		if s.tick.partial != "" {
			s.fill(o, s.bid, s.tick.partial)
			s.tick.partial = ""
			return
		}
		s.fill(o, s.bid, o.Quantity)
		o.Open = false
	case StepCancel:
		o := s.order(func(o *simOrder) bool { return o.ID == step.OrderID })
		if o == nil || !o.Open {
			s.t.Fatalf("after %v: cancel of %q, which is not open", s.trace, step.OrderID)
		}
		if slices.Contains(s.tick.racing, o.Leg) {
			s.fill(o, o.Price, o.Quantity)
		}
		o.Open = false
		s.log("cancel %s", step.OrderID)
	case StepMarkExit:
		store(&marks.Exit)
		s.log("exit %s", step.Mark.Reason)
	case StepMarkT1:
		store(&marks.T1)
		s.log("t1 %s", step.Mark.T1)
	case StepMarkHalf:
		store(&marks.Half)
		s.log("half %s", step.Mark.Quantity)
	case StepFinish:
		if s.order(func(o *simOrder) bool { return o.Open }) != nil {
			s.t.Fatalf("after %v: finish with an open order", s.trace)
		}
		if step.Quantity.Rat().Cmp(held) != 0 {
			s.t.Fatalf("after %v: finish says %s is unsold, not %s", s.trace, step.Quantity, held.FloatString(9))
		}
		s.log("finish %s", step.Quantity)
	default:
		s.t.Fatalf("after %v: step %+v", s.trace, step)
	}
}

func (s *sim) log(format string, args ...any) {
	s.trace = append(s.trace, fmt.Sprintf(format, args...))
}

// restartCaller keeps what is stored, as JSON, and nothing else.
func (s *sim) restartCaller() {
	reload := func(from, to any) {
		data, err := json.Marshal(from)
		if err == nil {
			err = json.Unmarshal(data, to)
		}
		if err != nil {
			s.t.Fatal(err)
		}
	}
	var store stored
	reload(s.store, &store)
	var target Target
	if s.mode.storeTarget {
		reload(s.target, &target)
	}
	s.store, s.target = store, target
}

// play runs the ticks until the zone finishes and returns every step but wait.
// atTheLastLook also requires the finish to come at the last tick.
func (s *sim) play(ticks []tick, atTheLastLook bool) []string {
	for n, look := range ticks {
		s.tick, s.bid, s.now = look, look.bid, base.Add(look.at)
		if s.touched.IsZero() && s.quote().Ask.Cmp(s.zone.Top) <= 0 {
			s.touched = s.now.Truncate(time.Hour)
		}
		for _, leg := range look.fills {
			o := s.order(func(o *simOrder) bool { return o.Leg == leg && o.Open })
			if o == nil {
				s.t.Fatalf("after %v: no open buy of %s to fill", s.trace, leg)
			}
			s.fill(o, o.Price, o.Quantity)
			o.Open = false
		}
		for taken := 0; look.steps == 0 || taken < look.steps; taken++ {
			if s.mode.restart {
				s.restartCaller()
			}
			facts := s.facts()
			step, err := Next(facts, s.now)
			if err != nil {
				s.t.Fatalf("after %v: %v", s.trace, err)
			}
			if step.Action == StepWait {
				break
			}
			s.apply(step, facts.Held.Rat())
			if step.Action == StepFinish {
				if atTheLastLook && n != len(ticks)-1 {
					s.t.Fatalf("after %v: finished at look %d of %d", s.trace, n+1, len(ticks))
				}
				return s.trace
			}
			if taken > 20 {
				s.t.Fatalf("after %v: no end of steps", s.trace)
			}
		}
	}
	s.t.Fatalf("after %v: the zone did not finish", s.trace)
	return nil
}

func TestDrivenPaths(t *testing.T) {
	// Every path but two starts by sending the three buys.
	threeBuys := func(rest ...string) []string {
		return append([]string{"buy entry1", "buy entry2", "buy entry3"}, rest...)
	}
	first := tick{at: 5 * time.Minute, bid: "106"}
	oneStep := tick{at: 5 * time.Minute, bid: "106", steps: 1}
	fillOne := tick{at: 70 * time.Minute, bid: "104.5", fills: []Leg{Entry1}}
	at := func(after time.Duration, bid string) tick { return tick{at: after, bid: bid} }
	atT1 := at(3*time.Hour, "110")
	// halved is a t1 path up to the sale of the half.
	halved := func(rest ...string) []string {
		return threeBuys(append([]string{"t1 110", "cancel b2", "cancel b3", "half 2.436561", "sell 2.436 @ 109.67"}, rest...)...)
	}

	paths := []struct {
		name  string
		ticks []tick
		want  []string
	}{
		{"never touched until expiry",
			[]tick{first, at(time.Hour, "108"), at(24*time.Hour, "106"), at(48*time.Hour-time.Second, "107"), at(48*time.Hour, "107")},
			threeBuys("exit unfilled", "cancel b1", "cancel b2", "cancel b3", "finish 0")},
		{"stopped with one buy filled",
			[]tick{first, fillOne, at(2*time.Hour, "103.5"), at(3*time.Hour, "100.4")},
			threeBuys("exit stopped", "cancel b2", "cancel b3", "sell 4.873 @ 100.09", "finish 0.000122")},
		{"stopped with two buys filled",
			[]tick{first, fillOne, {at: 80 * time.Minute, bid: "102.5", fills: []Leg{Entry2}}, at(3*time.Hour, "100.4")},
			threeBuys("exit stopped", "cancel b3", "sell 9.746 @ 100.09", "finish 0.000244")},
		{"stopped with three buys filled",
			[]tick{first, {at: 70 * time.Minute, bid: "102.5", fills: []Leg{Entry1, Entry2}},
				{at: 90 * time.Minute, bid: "100.9", fills: []Leg{Entry3}}, at(3*time.Hour, "100.4")},
			threeBuys("exit stopped", "sell 19.492 @ 100.09", "finish 0.000488")},
		{"t1 then breakeven",
			[]tick{first, fillOne, atT1, at(4*time.Hour, "105.01"), at(5*time.Hour, "105")},
			halved("exit breakeven", "sell 2.437 @ 104.68", "finish 0.000122")},
		{"t1 then target2",
			[]tick{first, fillOne, atT1, at(4*time.Hour, "114.99"), at(5*time.Hour, "115")},
			halved("exit target2", "sell 2.437 @ 114.65", "finish 0.000122")},
		{"t1 then expiry",
			[]tick{first, fillOne, atT1, at(4*time.Hour, "108"), at(48*time.Hour, "108")},
			halved("exit expiry", "sell 2.437 @ 107.67", "finish 0.000122")},
		{"a sale that fills in part and is replaced",
			[]tick{first, fillOne, {at: 3 * time.Hour, bid: "100.4", partial: "2"},
				at(3*time.Hour+2*time.Second, "100.4"), at(3*time.Hour+5*time.Second, "100.4")},
			threeBuys("exit stopped", "cancel b2", "cancel b3", "sell 4.873 @ 100.09",
				"cancel s1", "sell 2.873 @ 100.09", "finish 0.000122")},
		{"a sale of the half that fills in part and is replaced",
			[]tick{first, fillOne, {at: 3 * time.Hour, bid: "110", partial: "1"},
				at(3*time.Hour+5*time.Second, "110"), at(4*time.Hour, "105")},
			halved("cancel s1", "sell 1.436 @ 109.67", "exit breakeven", "sell 2.437 @ 104.68", "finish 0.000122")},
		{"a buy that fills while it is canceled after t1",
			[]tick{first, fillOne, {at: 3 * time.Hour, bid: "110", racing: []Leg{Entry2}}, at(4*time.Hour, "104")},
			threeBuys("t1 110", "cancel b2", "cancel b3", "half 4.873122", "sell 4.873 @ 109.67",
				"exit breakeven", "sell 4.873 @ 103.68", "finish 0.000244")},
		{"a buy that fills while it is canceled at expiry",
			[]tick{first, {at: 48 * time.Hour, bid: "104", racing: []Leg{Entry1}}},
			threeBuys("exit unfilled", "cancel b1", "cancel b2", "cancel b3", "sell 4.873 @ 103.68", "finish 0.000122")},
		{"t1 before the other buys are sent",
			[]tick{oneStep, {at: 70 * time.Minute, bid: "110", fills: []Leg{Entry1}}, at(4*time.Hour, "105")},
			[]string{"buy entry1", "t1 110", "half 2.436561", "sell 2.436 @ 109.67",
				"exit breakeven", "sell 2.437 @ 104.68", "finish 0.000122"}},
		{"stopped before the other buys are sent",
			[]tick{oneStep, {at: 70 * time.Minute, bid: "100.4", fills: []Leg{Entry1}}},
			[]string{"buy entry1", "exit stopped", "sell 4.873 @ 100.09", "finish 0.000122"}},
	}
	check := func(t *testing.T, got, want []string) {
		t.Helper()
		if !slices.Equal(got, want) {
			t.Errorf("steps = %q\nwant %q", got, want)
		}
	}
	for _, path := range paths {
		// The reports give the target back, so marks and orders are enough.
		t.Run(path.name, func(t *testing.T) {
			check(t, newSim(t, mode{}).play(path.ticks, true), path.want)
		})
		t.Run(path.name+", restarted with marks and orders only", func(t *testing.T) {
			check(t, newSim(t, mode{restart: true}).play(path.ticks, true), path.want)
		})
		// The lossy feeds do not: a restarted caller does what an
		// uninterrupted one does because it stored the Target. The t1 in force
		// differs from the path's, so it is held against that run.
		for _, f := range lossyFeeds {
			t.Run(path.name+", "+f.name+", restarted", func(t *testing.T) {
				want := newSim(t, mode{feed: f}).play(path.ticks, false)
				got := newSim(t, mode{feed: f, restart: true, storeTarget: true}).play(path.ticks, false)
				check(t, got, want)
			})
		}
	}
}
