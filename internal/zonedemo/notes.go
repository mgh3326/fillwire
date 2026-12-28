package zonedemo

import (
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/mgh3326/fillwire/internal/binancespotdemo"
	"github.com/mgh3326/fillwire/internal/zoneorders"
	"github.com/mgh3326/fillwire/internal/zoneplan"
)

// The note keys of a zone. Each key is written once.
const (
	noteAdmitted = "admitted"
	noteDeclined = "declined"
	noteFinished = "finished"
	noteMarkT1   = "mark/t1"
	noteMarkHalf = "mark/half"
	noteMarkExit = "mark/exit"
	noteTarget   = "target/" // followed by n, from 1; the highest n is current
)

// zoneFacts and buyFacts are zoneplan.Zone and zoneplan.Buy as they are stored.
type zoneFacts struct {
	Symbol      string                  `json:"symbol"`
	FormedOpen  time.Time               `json:"formed_open"`
	ConfirmedAt time.Time               `json:"confirmed_at"`
	ExpiresAt   time.Time               `json:"expires_at"`
	Top         binancespotdemo.Decimal `json:"top"`
	Mid         binancespotdemo.Decimal `json:"mid"`
	Bottom      binancespotdemo.Decimal `json:"bottom"`
	Stop        binancespotdemo.Decimal `json:"stop"`
}

type buyFacts struct {
	Leg      zoneplan.Leg            `json:"leg"`
	Price    binancespotdemo.Decimal `json:"price"`
	Quantity binancespotdemo.Decimal `json:"quantity"`
}

type admittedNote struct {
	PlannedTotal *string         `json:"planned_total,omitempty"`
	UsedTotal    *string         `json:"used_total,omitempty"`
	Zone         zoneFacts       `json:"zone"`
	Buys         []buyFacts      `json:"buys"`
	Target       zoneplan.Target `json:"target"`
	At           time.Time       `json:"at"`
}

type declinedNote struct {
	Refusal zoneplan.Refusal `json:"refusal"`
	At      time.Time        `json:"at"`
}

type finishedNote struct {
	At     time.Time               `json:"at"`
	Unsold binancespotdemo.Decimal `json:"unsold"`
}

// entry is what the notes say about one zone. A zone with the admitted note and
// no finished note is entered.
type entry struct {
	name, symbol string
	admitted     bool
	declined     bool
	finished     bool
	finishedAt   time.Time
	facts        admittedNote
	marks        zoneplan.Marks
	target       zoneplan.Target // the current one
	targets      int             // how many target notes there are
	err          error           // a note cannot be read
}

func (e entry) entered() bool { return e.admitted && !e.finished }

// zone is the fixed facts from the admission.
func (e entry) zone() zoneplan.Zone { return zoneplan.Zone(e.facts.Zone) }

// read reads the notes of one zone.
func (r *Runner) read(name string) entry {
	symbol, _, _ := strings.Cut(name, "/")
	e := entry{name: name, symbol: symbol}
	get := func(key string, out any) bool {
		content, ok := r.manager.ReadNote(name, key)
		if ok {
			if err := json.Unmarshal(content, out); err != nil && e.err == nil {
				e.err = fmt.Errorf("the note %s cannot be read: %w", key, err)
			}
		}
		return ok
	}
	e.admitted = get(noteAdmitted, &e.facts)
	_, e.declined = r.manager.ReadNote(name, noteDeclined)
	var finished finishedNote
	e.finished = get(noteFinished, &finished)
	e.finishedAt = finished.At
	for key, mark := range map[string]**zoneplan.Mark{noteMarkT1: &e.marks.T1, noteMarkHalf: &e.marks.Half, noteMarkExit: &e.marks.Exit} {
		var m zoneplan.Mark
		if get(key, &m) {
			*mark = &m
		}
	}
	e.target = e.facts.Target
	for n := 1; ; n++ {
		var target zoneplan.Target
		if !get(noteTarget+strconv.Itoa(n), &target) {
			break
		}
		e.target, e.targets = target, n
	}
	return e
}

// entries reads every zone of the journal, in journal order, which for admitted
// zones is the order of admission.
func (r *Runner) entries() []entry {
	names := r.manager.Zones()
	out := make([]entry, len(names))
	for i, name := range names {
		out[i] = r.read(name)
	}
	return out
}

// entered lists the zones that have steps to take, in the order admitted. A
// zone whose notes cannot be read is logged and left alone.
func (r *Runner) entered() []entry {
	var out []entry
	for _, e := range r.entries() {
		switch {
		case !e.entered():
		case e.err != nil:
			r.log.Error("zone left alone", "zone", e.name, "error", e.err.Error())
		default:
			out = append(out, e)
		}
	}
	return out
}

// note stores v under a key of a zone.
func (r *Runner) note(zone, key string, v any) error {
	content, err := json.Marshal(v)
	if err != nil {
		return err
	}
	return r.manager.Note(zone, key, content)
}

// ordersByZone groups the journal's orders, keeping claim order.
func (r *Runner) ordersByZone() map[string][]zoneorders.Order {
	out := map[string][]zoneorders.Order{}
	for _, o := range r.manager.Orders() {
		out[o.Zone] = append(out[o.Zone], o)
	}
	return out
}

// planOrders says of each order what zoneplan needs to know. stuck holds the
// client order ids of the buys whose resolve or cancel failed.
func planOrders(orders []zoneorders.Order, stuck map[string]bool) ([]zoneplan.Order, error) {
	out := make([]zoneplan.Order, 0, len(orders))
	for _, o := range orders {
		filled := new(big.Rat)
		for _, f := range o.Fills {
			filled.Add(filled, f.Quantity.Rat())
		}
		sum, err := decimalOf(filled)
		if err != nil {
			return nil, err
		}
		p := zoneplan.Order{ID: o.ClientOrderID, Leg: zoneplan.Leg(o.Leg), Filled: sum, Stuck: stuck[o.ClientOrderID]}
		switch o.State {
		case zoneorders.StateClaimed, zoneorders.StateUncertain:
			p.State = zoneplan.OrderUnknown
		case zoneorders.StateAccepted:
			p.State, p.OpenedAt = zoneplan.OrderOpen, o.ClaimedAt
		case zoneorders.StateDone:
			p.State = zoneplan.OrderFinal
		case zoneorders.StateRejected, zoneorders.StateNotSent, zoneorders.StateAbsent:
			p.State, p.Tries = zoneplan.OrderNeverAccepted, 1
		default:
			return nil, fmt.Errorf("order %s has the state %q", o.ClientOrderID, o.State)
		}
		out = append(out, p)
	}
	return out, nil
}

// decimalOf turns a sum of decimals back into one; such a sum has a finite
// number of places.
func decimalOf(value *big.Rat) (binancespotdemo.Decimal, error) {
	places, exact := value.FloatPrec()
	if !exact {
		return binancespotdemo.Decimal{}, errors.New("a sum of fills is not a decimal")
	}
	return binancespotdemo.ParseDecimal(value.FloatString(places))
}

// summarize adds up the zone's own fills.
func summarize(zone zoneplan.Zone, orders []zoneorders.Order) (zoneplan.Result, error) {
	var buys, sells []zoneplan.Fill
	for _, o := range orders {
		for _, f := range o.Fills {
			fill := zoneplan.Fill{Price: f.Price, Quantity: f.Quantity, Commission: f.Commission, CommissionAsset: f.CommissionAsset}
			if o.Side == binancespotdemo.Buy {
				buys = append(buys, fill)
			} else {
				sells = append(sells, fill)
			}
		}
	}
	return zoneplan.Summarize(zone, buys, sells)
}

// firstFill is the time of the zone's earliest own fill, zero before one.
func firstFill(orders []zoneorders.Order) time.Time {
	var first time.Time
	for _, o := range orders {
		for _, f := range o.Fills {
			if first.IsZero() || f.Time.Before(first) {
				first = f.Time
			}
		}
	}
	return first
}

// reservePending subtracts only buys still to send. Accepted orders are
// already reflected in the free balance. A target or exit mark ends buying.
func (r *Runner) reservePending(available *big.Rat) error {
	orders := r.ordersByZone()
	for _, e := range r.entries() {
		if !e.entered() || e.marks.T1 != nil || e.marks.Exit != nil {
			continue
		}
		if e.err != nil {
			return e.err
		}
		planned, err := planOrders(orders[e.name], nil)
		if err != nil {
			return err
		}
		// Budget for the case where resolution finds a lost request
		// absent. It consumes one try and can leave another buy to send.
		// Only this local projection changes. Next still resolves it first.
		for i, order := range planned {
			if order.State == zoneplan.OrderUnknown && order.Leg != zoneplan.Exit {
				planned[i].State, planned[i].Tries = zoneplan.OrderNeverAccepted, 1
			}
		}
		entered := zoneplan.Entered{Orders: planned}
		for _, buy := range e.facts.Buys {
			if entered.MayBuy(buy.Leg) {
				available.Sub(available, new(big.Rat).Mul(buy.Price.Rat(), buy.Quantity.Rat()))
			}
		}
	}
	return nil
}

// portfolio is what the zones of the journal say about taking one more.
func (r *Runner) portfolio() zoneplan.Portfolio {
	var out zoneplan.Portfolio
	var done []entry
	for _, e := range r.entries() {
		if !e.admitted {
			continue
		}
		if e.finished {
			done = append(done, e)
		} else {
			out.Unfinished = append(out.Unfinished, e.symbol)
		}
		if !e.facts.At.IsZero() {
			out.Admitted = append(out.Admitted, e.facts.At)
		}
	}
	slices.SortStableFunc(done, func(a, b entry) int { return a.finishedAt.Compare(b.finishedAt) })
	orders := r.ordersByZone()
	results := make([]zoneplan.Result, 0, len(done))
	for _, e := range done {
		result, err := summarize(e.zone(), orders[e.name])
		if err != nil {
			r.log.Error("zone result left out of the loss streak", "zone", e.name, "error", err.Error())
			continue
		}
		results = append(results, result)
	}
	out.LossStreak = zoneplan.LossStreak(results)
	return out
}
