package zonedemo

import (
	"bytes"
	"encoding/json"
	"math/big"
	"os"
	"path/filepath"
	"slices"
	"time"

	"github.com/mgh3326/fillwire/internal/binancespotdemo"
	"github.com/mgh3326/fillwire/internal/zoneorders"
	"github.com/mgh3326/fillwire/internal/zoneplan"
)

const (
	resultsFile = "results.json"
	// The file is written again, unchanged, before it is a minute old.
	resultsAfter = time.Minute - passEvery
	places       = 8 // of a value that is not a finite decimal
)

// The stored states of a zone.
const (
	stateEntered  = "entered"
	stateFinished = "finished"
)

type results struct {
	UpdatedAt  time.Time    `json:"updated_at"`
	SignalAsOf *time.Time   `json:"signal_as_of"`
	Paused     bool         `json:"paused"`
	Zones      []zoneResult `json:"zones"` // newest admission first
}

// zoneResult is one admitted zone. A value that is not known is null.
type zoneResult struct {
	PlannedTotal *string    `json:"planned_total"`
	UsedTotal    *string    `json:"used_total"`
	Name         string     `json:"name"`
	Symbol       string     `json:"symbol"`
	State        string     `json:"state"`
	AdmittedAt   time.Time  `json:"admitted_at"`
	FinishedAt   *time.Time `json:"finished_at"`

	FormedOpen  time.Time               `json:"formed_open"`
	ConfirmedAt time.Time               `json:"confirmed_at"`
	ExpiresAt   time.Time               `json:"expires_at"`
	Top         binancespotdemo.Decimal `json:"top"`
	Mid         binancespotdemo.Decimal `json:"mid"`
	Bottom      binancespotdemo.Decimal `json:"bottom"`
	Stop        binancespotdemo.Decimal `json:"stop"`
	Buys        []buyFacts              `json:"buys"`

	T1    *string     `json:"t1"` // the one in force
	Marks marksResult `json:"marks"`

	Orders []orderResult `json:"orders"`

	Bought      *string `json:"bought"`
	Sold        *string `json:"sold"`
	AverageBuy  *string `json:"average_buy"`
	AverageSell *string `json:"average_sell"`
	Gross       *string `json:"gross"`
	Commissions *string `json:"commissions"`
	Net         *string `json:"net"`
	PlannedLoss *string `json:"planned_loss"`
	R           *string `json:"r"` // net ÷ planned loss
}

type marksResult struct {
	T1   *markResult `json:"t1"`
	Half *markResult `json:"half"`
	Exit *markResult `json:"exit"`
}

type markResult struct {
	Reason   zoneplan.Reason `json:"reason"`
	At       time.Time       `json:"at"`
	Bid      *string         `json:"bid"`
	Quantity *string         `json:"quantity"`
	T1       *string         `json:"t1"`
}

type orderResult struct {
	ClientOrderID string                  `json:"client_order_id"`
	Leg           zoneorders.Leg          `json:"leg"`
	Attempt       int                     `json:"attempt"`
	Side          binancespotdemo.Side    `json:"side"`
	Price         binancespotdemo.Decimal `json:"price"`
	Quantity      binancespotdemo.Decimal `json:"quantity"`
	ClaimedAt     time.Time               `json:"claimed_at"`
	State         zoneorders.State        `json:"state"`
	Status        *string                 `json:"status"`
	Reason        *string                 `json:"reason"`
	Fills         []fillResult            `json:"fills"`
}

type fillResult struct {
	Time            time.Time               `json:"time"`
	Price           binancespotdemo.Decimal `json:"price"`
	Quantity        binancespotdemo.Decimal `json:"quantity"`
	Commission      binancespotdemo.Decimal `json:"commission"`
	CommissionAsset string                  `json:"commission_asset"`
}

// text is nil for an empty string.
func text(s string) *string {
	if s == "" {
		return nil
	}
	return &s
}

// known is nil for zero, which stands for no value.
func known(d binancespotdemo.Decimal) *string {
	if d.Sign() == 0 {
		return nil
	}
	return text(d.String())
}

// exact writes a value in full, or rounded when it has no finite form, and nil
// for an unknown value.
func exact(value *big.Rat) *string {
	if value == nil {
		return nil
	}
	n, finite := value.FloatPrec()
	if !finite {
		n = places
	}
	return text(value.FloatString(n))
}

func mark(m *zoneplan.Mark) *markResult {
	if m == nil {
		return nil
	}
	return &markResult{Reason: m.Reason, At: m.At, Bid: known(m.Bid), Quantity: known(m.Quantity), T1: known(m.T1)}
}

func orderOf(o zoneorders.Order) orderResult {
	out := orderResult{
		ClientOrderID: o.ClientOrderID, Leg: o.Leg, Attempt: o.Attempt, Side: o.Side, Price: o.Price, Quantity: o.Quantity,
		ClaimedAt: o.ClaimedAt, State: o.State, Status: text(o.Status), Reason: text(o.Reason), Fills: []fillResult{},
	}
	for _, f := range o.Fills {
		out.Fills = append(out.Fills, fillResult{Time: f.Time, Price: f.Price, Quantity: f.Quantity,
			Commission: f.Commission, CommissionAsset: f.CommissionAsset})
	}
	return out
}

// zoneResults lists every admitted zone, the newest first. A zone whose notes
// cannot be read is left out; entered logs it.
func (r *Runner) zoneResults() []zoneResult {
	orders := r.ordersByZone()
	out := []zoneResult{}
	for _, e := range r.entries() {
		if !e.admitted || e.err != nil {
			continue
		}
		facts := e.facts
		z := zoneResult{
			Name: e.name, Symbol: e.symbol, State: stateEntered, AdmittedAt: facts.At,
			FormedOpen: facts.Zone.FormedOpen, ConfirmedAt: facts.Zone.ConfirmedAt, ExpiresAt: facts.Zone.ExpiresAt,
			Top: facts.Zone.Top, Mid: facts.Zone.Mid, Bottom: facts.Zone.Bottom, Stop: facts.Zone.Stop, Buys: facts.Buys,
			PlannedTotal: facts.PlannedTotal, UsedTotal: facts.UsedTotal,
			T1: known(e.target.T1), Marks: marksResult{T1: mark(e.marks.T1), Half: mark(e.marks.Half), Exit: mark(e.marks.Exit)},
			Orders: []orderResult{},
		}
		if e.marks.T1 != nil && e.marks.T1.T1.Sign() > 0 {
			z.T1 = known(e.marks.T1.T1)
		}
		if e.finished {
			z.State, z.FinishedAt = stateFinished, &e.finishedAt
		}
		for _, o := range orders[e.name] {
			z.Orders = append(z.Orders, orderOf(o))
		}
		result, err := summarize(e.zone(), orders[e.name])
		if err != nil {
			r.log.Error("zone result", "zone", e.name, "error", err.Error())
		} else {
			z.Bought, z.Sold = exact(result.Bought), exact(result.Sold)
			z.AverageBuy, z.AverageSell = exact(result.AverageBuy), exact(result.AverageSell)
			z.Gross, z.Commissions, z.Net = exact(result.Gross), exact(result.Commissions), exact(result.Net)
			z.PlannedLoss = exact(result.PlannedLoss)
			// Without a planned loss above zero there is nothing to measure by.
			if result.Net != nil && result.PlannedLoss.Sign() > 0 {
				z.R = exact(new(big.Rat).Quo(result.Net, result.PlannedLoss))
			}
		}
		out = append(out, z)
	}
	slices.Reverse(out)
	return out
}

// writeResults writes results.json when something in it changed or it is nearly
// a minute old. A failure is logged and the next pass tries again.
func (r *Runner) writeResults(paused bool) {
	out := results{Paused: paused, Zones: r.zoneResults()}
	if r.report != nil {
		out.SignalAsOf = &r.report.asOf
	}
	body, err := json.Marshal(out)
	if err != nil {
		r.log.Error("results", "error", err.Error())
		return
	}
	now := r.now()
	if bytes.Equal(body, r.written) && now.Sub(r.writtenAt) < resultsAfter {
		return
	}
	out.UpdatedAt = now.UTC()
	data, err := json.MarshalIndent(out, "", "  ")
	if err == nil {
		err = replaceFile(filepath.Join(r.state, resultsFile), append(data, '\n'))
	}
	if err != nil {
		r.log.Error("results", "error", err.Error())
		return
	}
	r.written, r.writtenAt = body, now
}

// replaceFile writes data to a temporary file beside path and renames it over
// path, so that a reader sees the old file or the new one.
func replaceFile(path string, data []byte) error {
	file, err := os.CreateTemp(filepath.Dir(path), filepath.Base(path)+".*.tmp")
	if err != nil {
		return err
	}
	_, err = file.Write(data)
	if err == nil {
		err = file.Sync()
	}
	if closeErr := file.Close(); err == nil {
		err = closeErr
	}
	if err == nil {
		err = os.Rename(file.Name(), path)
	}
	if err != nil {
		_ = os.Remove(file.Name())
	}
	return err
}
