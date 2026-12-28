package zoneplan

import (
	"cmp"
	"fmt"
	"math/big"
	"slices"
	"strings"
	"time"

	"github.com/mgh3326/fillwire/internal/binancespotdemo"
)

// Leg is one order slot of a zone. An entry leg buys and the exit leg sells.
type Leg string

// The legs.
const (
	Entry1 Leg = "entry1"
	Entry2 Leg = "entry2"
	Entry3 Leg = "entry3"
	Exit   Leg = "exit"
)

// Buy is one entry order of an admitted zone, as Filters.Fit rounded it.
type Buy struct {
	Leg      Leg
	Price    binancespotdemo.Decimal
	Quantity binancespotdemo.Decimal
}

// Refusal says why a zone is not admitted. The zero value is no refusal.
type Refusal string

// The refusals, in the order Admit checks them.
const (
	SymbolNotAllowed    Refusal = "symbol_not_allowed"
	SignalStale         Refusal = "signal_stale"
	Expired             Refusal = "expired"
	NotWaiting          Refusal = "not_waiting"
	NotEligible         Refusal = "not_eligible"
	QuoteStale          Refusal = "quote_stale"
	AlreadyTouched      Refusal = "already_touched"
	SymbolBusy          Refusal = "symbol_busy"
	TooManyZones        Refusal = "too_many_zones"
	TooManyEntries      Refusal = "too_many_entries"
	BalanceUnknown      Refusal = "balance_unknown"
	InsufficientBalance Refusal = "insufficient_balance"
	OrderFilter         Refusal = "order_filter"
)

// Final reports that the caller never asks for this zone again. Every other
// refusal may change later.
func (r Refusal) Final() bool { return r == AlreadyTouched }

// Admission is three buys or one refusal.
type Admission struct {
	Refusal      Refusal  // empty when the zone is admitted
	Buys         [3]Buy   // entry1, entry2 and entry3 when admitted
	PlannedTotal *big.Rat // after the loss streak
	UsedTotal    *big.Rat // after the balance cap, before rounding orders
}

// Portfolio is what the caller's other zones say about taking one more.
type Portfolio struct {
	Available  *big.Rat    // free USDT less pending buys, nil when unknown
	Unfinished []string    // the symbol of every unfinished zone
	Admitted   []time.Time // when zones were admitted; at least those of the last hour
	LossStreak int         // see LossStreak
}

// Candidate is a zone with the record the caller read of it.
type Candidate struct {
	Zone   Zone
	Record Record
}

// SortCandidates puts candidates in the order the caller admits them: the
// earlier confirmed_at first, then the higher top, then by symbol.
func SortCandidates(candidates []Candidate) {
	slices.SortStableFunc(candidates, func(a, b Candidate) int {
		return cmp.Or(a.Zone.ConfirmedAt.Compare(b.Zone.ConfirmedAt), b.Zone.Top.Cmp(a.Zone.Top),
			strings.Compare(a.Zone.Symbol, b.Zone.Symbol))
	})
}

const (
	maxSignalAge  = 90 * time.Minute
	maxZones      = 5
	maxEntries    = 5
	entryWindow   = time.Hour
	stateWaiting  = "waiting"
	lossesToHalve = 2
	riskPerZone   = 100  // USDT: the zone total is this over the stop share
	maxZoneInUSDT = 2000 // USDT
)

var symbols = []string{"BTCUSDT", "ETHUSDT", "SOLUSDT", "XRPUSDT", "DOGEUSDT"}

// Admit answers whether the candidate may be entered now, and with which buys.
// filters must be the zone symbol's. The error is for invalid zone facts and
// for filters of another symbol, not for a refusal.
func Admit(c Candidate, quote Quote, portfolio Portfolio, filters binancespotdemo.Filters, now time.Time) (Admission, error) {
	if err := c.Zone.check(); err != nil {
		return Admission{}, err
	}
	refuse := func(r Refusal) (Admission, error) { return Admission{Refusal: r}, nil }
	entries := 0
	for _, at := range portfolio.Admitted {
		if now.Sub(at) <= entryWindow {
			entries++
		}
	}
	switch {
	case !slices.Contains(symbols, c.Zone.Symbol):
		return refuse(SymbolNotAllowed)
	case c.Record.AsOf.After(now) || now.Sub(c.Record.AsOf) > maxSignalAge:
		return refuse(SignalStale)
	case !now.Before(c.Zone.ExpiresAt):
		return refuse(Expired)
	case c.Record.State != stateWaiting || !c.Record.TouchOpen.IsZero():
		return refuse(NotWaiting)
	case !c.Record.Eligible:
		return refuse(NotEligible)
	case !quote.usable(now):
		return refuse(QuoteStale)
	case quote.Ask.Cmp(c.Zone.Top) <= 0:
		return refuse(AlreadyTouched)
	case slices.Contains(portfolio.Unfinished, c.Zone.Symbol):
		return refuse(SymbolBusy)
	case len(portfolio.Unfinished) >= maxZones:
		return refuse(TooManyZones)
	case entries >= maxEntries:
		return refuse(TooManyEntries)
	}
	if err := sameSymbol(filters, c.Zone); err != nil {
		return Admission{}, err
	}
	if portfolio.Available == nil {
		return refuse(BalanceUnknown)
	}
	usable := new(big.Rat).Mul(portfolio.Available, big.NewRat(98, 100))
	if usable.Cmp(big.NewRat(100, 1)) < 0 {
		return refuse(InsufficientBalance)
	}
	planned := total(c.Zone, portfolio.LossStreak)
	if planned.Cmp(usable) < 0 {
		usable = planned
	}
	admission, err := buys(c.Zone, usable, filters)
	if err == nil && admission.Refusal == "" {
		admission.PlannedTotal, admission.UsedTotal = planned, usable
	}
	return admission, err
}

func sameSymbol(filters binancespotdemo.Filters, zone Zone) error {
	// Filters that were not loaded have no symbol; Fit refuses them.
	if filters.Symbol != "" && filters.Symbol != zone.Symbol {
		return fmt.Errorf("zoneplan: the filters are for %s and the zone is for %s", filters.Symbol, zone.Symbol)
	}
	return nil
}

// total is the zone's size in USDT: 100 over the stop share, at most 2000, and
// halved after two or more losses in a row.
func total(zone Zone, lossStreak int) *big.Rat {
	average := zone.average()
	share := new(big.Rat).Sub(average, zone.Stop.Rat())
	share.Quo(share, average)
	out := new(big.Rat).Quo(big.NewRat(riskPerZone, 1), share)
	if limit := big.NewRat(maxZoneInUSDT, 1); out.Cmp(limit) > 0 {
		out = limit
	}
	if lossStreak >= lossesToHalve {
		out.Quo(out, big.NewRat(2, 1))
	}
	return out
}

// buys splits units = total / average into a quarter at top, a quarter at mid
// and a half at bottom.
func buys(zone Zone, size *big.Rat, filters binancespotdemo.Filters) (Admission, error) {
	units := new(big.Rat).Quo(size, zone.average())
	plan := []struct {
		leg   Leg
		price binancespotdemo.Decimal
		share *big.Rat
	}{
		{Entry1, zone.Top, big.NewRat(1, 4)},
		{Entry2, zone.Mid, big.NewRat(1, 4)},
		{Entry3, zone.Bottom, big.NewRat(1, 2)},
	}
	var out Admission
	for i, p := range plan {
		quantity, err := decimal(new(big.Rat).Mul(units, p.share))
		if err != nil {
			return Admission{}, fmt.Errorf("zoneplan: quantity of %s: %w", p.leg, err)
		}
		price, quantity, err := filters.Fit(p.price, quantity)
		if err != nil {
			return Admission{Refusal: OrderFilter}, nil
		}
		out.Buys[i] = Buy{Leg: p.leg, Price: price, Quantity: quantity}
	}
	return out, nil
}
