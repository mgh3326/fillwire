package zoneplan

import (
	"errors"
	"fmt"
	"math/big"
	"strings"

	"github.com/mgh3326/fillwire/internal/binancespotdemo"
)

const quoteAsset = "USDT"

// Fill is one trade of the zone's own orders.
type Fill struct {
	Price           binancespotdemo.Decimal
	Quantity        binancespotdemo.Decimal
	Commission      binancespotdemo.Decimal
	CommissionAsset string
}

// Result is what a zone's fills add up to. Money is in USDT and nothing is
// rounded. Its values also serve a zone that is not finished yet.
type Result struct {
	Bought      *big.Rat
	Sold        *big.Rat
	AverageBuy  *big.Rat // nil without a buy
	AverageSell *big.Rat // nil without a sale
	// Gross is what the sales brought, less the sold quantity at AverageBuy.
	Gross *big.Rat
	// Commissions values a base asset commission at its fill's own price. It is
	// nil when a commission was paid in any other asset.
	Commissions *big.Rat
	Net         *big.Rat // Gross less Commissions; nil when Commissions is
	// PlannedLoss is what the bought quantity loses when it is sold at the stop.
	PlannedLoss *big.Rat
}

// Summarize adds up the buy and sell fills of a zone.
func Summarize(zone Zone, buys, sells []Fill) (Result, error) {
	if err := zone.check(); err != nil {
		return Result{}, err
	}
	base := strings.TrimSuffix(zone.Symbol, quoteAsset)
	commissions, known := new(big.Rat), true
	// side returns the quantity and the value of one side's fills.
	side := func(fills []Fill) (*big.Rat, *big.Rat, error) {
		quantity, value := new(big.Rat), new(big.Rat)
		for _, f := range fills {
			if f.Price.Sign() == 0 || f.Quantity.Sign() == 0 {
				return nil, nil, fmt.Errorf("zoneplan: a fill of %s at %s", f.Quantity, f.Price)
			}
			quantity.Add(quantity, f.Quantity.Rat())
			value.Add(value, new(big.Rat).Mul(f.Price.Rat(), f.Quantity.Rat()))
			switch {
			case f.Commission.Sign() == 0:
			case f.CommissionAsset == quoteAsset:
				commissions.Add(commissions, f.Commission.Rat())
			case f.CommissionAsset == base:
				commissions.Add(commissions, new(big.Rat).Mul(f.Commission.Rat(), f.Price.Rat()))
			default:
				known = false
			}
		}
		return quantity, value, nil
	}
	bought, cost, err := side(buys)
	if err != nil {
		return Result{}, err
	}
	sold, proceeds, err := side(sells)
	if err != nil {
		return Result{}, err
	}
	if sold.Cmp(bought) > 0 {
		return Result{}, errors.New("zoneplan: the fills sell more than they bought")
	}
	out := Result{Bought: bought, Sold: sold, Gross: new(big.Rat), PlannedLoss: new(big.Rat)}
	if bought.Sign() > 0 {
		out.AverageBuy = new(big.Rat).Quo(cost, bought)
		out.PlannedLoss.Sub(cost, new(big.Rat).Mul(zone.Stop.Rat(), bought))
	}
	if sold.Sign() > 0 {
		out.AverageSell = new(big.Rat).Quo(proceeds, sold)
		out.Gross.Sub(proceeds, new(big.Rat).Mul(out.AverageBuy, sold))
	}
	if known {
		out.Commissions = commissions
		out.Net = new(big.Rat).Sub(out.Gross, commissions)
	}
	return out, nil
}

// LossStreak counts the losses in a row among finished zones, from the newest
// back. results are in the order the zones finished. A loss is a known net
// result below zero. A zone that never filled and a zone whose net result is
// unknown neither add to the count nor end it.
func LossStreak(results []Result) int {
	streak := 0
	for i := len(results) - 1; i >= 0; i-- {
		r := results[i]
		if r.Bought == nil || r.Bought.Sign() == 0 || r.Net == nil {
			continue
		}
		if r.Net.Sign() >= 0 {
			break
		}
		streak++
	}
	return streak
}
