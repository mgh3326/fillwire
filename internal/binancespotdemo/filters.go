package binancespotdemo

import (
	"context"
	"encoding/json"
	"math/big"
)

// Filters are one symbol's order rules. In PRICE_FILTER a zero value disables
// that bound.
type Filters struct {
	Symbol      string
	Status      string // "TRADING" when orders are taken
	MinPrice    Decimal
	MaxPrice    Decimal
	TickSize    Decimal
	MinQuantity Decimal
	MaxQuantity Decimal
	StepSize    Decimal
	// MinNotional is the larger of MIN_NOTIONAL and NOTIONAL when both exist.
	MinNotional Decimal
	// MaxNotional is NOTIONAL's maxNotional; zero means no maximum.
	MaxNotional Decimal
}

// Rule names the order rule a price or quantity fails.
type Rule string

// The rules a FilterError names.
const (
	RuleFilters     Rule = "filters not loaded"
	RuleStatus      Rule = "symbol is not trading"
	RuleTickSize    Rule = "price is off the tick"
	RuleStepSize    Rule = "quantity is off the step"
	RuleMinPrice    Rule = "below the minimum price"
	RuleMaxPrice    Rule = "above the maximum price"
	RuleMinQuantity Rule = "below the minimum quantity"
	RuleMaxQuantity Rule = "above the maximum quantity"
	RuleMinNotional Rule = "below the minimum notional"
	RuleMaxNotional Rule = "above the maximum notional"
)

// FilterError reports the rule that failed.
type FilterError struct{ Rule Rule }

func (e *FilterError) Error() string { return "binance spot demo: filter: " + string(e.Rule) }

// Fit rounds price down to the tick and quantity down to the step, never up,
// and returns a *FilterError naming the bound the rounded pair fails. A value
// already on its step is returned unchanged.
func (f Filters) Fit(price, quantity Decimal) (Decimal, Decimal, error) {
	fail := func(rule Rule) (Decimal, Decimal, error) {
		return Decimal{}, Decimal{}, &FilterError{rule}
	}
	if f.Symbol == "" || f.StepSize.Sign() == 0 {
		return fail(RuleFilters)
	}
	price, quantity = price.floor(f.TickSize), quantity.floor(f.StepSize)
	notional := new(big.Rat).Mul(price.Rat(), quantity.Rat())
	switch {
	case price.Sign() == 0 || price.Cmp(f.MinPrice) < 0:
		return fail(RuleMinPrice)
	case f.MaxPrice.Sign() != 0 && price.Cmp(f.MaxPrice) > 0:
		return fail(RuleMaxPrice)
	case quantity.Sign() == 0 || quantity.Cmp(f.MinQuantity) < 0:
		return fail(RuleMinQuantity)
	case f.MaxQuantity.Sign() != 0 && quantity.Cmp(f.MaxQuantity) > 0:
		return fail(RuleMaxQuantity)
	case notional.Cmp(f.MinNotional.Rat()) < 0:
		return fail(RuleMinNotional)
	case f.MaxNotional.Sign() != 0 && notional.Cmp(f.MaxNotional.Rat()) > 0:
		return fail(RuleMaxNotional)
	}
	return price, quantity, nil
}

// check accepts only a pair that needs no rounding on a trading symbol.
func (f Filters) check(price, quantity Decimal) error {
	switch {
	case f.Status != "TRADING":
		return &FilterError{RuleStatus}
	case !price.isMultiple(f.TickSize):
		return &FilterError{RuleTickSize}
	case !quantity.isMultiple(f.StepSize):
		return &FilterError{RuleStepSize}
	}
	_, _, err := f.Fit(price, quantity)
	return err
}

// Filters reads one symbol's rules from exchangeInfo. A missing filter is an
// error.
func (c *Client) Filters(ctx context.Context, symbol string) (Filters, error) {
	ep := exchangeInfoEndpoint
	q, err := symbolQuery(symbol)
	if err != nil {
		return Filters{}, err
	}
	var body struct {
		Symbols []struct {
			Symbol  string            `json:"symbol"`
			Status  string            `json:"status"`
			Filters []json.RawMessage `json:"filters"`
		} `json:"symbols"`
	}
	if err := c.read(ctx, ep, q, &body); err != nil {
		return Filters{}, err
	}
	if len(body.Symbols) != 1 || body.Symbols[0].Symbol != symbol || body.Symbols[0].Status == "" {
		return Filters{}, malformed(ep, "symbol or status")
	}
	out := Filters{Symbol: symbol, Status: body.Symbols[0].Status}
	seen := map[string]bool{}
	for _, raw := range body.Symbols[0].Filters {
		var f struct {
			FilterType  string   `json:"filterType"`
			MinPrice    *Decimal `json:"minPrice"`
			MaxPrice    *Decimal `json:"maxPrice"`
			TickSize    *Decimal `json:"tickSize"`
			MinQty      *Decimal `json:"minQty"`
			MaxQty      *Decimal `json:"maxQty"`
			StepSize    *Decimal `json:"stepSize"`
			MinNotional *Decimal `json:"minNotional"`
			MaxNotional *Decimal `json:"maxNotional"`
		}
		var kind struct {
			FilterType string `json:"filterType"`
		}
		if json.Unmarshal(raw, &kind) != nil {
			return Filters{}, malformed(ep, "filter")
		}
		switch kind.FilterType {
		case "PRICE_FILTER", "LOT_SIZE", "MIN_NOTIONAL", "NOTIONAL":
		default:
			continue
		}
		if seen[kind.FilterType] || json.Unmarshal(raw, &f) != nil {
			return Filters{}, malformed(ep, kind.FilterType)
		}
		seen[kind.FilterType] = true
		switch kind.FilterType {
		case "PRICE_FILTER":
			if f.MinPrice == nil || f.MaxPrice == nil || f.TickSize == nil {
				return Filters{}, malformed(ep, kind.FilterType)
			}
			out.MinPrice, out.MaxPrice, out.TickSize = *f.MinPrice, *f.MaxPrice, *f.TickSize
		case "LOT_SIZE":
			if f.MinQty == nil || f.MaxQty == nil || f.StepSize == nil || f.StepSize.Sign() == 0 {
				return Filters{}, malformed(ep, kind.FilterType)
			}
			out.MinQuantity, out.MaxQuantity, out.StepSize = *f.MinQty, *f.MaxQty, *f.StepSize
		default:
			if f.MinNotional == nil {
				return Filters{}, malformed(ep, kind.FilterType)
			}
			if f.MinNotional.Cmp(out.MinNotional) > 0 {
				out.MinNotional = *f.MinNotional
			}
			if kind.FilterType == "NOTIONAL" && f.MaxNotional != nil {
				out.MaxNotional = *f.MaxNotional
			}
		}
	}
	if !seen["PRICE_FILTER"] || !seen["LOT_SIZE"] || (!seen["MIN_NOTIONAL"] && !seen["NOTIONAL"]) {
		return Filters{}, malformed(ep, "missing PRICE_FILTER, LOT_SIZE or minimum notional")
	}
	if out.MaxNotional.Sign() != 0 && out.MaxNotional.Cmp(out.MinNotional) < 0 {
		return Filters{}, malformed(ep, "maximum notional below the minimum")
	}
	return out, nil
}
