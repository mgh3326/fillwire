package zonedemo

import (
	"context"
	"encoding/json"

	"github.com/mgh3326/fillwire/internal/zoneplan"
)

// dryLine is what a dry run prints of one zone: its three buys or the refusal.
type dryLine struct {
	Zone    string           `json:"zone"`
	Symbol  string           `json:"symbol"`
	Refusal zoneplan.Refusal `json:"refusal,omitempty"`
	Buys    []buyFacts       `json:"buys,omitempty"`
}

// DryRun does one pass without a journal: it reads the signal file, the filters
// and the quotes and prints one line a zone, assuming no entered zone. It
// writes no file and sends no order. A failed read of the filters is an error.
func DryRun(ctx context.Context, options Options, client Exchange) error {
	r := newRunner(options, client)
	if err := r.firstFilters(ctx); err != nil {
		if ctx.Err() != nil {
			return nil
		}
		return err
	}
	r.readSignal()
	if r.report == nil {
		return nil
	}
	var portfolio zoneplan.Portfolio
	quotes := map[string]zoneplan.Quote{}
	out := json.NewEncoder(r.out)
	for _, c := range r.candidates() {
		if ctx.Err() != nil {
			return nil
		}
		line := dryLine{Zone: zoneName(c.Zone), Symbol: c.Zone.Symbol}
		admission, err := r.ask(ctx, c, portfolio, quotes)
		if err != nil {
			r.log.Error("admit", "zone", line.Zone, "error", err.Error())
			continue
		}
		line.Refusal = admission.Refusal
		if admission.Refusal == "" {
			// Later zones are asked as after this admission.
			portfolio.Unfinished = append(portfolio.Unfinished, c.Zone.Symbol)
			portfolio.Admitted = append(portfolio.Admitted, r.now())
			for _, buy := range admission.Buys {
				line.Buys = append(line.Buys, buyFacts(buy))
			}
		}
		if err := out.Encode(line); err != nil {
			return err
		}
	}
	return nil
}
