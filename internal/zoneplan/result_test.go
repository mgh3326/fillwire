package zoneplan

import (
	"math/big"
	"testing"
)

func fill(price, quantity, commission, asset string) Fill {
	return Fill{Price: dec(price), Quantity: dec(quantity), Commission: dec(commission), CommissionAsset: asset}
}

func wantRat(t *testing.T, name string, got *big.Rat, want string) {
	t.Helper()
	switch {
	case want == "" && got != nil:
		t.Errorf("%s = %s, want unknown", name, got.FloatString(10))
	case want != "" && got == nil:
		t.Errorf("%s is unknown, want %s", name, want)
	case want != "" && got.Cmp(rat(want)) != 0:
		t.Errorf("%s = %s, want %s", name, got.FloatString(10), want)
	}
}

func TestSummarize(t *testing.T) {
	// The stop is 100.45.
	zone := testZone("105", "103", "101", "100.45")
	cases := []struct {
		name                                  string
		buys, sells                           []Fill
		bought, sold, averageBuy, averageSell string
		gross, commissions, net, plannedLoss  string
	}{
		{
			// 0.001 SOL paid on the buy is 0.101 USDT, so 0.999 is left to
			// sell. The cash flow is 0.999 × 110 − 101 = 8.89.
			name:   "commission in the base asset",
			buys:   []Fill{fill("101", "1", "0.001", "SOL")},
			sells:  []Fill{fill("110", "0.999", "0", "USDT")},
			bought: "1", sold: "0.999", averageBuy: "101", averageSell: "110",
			gross: "8.991", commissions: "0.101", net: "8.89", plannedLoss: "0.55",
		},
		{
			name:   "commission in USDT",
			buys:   []Fill{fill("105", "1", "0.105", "USDT"), fill("101", "2", "0.202", "USDT")},
			sells:  []Fill{fill("100", "1", "0.1", "USDT"), fill("99", "2", "0.198", "USDT")},
			bought: "3", sold: "3", averageBuy: "307/3", averageSell: "298/3",
			gross: "-9", commissions: "0.605", net: "-9.605", plannedLoss: "5.65",
		},
		{
			name:   "base asset at each fill's own price",
			buys:   []Fill{fill("105", "1", "0.001", "SOL"), fill("101", "1", "0.001", "SOL")},
			sells:  []Fill{fill("110", "1.998", "0.21978", "USDT")},
			bought: "2", sold: "1.998", averageBuy: "103", averageSell: "110",
			gross: "13.986", commissions: "0.42578", net: "13.56022", plannedLoss: "5.1",
		},
		{
			name:   "commission in another asset",
			buys:   []Fill{fill("101", "1", "0.001", "BNB")},
			sells:  []Fill{fill("110", "1", "0.11", "USDT")},
			bought: "1", sold: "1", averageBuy: "101", averageSell: "110",
			gross: "9", commissions: "", net: "", plannedLoss: "0.55",
		},
		{
			name:   "no commission in another asset",
			buys:   []Fill{fill("101", "1", "0", "BNB")},
			sells:  []Fill{fill("110", "1", "0.11", "USDT")},
			bought: "1", sold: "1", averageBuy: "101", averageSell: "110",
			gross: "9", commissions: "0.11", net: "8.89", plannedLoss: "0.55",
		},
		{
			// What is left unsold is in neither result.
			name:   "dust left unsold",
			buys:   []Fill{fill("101", "1", "0.001", "SOL")},
			sells:  []Fill{fill("110", "0.99", "0", "USDT")},
			bought: "1", sold: "0.99", averageBuy: "101", averageSell: "110",
			gross: "8.91", commissions: "0.101", net: "8.809", plannedLoss: "0.55",
		},
		{
			name:   "nothing sold",
			buys:   []Fill{fill("101", "0.01", "0", "SOL")},
			bought: "0.01", sold: "0", averageBuy: "101",
			gross: "0", commissions: "0", net: "0", plannedLoss: "0.0055",
		},
		{
			name:   "never filled",
			bought: "0", sold: "0",
			gross: "0", commissions: "0", net: "0", plannedLoss: "0",
		},
	}
	for _, c := range cases {
		got, err := Summarize(zone, c.buys, c.sells)
		if err != nil {
			t.Fatalf("%s: %v", c.name, err)
		}
		wantRat(t, c.name+": bought", got.Bought, c.bought)
		wantRat(t, c.name+": sold", got.Sold, c.sold)
		wantRat(t, c.name+": average buy", got.AverageBuy, c.averageBuy)
		wantRat(t, c.name+": average sell", got.AverageSell, c.averageSell)
		wantRat(t, c.name+": gross", got.Gross, c.gross)
		wantRat(t, c.name+": commissions", got.Commissions, c.commissions)
		wantRat(t, c.name+": net", got.Net, c.net)
		wantRat(t, c.name+": planned loss", got.PlannedLoss, c.plannedLoss)
	}
}

func TestSummarizeErrors(t *testing.T) {
	zone := testZone("105", "103", "101", "100.45")
	one := []Fill{fill("101", "1", "0", "SOL")}
	for name, c := range map[string]struct {
		zone        Zone
		buys, sells []Fill
	}{
		"invalid zone":      {testZone("101", "103", "101", "100"), one, nil},
		"fill without size": {zone, []Fill{fill("101", "0", "0", "SOL")}, nil},
		"fill without cost": {zone, one, []Fill{fill("0", "1", "0", "USDT")}},
		"sold more":         {zone, one, []Fill{fill("110", "1.001", "0", "USDT")}},
		"sold unbought":     {zone, nil, one},
	} {
		if got, err := Summarize(c.zone, c.buys, c.sells); err == nil {
			t.Errorf("%s: result = %+v, want an error", name, got)
		}
	}
}

func TestLossStreak(t *testing.T) {
	zone := testZone("105", "103", "101", "100.45")
	result := func(sellPrice, asset string) Result {
		got, err := Summarize(zone, []Fill{fill("101", "1", "0.001", asset)}, []Fill{fill(sellPrice, "0.999", "0", "USDT")})
		if err != nil {
			t.Fatal(err)
		}
		return got
	}
	loss, win := result("100", "SOL"), result("110", "SOL")
	unknown := result("100", "BNB")
	neverFilled, err := Summarize(zone, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	even := Result{Bought: rat("1"), Net: rat("0")}

	for name, c := range map[string]struct {
		results []Result
		want    int
	}{
		"none":                         {nil, 0},
		"one loss":                     {[]Result{loss}, 1},
		"two losses":                   {[]Result{win, loss, loss}, 2},
		"a win ends the streak":        {[]Result{loss, loss, win}, 0},
		"zero ends the streak":         {[]Result{loss, loss, even}, 0},
		"unknown does not end it":      {[]Result{loss, unknown, loss}, 2},
		"unknown does not add":         {[]Result{win, loss, unknown, unknown}, 1},
		"never filled does not end it": {[]Result{loss, neverFilled, loss}, 2},
		"never filled does not add":    {[]Result{win, loss, neverFilled, neverFilled}, 1},
		"only neither":                 {[]Result{unknown, neverFilled, {}}, 0},
	} {
		if got := LossStreak(c.results); got != c.want {
			t.Errorf("%s: streak = %d, want %d", name, got, c.want)
		}
	}
}
