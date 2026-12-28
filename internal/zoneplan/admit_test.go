package zoneplan

import (
	"errors"
	"math/big"
	"slices"
	"testing"
	"time"

	"github.com/mgh3326/fillwire/internal/binancespotdemo"
)

type admitInput struct {
	candidate Candidate
	quote     Quote
	portfolio Portfolio
	filters   binancespotdemo.Filters
	now       time.Time
}

// goodInput is a candidate that is admitted: a 2 % stop share, ask above top.
func goodInput() admitInput {
	now := base.Add(time.Hour)
	return admitInput{
		portfolio: Portfolio{Available: rat("10000")},
		candidate: Candidate{
			Zone:   testZone("105", "103", "101", "100.45"),
			Record: Record{AsOf: now.Add(-10 * time.Minute), State: "waiting", Eligible: true, T1: dec("110")},
		},
		quote:   quoteAt("106", "106.01", now.Add(-time.Second)),
		filters: solFilters(),
		now:     now,
	}
}

func (in admitInput) admit(t *testing.T) Admission {
	t.Helper()
	got, err := Admit(in.candidate, in.quote, in.portfolio, in.filters, in.now)
	if err != nil {
		t.Fatalf("Admit: %v", err)
	}
	return got
}

func fiveOthers() []string {
	return []string{"ETHUSDT", "ETHUSDT", "BTCUSDT", "XRPUSDT", "DOGEUSDT"}
}

func fiveEntries(now time.Time) []time.Time {
	var out []time.Time
	for i := range 5 {
		out = append(out, now.Add(-time.Duration(i+1)*time.Minute))
	}
	return out
}

// faults has one way to earn each refusal, in the order Admit checks them.
var faults = []struct {
	want  Refusal
	apply func(*admitInput)
}{
	{SymbolNotAllowed, func(in *admitInput) { in.candidate.Zone.Symbol = "BNBUSDT" }},
	{SignalStale, func(in *admitInput) { in.candidate.Record.AsOf = in.now.Add(-90*time.Minute - time.Second) }},
	{Expired, func(in *admitInput) { in.candidate.Zone.ExpiresAt = in.now }},
	{NotWaiting, func(in *admitInput) { in.candidate.Record.State = "open" }},
	{NotEligible, func(in *admitInput) { in.candidate.Record.Eligible = false }},
	{QuoteStale, func(in *admitInput) { in.quote.ReceivedAt = in.now.Add(-16 * time.Second) }},
	{AlreadyTouched, func(in *admitInput) { in.quote.Bid, in.quote.Ask = dec("104.99"), dec("105") }},
	{SymbolBusy, func(in *admitInput) { in.portfolio.Unfinished = append(in.portfolio.Unfinished, "SOLUSDT") }},
	{TooManyZones, func(in *admitInput) { in.portfolio.Unfinished = append(in.portfolio.Unfinished, fiveOthers()...) }},
	{TooManyEntries, func(in *admitInput) { in.portfolio.Admitted = fiveEntries(in.now) }},
	{BalanceUnknown, func(in *admitInput) { in.portfolio.Available = nil }},
	{InsufficientBalance, func(in *admitInput) {
		if in.portfolio.Available != nil {
			in.portfolio.Available = rat("100")
		}
	}},
	{OrderFilter, func(in *admitInput) { in.filters.MinNotional = dec("600") }},
}

func TestAdmitRefusals(t *testing.T) {
	for _, fault := range faults {
		in := goodInput()
		fault.apply(&in)
		got := in.admit(t)
		if got.Refusal != fault.want {
			t.Errorf("refusal = %q, want %q", got.Refusal, fault.want)
		}
		if got.Buys != ([3]Buy{}) {
			t.Errorf("%s: a refusal carries buys %v", fault.want, got.Buys)
		}
		if got.Refusal.Final() != (fault.want == AlreadyTouched) {
			t.Errorf("%s: Final() = %v", fault.want, got.Refusal.Final())
		}
	}
}

// Every fault at once, then one fixed at a time: the earliest one left is the
// answer.
func TestAdmitOrderOfRefusals(t *testing.T) {
	for first, fault := range faults {
		in := goodInput()
		for _, later := range faults[first:] {
			later.apply(&in)
		}
		if got := in.admit(t).Refusal; got != fault.want {
			t.Errorf("with faults from %s on: refusal = %q", fault.want, got)
		}
	}
}

func TestAdmitOtherCauses(t *testing.T) {
	cases := map[string]struct {
		want  Refusal
		apply func(*admitInput)
	}{
		"record from the future": {SignalStale, func(in *admitInput) { in.candidate.Record.AsOf = in.now.Add(time.Second) }},
		"record 90 minutes old":  {"", func(in *admitInput) { in.candidate.Record.AsOf = in.now.Add(-90 * time.Minute) }},
		"past expiry":            {Expired, func(in *admitInput) { in.candidate.Zone.ExpiresAt = in.now.Add(-time.Second) }},
		"just before expiry":     {"", func(in *admitInput) { in.candidate.Zone.ExpiresAt = in.now.Add(time.Second) }},
		"gap minutes":            {NotWaiting, func(in *admitInput) { in.candidate.Record.State = "gap_minutes" }},
		"touched hour":           {NotWaiting, func(in *admitInput) { in.candidate.Record.TouchOpen = base }},
		"quote from the future":  {QuoteStale, func(in *admitInput) { in.quote.ReceivedAt = in.now.Add(time.Second) }},
		"quote 15 seconds old":   {"", func(in *admitInput) { in.quote.ReceivedAt = in.now.Add(-15 * time.Second) }},
		"no quote":               {QuoteStale, func(in *admitInput) { in.quote = Quote{} }},
		"no bid":                 {QuoteStale, func(in *admitInput) { in.quote.Bid = dec("0") }},
		"no ask":                 {QuoteStale, func(in *admitInput) { in.quote.Ask = dec("0") }},
		"bid equals ask":         {QuoteStale, func(in *admitInput) { in.quote.Bid = in.quote.Ask }},
		"ask below top":          {AlreadyTouched, func(in *admitInput) { in.quote = quoteAt("104", "104.01", in.now) }},
		"ask just above top":     {"", func(in *admitInput) { in.quote = quoteAt("105", "105.01", in.now) }},
		"four other zones":       {"", func(in *admitInput) { in.portfolio.Unfinished = fiveOthers()[:4] }},
		"entry 60 minutes ago": {TooManyEntries, func(in *admitInput) {
			in.portfolio.Admitted = append(fiveEntries(in.now)[:4], in.now.Add(-time.Hour))
		}},
		"entry over 60 minutes ago": {"", func(in *admitInput) {
			in.portfolio.Admitted = append(fiveEntries(in.now)[:4], in.now.Add(-time.Hour-time.Second))
		}},
		"filters not loaded": {OrderFilter, func(in *admitInput) { in.filters = binancespotdemo.Filters{} }},
		// Only the third buy is large enough for this minimum, or only the
		// first two are small enough for this maximum.
		"one buy below the minimum": {OrderFilter, func(in *admitInput) { in.filters.MinNotional = dec("900") }},
		"one buy above the maximum": {OrderFilter, func(in *admitInput) { in.filters.MaxNotional = dec("600") }},
	}
	for name, c := range cases {
		in := goodInput()
		c.apply(&in)
		if got := in.admit(t).Refusal; got != c.want {
			t.Errorf("%s: refusal = %q, want %q", name, got, c.want)
		}
	}
}

func TestBalanceSize(t *testing.T) {
	for _, tc := range []struct {
		available           *big.Rat
		refusal             Refusal
		used, quarter, half string
	}{
		{rat("10000"), "", "2000", "5", "10"},
		{rat("600"), "", "588", "1.47", "2.94"},
		{big.NewRat(5000, 49), "", "100", "0.25", "0.5"},
		{rat("100"), InsufficientBalance, "", "", ""},
		{nil, BalanceUnknown, "", "", ""},
	} {
		in := goodInput()
		in.candidate.Zone = testZone("104", "100", "98", "97.5")
		in.portfolio.Available = tc.available
		got := in.admit(t)
		if got.Refusal != tc.refusal || got.Refusal.Final() {
			t.Fatalf("available %v: got %q, want %q", tc.available, got.Refusal, tc.refusal)
		}
		if tc.refusal != "" {
			continue
		}
		sum := new(big.Rat)
		for i, buy := range got.Buys {
			wantDecimal(t, string(buy.Leg), buy.Quantity, [3]string{tc.quarter, tc.quarter, tc.half}[i])
			sum.Add(sum, new(big.Rat).Mul(buy.Price.Rat(), buy.Quantity.Rat()))
		}
		if sum.Cmp(rat(tc.used)) != 0 {
			t.Errorf("available %v: buys cost %s, want %s", tc.available, sum, tc.used)
		}
	}
}

func TestAdmitAccepted(t *testing.T) {
	in := goodInput()
	// Off the tick: the order price is rounded down.
	in.candidate.Zone.Mid = dec("103.0001")
	in.candidate.Zone.Bottom = dec("100.9999")
	in.candidate.Zone.Stop = dec("100.4489")
	got := in.admit(t)
	if got.Refusal != "" {
		t.Fatalf("refusal = %q", got.Refusal)
	}
	// average = (105 + 103.0001 + 2 × 100.9999) / 4 = 102.499975 and the stop
	// share is about 2 %, so the total is the 2000 USDT limit:
	// units = 2000 / 102.499975 = 19.51219…
	want := [3]Buy{
		{Entry1, dec("105"), dec("4.878")},
		{Entry2, dec("103"), dec("4.878")},
		{Entry3, dec("100.99"), dec("9.756")},
	}
	if got.Buys != want {
		t.Errorf("buys = %v, want %v", got.Buys, want)
	}
}

func TestAdmitInvalidZone(t *testing.T) {
	for name, apply := range map[string]func(*Zone){
		"top at mid":      func(z *Zone) { z.Top = z.Mid },
		"mid at bottom":   func(z *Zone) { z.Mid = z.Bottom },
		"bottom at stop":  func(z *Zone) { z.Bottom = z.Stop },
		"stop zero":       func(z *Zone) { z.Stop = dec("0") },
		"top below mid":   func(z *Zone) { z.Top = dec("102") },
		"no formed_open":  func(z *Zone) { z.FormedOpen = time.Time{} },
		"no confirmed_at": func(z *Zone) { z.ConfirmedAt = time.Time{} },
		"no expires_at":   func(z *Zone) { z.ExpiresAt = time.Time{} },
	} {
		in := goodInput()
		apply(&in.candidate.Zone)
		// The facts are checked before any refusal.
		in.candidate.Zone.Symbol = "BNBUSDT"
		if _, err := Admit(in.candidate, in.quote, in.portfolio, in.filters, in.now); !errors.Is(err, ErrInvalidZone) {
			t.Errorf("%s: error = %v, want ErrInvalidZone", name, err)
		}
	}
}

func TestAdmitFiltersOfAnotherSymbol(t *testing.T) {
	in := goodInput()
	in.filters.Symbol = "BTCUSDT"
	if _, err := Admit(in.candidate, in.quote, in.portfolio, in.filters, in.now); err == nil {
		t.Error("BTCUSDT filters sized a SOLUSDT zone")
	}
}

func TestSizes(t *testing.T) {
	// Both zones average 100, so the stop share is 100 − stop percent.
	cases := []struct {
		name, stop string
		streak     int
		total      string
		quantities [3]string
	}{
		{"2.5 %", "97.5", 0, "2000", [3]string{"5", "5", "10"}},
		{"2.5 % after one loss", "97.5", 1, "2000", [3]string{"5", "5", "10"}},
		{"2.5 % after two losses", "97.5", 2, "1000", [3]string{"2.5", "2.5", "5"}},
		{"10 %", "90", 0, "1000", [3]string{"2.5", "2.5", "5"}},
		{"10 % after two losses", "90", 2, "500", [3]string{"1.25", "1.25", "2.5"}},
		{"10 % after three losses", "90", 3, "500", [3]string{"1.25", "1.25", "2.5"}},
	}
	for _, c := range cases {
		in := goodInput()
		in.candidate.Zone = testZone("104", "100", "98", c.stop)
		in.portfolio.LossStreak = c.streak
		if got := total(in.candidate.Zone, c.streak); got.Cmp(rat(c.total)) != 0 {
			t.Errorf("%s: total = %s, want %s", c.name, got, c.total)
		}
		got := in.admit(t)
		sum := new(big.Rat)
		for i, buy := range got.Buys {
			wantDecimal(t, c.name+" quantity", buy.Quantity, c.quantities[i])
			sum.Add(sum, new(big.Rat).Mul(buy.Price.Rat(), buy.Quantity.Rat()))
		}
		// The planned prices weigh the units as the average does.
		if sum.Cmp(rat(c.total)) != 0 {
			t.Errorf("%s: the buys cost %s, want %s", c.name, sum.FloatString(4), c.total)
		}
	}
}

func TestNoBuyAbove1000(t *testing.T) {
	fine := binancespotdemo.Filters{Symbol: "SOLUSDT", TickSize: dec("0.00000001"), StepSize: dec("0.00000001")}
	zones := 0
	for _, top := range []string{"100.04", "101", "102.5", "105", "130", "400", "100000"} {
		for _, mid := range []string{"2", "100.02", "100.03", "101", "104", "129"} {
			for _, bottom := range []string{"1.5", "100.01", "100.02", "100.9", "103", "128"} {
				for _, stop := range []string{"1", "50", "95", "99", "99.9999", "100", "100.009", "102"} {
					zone := testZone(top, mid, bottom, stop)
					if zone.check() != nil {
						continue
					}
					zones++
					got, err := buys(zone, total(zone, 0), fine)
					if err != nil || got.Refusal != "" {
						t.Fatalf("%s/%s/%s/%s: %v %q", top, mid, bottom, stop, err, got.Refusal)
					}
					for _, buy := range got.Buys {
						if cost := new(big.Rat).Mul(buy.Price.Rat(), buy.Quantity.Rat()); cost.Cmp(rat("1000")) > 0 {
							t.Errorf("%s/%s/%s/%s: %s costs %s", top, mid, bottom, stop, buy.Leg, cost.FloatString(2))
						}
					}
				}
			}
		}
	}
	if zones < 300 {
		t.Fatalf("only %d zones were tried", zones)
	}
}

func TestSortCandidates(t *testing.T) {
	candidate := func(symbol, top string, confirmed time.Duration) Candidate {
		zone := testZone(top, "3", "2", "1")
		zone.Symbol, zone.ConfirmedAt = symbol, base.Add(confirmed)
		return Candidate{Zone: zone}
	}
	got := []Candidate{
		candidate("SOLUSDT", "10", time.Hour),
		candidate("XRPUSDT", "20", 0),
		candidate("BTCUSDT", "10", 0),
		candidate("ETHUSDT", "20", 0),
		candidate("DOGEUSDT", "99", time.Hour),
	}
	SortCandidates(got)
	var order []string
	for _, c := range got {
		order = append(order, c.Zone.Symbol)
	}
	want := []string{"ETHUSDT", "XRPUSDT", "BTCUSDT", "DOGEUSDT", "SOLUSDT"}
	if !slices.Equal(order, want) {
		t.Errorf("order = %v, want %v", order, want)
	}
}
