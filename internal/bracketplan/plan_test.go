package bracketplan

import (
	"strings"
	"testing"
	"time"
)

const planJSON = `{"plan_id":"6f8656e0-9960-4541-a719-d3696f5994bf","version":1,"created_at":"2026-12-21T01:00:00+00:00","created_by":"pickle","state":"approved","account":"kis_mock","market":"kr","venue":"KRX","symbol":"005930","side":"buy","quantity":"1.00","entry":{"type":"limit","price":"9007199254740992.01","trigger":"ask_at_or_below"},"stop_price":"9007199254740992.00","target_price":"9007199254740992.02","valid_until":"2026-12-22T01:00:00Z","approval":null}`

func envelope(plan string) string {
	return `{"schema_version":"bracket-plan/v1","read_at":"2026-12-21T01:00:00Z","plans":[` + plan + `]}`
}

func TestDecodeStrict(t *testing.T) {
	for name, input := range map[string]string{
		"unknown envelope":  strings.Replace(envelope(planJSON), `"read_at"`, `"new_field"`, 1),
		"unknown plan":      envelope(strings.Replace(planJSON, `"approval":null`, `"approval":null,"unexpected":true`, 1)),
		"unknown entry":     envelope(strings.Replace(planJSON, `"trigger"`, `"unknown"`, 1)),
		"duplicate version": envelope(strings.Replace(planJSON, `"version":1`, `"version":1,"version":2`, 1)),
		"case alias":        envelope(strings.Replace(planJSON, `"version"`, `"Version"`, 1)),
		"numeric quantity":  envelope(strings.Replace(planJSON, `"quantity":"1.00"`, `"quantity":1`, 1)),
		"trailing value":    envelope(planJSON) + "{}",
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := Decode([]byte(input)); err == nil {
				t.Fatal("invalid payload accepted")
			}
		})
	}
	if _, err := Decode([]byte(envelope(""))); err != nil {
		t.Fatalf("empty plans refused: %v", err)
	}
}

func TestCanonicalJSON(t *testing.T) {
	response, err := Decode([]byte(envelope(planJSON)))
	if err != nil {
		t.Fatal(err)
	}
	p := response.Plans[0]
	p.Approval = &Approval{PlanSHA256: "ignored"}
	got, err := p.CanonicalJSON()
	const want = `{"account":"kis_mock","created_at":"2026-12-21T01:00:00+00:00","created_by":"pickle","entry":{"price":"9007199254740992.01","trigger":"ask_at_or_below","type":"limit"},"market":"kr","plan_id":"6f8656e0-9960-4541-a719-d3696f5994bf","quantity":"1.00","side":"buy","state":"approved","stop_price":"9007199254740992.00","symbol":"005930","target_price":"9007199254740992.02","valid_until":"2026-12-22T01:00:00Z","venue":"KRX","version":1}`
	if err != nil || string(got) != want {
		t.Fatalf("canonical plan = %s, err = %v", got, err)
	}
}

func TestRefusal(t *testing.T) {
	response, err := Decode([]byte(envelope(planJSON)))
	if err != nil {
		t.Fatal(err)
	}
	mock := response.Plans[0]
	mock.Entry.Price, mock.StopPrice, mock.TargetPrice = "71000", "69000", "75000"
	now := time.Date(2026, 12, 21, 2, 0, 0, 0, time.UTC)
	if err := mock.Refusal(now); err != nil {
		t.Fatalf("mock plan without approval was refused: %v", err)
	}
	expiry, err := time.Parse(time.RFC3339, mock.ValidUntil)
	if err != nil {
		t.Fatal(err)
	}
	if err := mock.Refusal(expiry); err == nil || !strings.Contains(err.Error(), "만료") {
		t.Fatalf("expiry equality: %v", err)
	}
	badPrices := mock
	badPrices.TargetPrice = mock.Entry.Price
	if err := badPrices.Refusal(now); err == nil || !strings.Contains(err.Error(), "가격") {
		t.Fatalf("equal prices: %v", err)
	}
	live := mock
	live.Account = "kis_live"
	if err := live.Refusal(now); err == nil || !strings.Contains(err.Error(), "승인") {
		t.Fatalf("missing live approval: %v", err)
	}
	hash, err := live.SHA256()
	if err != nil {
		t.Fatal(err)
	}
	live.Approval = &Approval{mock.ID, "operator:test@example.test", mock.CreatedAt, "board", live.Version, hash}
	if err := live.Refusal(now); err == nil || !strings.Contains(err.Error(), "kis_mock") {
		t.Fatalf("live account with genuine approval: %v", err)
	}
	live.Entry.Price = "71100"
	if err := live.Refusal(now); err == nil || !strings.Contains(err.Error(), "SHA-256") {
		t.Fatalf("live plan changed after approval: %v", err)
	}
}

func TestMockArmingRequiresSupportedKISStaticOrder(t *testing.T) {
	response, err := Decode([]byte(envelope(planJSON)))
	if err != nil {
		t.Fatal(err)
	}
	base := response.Plans[0]
	base.Entry.Price, base.StopPrice, base.TargetPrice = "71000.00", "69000", "75000"
	now := time.Date(2026, 12, 21, 2, 0, 0, 0, time.UTC)
	if err := base.Refusal(now); err != nil {
		t.Fatalf("whole decimal strings on valid ticks: %v", err)
	}
	for _, tc := range []struct {
		name   string
		change func(*Plan)
	}{
		{"crypto", func(p *Plan) { p.Market, p.Venue, p.Symbol = "crypto", "UPBIT", "KRW-BTC" }},
		{"US", func(p *Plan) { p.Market, p.Venue, p.Symbol = "us", "NASD", "AAPL" }},
		{"unsupported route", func(p *Plan) { p.Venue = "NXT" }},
		{"non-numeric symbol", func(p *Plan) { p.Symbol = "00ABC0" }},
		{"off tick", func(p *Plan) { p.Entry.Price = "71001" }},
		{"fractional won", func(p *Plan) { p.Entry.Price = "71000.01" }},
		{"quantity cap", func(p *Plan) { p.Quantity = "101" }},
		{"notional cap", func(p *Plan) { p.Entry.Price, p.TargetPrice, p.Quantity = "120000", "130000", "100" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			plan := base
			tc.change(&plan)
			if err := plan.Refusal(now); err == nil {
				t.Fatal("unsupported KIS mock order armed")
			}
		})
	}
}
