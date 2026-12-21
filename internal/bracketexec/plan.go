// Package bracketexec decides, without a broker, what approved bracket plans
// would do.
package bracketexec

import (
	"errors"
	"math/big"
	"time"

	"github.com/google/uuid"
	"github.com/mgh3326/fillwire/internal/bracketjournal"
	"github.com/mgh3326/fillwire/internal/bracketplan"
	"github.com/mgh3326/fillwire/internal/kismockedge"
)

// Plan is a bracket plan in whole won and whole shares.
type Plan struct {
	Key        bracketjournal.PlanKey
	Symbol     string
	Quantity   int64
	Entry      int64 // rounded down to a tick
	Stop       int64 // highest whole-won bid that triggers the stop
	Target     int64 // rounded up to a tick
	Trigger    string
	AutoStop   bool
	ValidUntil time.Time
}

// ParsePlan converts the wire plan. It does not decide whether the plan may
// arm; bracketplan.Plan.Refusal does.
func ParsePlan(p bracketplan.Plan) (Plan, error) {
	id, err := uuid.Parse(p.ID)
	if err != nil {
		return Plan{}, errors.New("계획 ID가 올바르지 않습니다")
	}
	until, err := time.Parse(time.RFC3339, p.ValidUntil)
	if err != nil {
		return Plan{}, errors.New("만료 시각이 올바르지 않습니다")
	}
	out := Plan{Key: bracketjournal.PlanKey{ID: id, Version: p.Version}, Symbol: p.Symbol,
		Trigger: p.Entry.Trigger, AutoStop: p.AutoStop != nil && *p.AutoStop, ValidUntil: until}
	for _, field := range []struct {
		raw string
		up  bool
		dst *int64
	}{{p.Quantity, false, &out.Quantity}, {p.Entry.Price, false, &out.Entry},
		{p.StopPrice, false, &out.Stop}, {p.TargetPrice, true, &out.Target}} {
		value, ok := wholeNumber(field.raw, field.up)
		if !ok || value <= 0 {
			return Plan{}, errors.New("계획 수량 또는 가격을 원·주 단위로 바꿀 수 없습니다")
		}
		*field.dst = value
	}
	out.Entry, out.Target = tick(out.Entry, false), tick(out.Target, true)
	if !(out.Stop < out.Entry && out.Entry < out.Target) {
		return Plan{}, errors.New("호가 단위 적용 후 가격은 목표가 > 진입가 > 손절가여야 합니다")
	}
	return out, nil
}

// maxPrice keeps every price and notional far from integer overflow.
const maxPrice = 1_000_000_000_000

func wholeNumber(raw string, up bool) (int64, bool) {
	value, ok := new(big.Rat).SetString(raw)
	if !ok || value.Sign() < 0 {
		return 0, false
	}
	quotient, remainder := new(big.Int).QuoRem(value.Num(), value.Denom(), new(big.Int))
	if up && remainder.Sign() != 0 {
		quotient.Add(quotient, big.NewInt(1))
	}
	if !quotient.IsInt64() || quotient.Int64() > maxPrice {
		return 0, false
	}
	return quotient.Int64(), true
}

// tick rounds a price to the KRX tick, up or down.
func tick(price int64, up bool) int64 {
	side := "buy"
	if up {
		side = "sell"
	}
	adjusted, ok := kismockedge.AdjustTickSizeKR(big.NewInt(price), side)
	if !ok {
		return 0
	}
	return adjusted.Int64()
}
