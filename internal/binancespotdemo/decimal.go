package binancespotdemo

import (
	"encoding/json"
	"errors"
	"math/big"
	"regexp"
	"strings"
)

const maxDecimalLength = 64

var decimalPattern = regexp.MustCompile(`^[0-9]+(\.[0-9]+)?$`)

// Decimal is an exact, non-negative base-10 number. The zero value is 0, and
// equal values are equal with ==.
type Decimal struct{ text string }

// ParseDecimal accepts plain digits with an optional fraction: no sign, no
// exponent, no space.
func ParseDecimal(s string) (Decimal, error) {
	if len(s) > maxDecimalLength || !decimalPattern.MatchString(s) {
		return Decimal{}, errors.New("binance spot demo: not a non-negative plain decimal")
	}
	whole, fraction, _ := strings.Cut(s, ".")
	whole, fraction = strings.TrimLeft(whole, "0"), strings.TrimRight(fraction, "0")
	if whole == "" && fraction == "" {
		return Decimal{}, nil
	}
	if whole == "" {
		whole = "0"
	}
	if fraction != "" {
		whole += "." + fraction
	}
	return Decimal{whole}, nil
}

// String is the shortest plain form: every significant digit, no trailing zeros.
func (d Decimal) String() string {
	if d.text == "" {
		return "0"
	}
	return d.text
}

// Rat is the value for exact arithmetic.
func (d Decimal) Rat() *big.Rat {
	value, _ := new(big.Rat).SetString(d.String())
	return value
}

// Sign is 0 for zero and 1 otherwise.
func (d Decimal) Sign() int { return d.Rat().Sign() }

// Cmp compares d with e as big.Rat.Cmp does.
func (d Decimal) Cmp(e Decimal) int { return d.Rat().Cmp(e.Rat()) }

// MarshalText writes String, so that a stored value keeps its digits.
func (d Decimal) MarshalText() ([]byte, error) { return []byte(d.String()), nil }

// UnmarshalJSON reads a JSON string or number from its text, never through a
// float.
func (d *Decimal) UnmarshalJSON(raw []byte) error {
	text := string(raw)
	if len(raw) > 0 && raw[0] == '"' {
		if err := json.Unmarshal(raw, &text); err != nil {
			return err
		}
	}
	value, err := ParseDecimal(text)
	if err != nil {
		return err
	}
	*d = value
	return nil
}

// isMultiple reports whether d is a whole number of steps. A zero step is a
// disabled rule.
func (d Decimal) isMultiple(step Decimal) bool {
	return step.Sign() == 0 || d.floor(step) == d
}

// floor rounds down to a whole number of steps and never up.
func (d Decimal) floor(step Decimal) Decimal {
	if step.Sign() == 0 {
		return d
	}
	ratio := new(big.Rat).Quo(d.Rat(), step.Rat())
	units := new(big.Int).Quo(ratio.Num(), ratio.Denom())
	value := new(big.Rat).Mul(new(big.Rat).SetInt(units), step.Rat())
	_, fraction, _ := strings.Cut(step.String(), ".")
	// value is a multiple of step, so step's number of places holds it exactly.
	out, err := ParseDecimal(value.FloatString(len(fraction)))
	if err != nil {
		return Decimal{}
	}
	return out
}
