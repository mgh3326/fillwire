package krmovers

import (
	"fmt"
	"math/big"
	"regexp"
	"strconv"
	"strings"
)

// decimalPattern accepts the base-10 Decimal grammar Python accepts (optional
// sign, digits with optional fraction, decimal exponent) but rejects big.Rat's
// non-decimal prefixes (0x/0b/0o) and binary p exponents.
var decimalPattern = regexp.MustCompile(`^[+-]?(?:(?:[0-9](?:_?[0-9])*)(?:\.(?:[0-9](?:_?[0-9])*)?)?|\.(?:[0-9](?:_?[0-9])*))(?:[eE][+-]?[0-9](?:_?[0-9])*)?$`)

// parseDecimal validates a finite base-10 JSON/provider number and returns an
// exact plain decimal rendering. big.Rat is only an intermediate exact value;
// no float conversion occurs. Exponent input is accepted because Python's
// Decimal accepts it and PostgreSQL NUMERIC stores the value, not its scale.
func parseDecimal(raw string) (string, bool) {
	raw = strings.TrimSpace(raw)
	if raw == "" || !decimalPattern.MatchString(raw) {
		return "", false
	}
	raw = strings.ReplaceAll(raw, "_", "")
	value, ok := new(big.Rat).SetString(raw)
	if !ok {
		return "", false
	}
	return ratDecimal(value), true
}

func parseProviderDecimal(value any) (string, bool) {
	raw, ok := scalarString(value)
	if !ok {
		return "", false
	}
	raw = strings.ReplaceAll(strings.ReplaceAll(raw, ",", ""), "%", "")
	return parseDecimal(raw)
}

func parseKISDecimal(value any) (string, bool) {
	raw, ok := scalarString(value)
	if !ok {
		return "", false
	}
	return parseDecimal(strings.ReplaceAll(raw, ",", ""))
}

func scalarString(value any) (string, bool) {
	switch v := value.(type) {
	case nil:
		return "", false
	case string:
		return strings.TrimSpace(v), strings.TrimSpace(v) != ""
	case jsonNumber:
		return v.String(), true
	case int:
		return fmt.Sprint(v), true
	case int64:
		return fmt.Sprint(v), true
	case float64:
		return strconv.FormatFloat(v, 'g', -1, 64), true
	case bool:
		return "", false
	default:
		return "", false
	}
}

// jsonNumber is encoding/json.Number without tying the parser to one decoder.
type jsonNumber interface{ String() string }

func ratDecimal(value *big.Rat) string {
	num := new(big.Int).Set(value.Num())
	den := new(big.Int).Set(value.Denom())
	negative := num.Sign() < 0
	if negative {
		num.Abs(num)
	}
	twos, fives := 0, 0
	zero := big.NewInt(0)
	two := big.NewInt(2)
	five := big.NewInt(5)
	rem := new(big.Int)
	for den.Cmp(big.NewInt(1)) != 0 {
		rem.Mod(den, two)
		if rem.Cmp(zero) != 0 {
			break
		}
		den.Div(den, two)
		twos++
	}
	for den.Cmp(big.NewInt(1)) != 0 {
		rem.Mod(den, five)
		if rem.Cmp(zero) != 0 {
			break
		}
		den.Div(den, five)
		fives++
	}
	// Every accepted input is decimal, so the denominator has no other factor.
	// If a caller nevertheless produced one, RatString is better than dropping
	// the value silently; database validation will refuse it.
	if den.Cmp(big.NewInt(1)) != 0 {
		return value.RatString()
	}
	scale := max(twos, fives)
	num.Mul(num, new(big.Int).Exp(two, big.NewInt(int64(scale-twos)), nil))
	num.Mul(num, new(big.Int).Exp(five, big.NewInt(int64(scale-fives)), nil))
	digits := num.String()
	if scale == 0 {
		if negative && num.Sign() != 0 {
			return "-" + digits
		}
		return digits
	}
	if len(digits) <= scale {
		digits = strings.Repeat("0", scale-len(digits)+1) + digits
	}
	whole := digits[:len(digits)-scale]
	fraction := digits[len(digits)-scale:]
	if negative && num.Sign() != 0 {
		return "-" + whole + "." + fraction
	}
	return whole + "." + fraction
}

func decimalPtr(value any, kis bool) *string {
	var parsed string
	var ok bool
	if kis {
		parsed, ok = parseKISDecimal(value)
	} else {
		parsed, ok = parseProviderDecimal(value)
	}
	if !ok {
		return nil
	}
	return &parsed
}

func integerPtr(value any, kis bool) *int64 {
	var decimal string
	var ok bool
	if kis {
		decimal, ok = parseKISDecimal(value)
	} else {
		decimal, ok = parseProviderDecimal(value)
	}
	if !ok {
		return nil
	}
	rat, ok := new(big.Rat).SetString(decimal)
	if !ok || !rat.IsInt() || !rat.Num().IsInt64() {
		return nil
	}
	v := rat.Num().Int64()
	return &v
}

func integerTruncPtr(value any) *int64 {
	text, ok := scalarString(value)
	if !ok {
		return nil
	}
	decimal, ok := parseDecimal(strings.ReplaceAll(text, ",", ""))
	if !ok {
		return nil
	}
	rat, ok := new(big.Rat).SetString(decimal)
	if !ok || !rat.Num().IsInt64() {
		return nil
	}
	quotient := new(big.Int).Quo(rat.Num(), rat.Denom())
	if !quotient.IsInt64() {
		return nil
	}
	v := quotient.Int64()
	return &v
}

func multiplyDecimal(raw string, multiplier int64) (string, bool) {
	value, ok := new(big.Rat).SetString(raw)
	if !ok {
		return "", false
	}
	value.Mul(value, big.NewRat(multiplier, 1))
	return ratDecimal(value), true
}

func decimalEqual(a, b string) bool {
	left, okA := new(big.Rat).SetString(a)
	right, okB := new(big.Rat).SetString(b)
	return okA && okB && left.Cmp(right) == 0
}
