package dailycandle

import (
	"errors"
	"math"
	"strconv"
	"strings"
)

var errNumber = errors.New("dailycandle: not a finite number")

// parseNumber is Python's float(text) for the values providers send: optional
// surrounding whitespace, a sign, digits, a decimal point and an exponent.
// Infinities and NaN are refused: the Python writer would store them as
// numeric NaN or fail, and a daily candle never carries one.
func parseNumber(raw string) (float64, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return 0, errNumber
	}
	for _, r := range trimmed {
		switch {
		case r >= '0' && r <= '9', r == '.', r == '+', r == '-', r == 'e', r == 'E':
		default:
			return 0, errNumber
		}
	}
	value, err := strconv.ParseFloat(trimmed, 64)
	if err != nil || math.IsInf(value, 0) || math.IsNaN(value) {
		return 0, errNumber
	}
	return value, nil
}

// pyRepr renders a float64 the way Python's repr(float) does, which is the
// text auto_trader's numeric_bind sends to a numeric column: the shortest
// round-trip digits, fixed notation with a trailing ".0" for whole values when
// the decimal exponent is in (-4, 16], scientific notation otherwise
// ("1e+16", "1.5e-05").
func pyRepr(value float64) string {
	if value == 0 {
		if math.Signbit(value) {
			return "-0.0"
		}
		return "0.0"
	}
	sign := ""
	if value < 0 {
		sign = "-"
		value = -value
	}
	// 'e' with -1 precision gives the shortest digits: "d.ddde±XX".
	formatted := strconv.FormatFloat(value, 'e', -1, 64)
	mantissa, exponentText, _ := strings.Cut(formatted, "e")
	exponent, _ := strconv.Atoi(exponentText)
	digits := strings.Replace(mantissa, ".", "", 1)
	// value = 0.<digits> * 10^decpt
	decpt := exponent + 1
	if decpt > -4 && decpt <= 16 {
		switch {
		case decpt <= 0:
			return sign + "0." + strings.Repeat("0", -decpt) + digits
		case decpt >= len(digits):
			return sign + digits + strings.Repeat("0", decpt-len(digits)) + ".0"
		default:
			return sign + digits[:decpt] + "." + digits[decpt:]
		}
	}
	mantissaText := digits[:1]
	if len(digits) > 1 {
		mantissaText += "." + digits[1:]
	}
	exponentSign := "+"
	if exponent < 0 {
		exponentSign = "-"
		exponent = -exponent
	}
	exponentDigits := strconv.Itoa(exponent)
	if len(exponentDigits) < 2 {
		exponentDigits = "0" + exponentDigits
	}
	return sign + mantissaText + "e" + exponentSign + exponentDigits
}

// numberText parses raw and returns its Python repr.
func numberText(raw string) (string, float64, error) {
	value, err := parseNumber(raw)
	if err != nil {
		return "", 0, err
	}
	return pyRepr(value), value, nil
}
