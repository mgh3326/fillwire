// Package decimaltext compares numbers carried as text, so every comparison
// report and revision check agrees on which two values are the same.
package decimaltext

import (
	"math/big"
	"strings"
)

// Equal reports whether a and b are the same number: "1.50" equals "1.5".
// Surrounding space is ignored. When either side is not a number they are
// equal only as text, so two identical unreadable values are not a difference.
func Equal(a, b string) bool {
	a, b = strings.TrimSpace(a), strings.TrimSpace(b)
	if a == b {
		return true
	}
	left, okLeft := new(big.Rat).SetString(a)
	right, okRight := new(big.Rat).SetString(b)
	return okLeft && okRight && left.Cmp(right) == 0
}

// EqualPtr is Equal for nullable values: nil equals only nil.
func EqualPtr(a, b *string) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	return Equal(*a, *b)
}
