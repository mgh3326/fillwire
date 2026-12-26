// Package retryafter is the one reader of the HTTP Retry-After header, so
// every source accepts the same forms. What a caller does with the wait (a
// floor, a longest wait it will honour) stays with the caller.
package retryafter

import (
	"net/http"
	"strconv"
	"strings"
	"time"
)

// Parse reads either form of a Retry-After value: whole seconds, or an HTTP
// date measured against now. ok is false when the value is absent, negative,
// malformed or more seconds than fit in 32 bits. A date that has passed is a
// valid zero wait.
func Parse(value string, now time.Time) (wait time.Duration, ok bool) {
	value = strings.TrimSpace(value)
	if seconds, err := strconv.ParseInt(value, 10, 32); err == nil && seconds >= 0 {
		return time.Duration(seconds) * time.Second, true
	}
	if at, err := http.ParseTime(value); err == nil {
		return max(at.Sub(now), 0), true
	}
	return 0, false
}

// Wait is Parse for callers that treat a missing value and a zero wait alike.
func Wait(value string, now time.Time) time.Duration {
	wait, _ := Parse(value, now)
	return wait
}
