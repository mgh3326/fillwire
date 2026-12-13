package dailycandle

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/mgh3326/fillwire/internal/netpolicy"
)

// Closed error vocabulary. A failure summary carries only these classes,
// never an upstream message or a credential.
var (
	ErrMalformed        = errors.New("dailycandle: provider response is malformed")
	ErrRateLimited      = errors.New("dailycandle: provider rate limited the read")
	ErrRefused          = errors.New("dailycandle: provider refused the read")
	ErrTokenUnavailable = errors.New("dailycandle: access token unavailable")
	ErrCredentialHost   = errors.New("dailycandle: credential host must be https or loopback")
	ErrNoData           = errors.New("dailycandle: no daily rows from any source")
	ErrNotSeeded        = errors.New("dailycandle: crypto instrument not seeded")
	// ErrDatabaseUnavailable is a run that could not open the database or
	// read its universe.
	ErrDatabaseUnavailable = errors.New("dailycandle: database unavailable")
	errTokenExpired        = errors.New("dailycandle: cached token expired")
)

// ErrorClass maps an error to the closed vocabulary used in summaries. The
// Python summary reports the exception class name; these are the Go names.
func ErrorClass(err error) string {
	switch {
	case err == nil:
		return ""
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return "canceled"
	case errors.Is(err, ErrRateLimited):
		return "rate_limited"
	case errors.Is(err, ErrTokenUnavailable), errors.Is(err, errTokenExpired):
		return "token_unavailable"
	case errors.Is(err, ErrMalformed):
		return "malformed_response"
	case errors.Is(err, ErrCredentialHost):
		return "credential_host"
	case errors.Is(err, ErrNoData):
		return "no_data"
	case errors.Is(err, ErrDatabaseUnavailable):
		return "database_unavailable"
	case errors.Is(err, ErrNotSeeded):
		return "instrument_not_seeded"
	case errors.Is(err, ErrNotTradable):
		return "not_tradable_usdt_perpetual"
	case errors.Is(err, ErrUSDMHost):
		return "credential_host"
	case errors.Is(err, ErrRefused):
		return "fetch_error"
	default:
		return "fetch_error"
	}
}

// TokenSource returns a cached access token. Implementations are read-only
// (a Redis GET or gatewayd fetch), never issuance.
type TokenSource func(context.Context) (string, error)

// ValidateHost refuses a host that would carry a credential over cleartext:
// https anywhere, http only to loopback (tests and local smoke). User info,
// queries and fragments are refused.
func ValidateHost(raw string) error {
	parsed, err := url.Parse(raw)
	if err != nil || parsed.Hostname() == "" || parsed.User != nil || parsed.RawQuery != "" || parsed.Fragment != "" {
		return ErrCredentialHost
	}
	switch strings.ToLower(parsed.Scheme) {
	case "https":
		return nil
	case "http":
		if netpolicy.IsLoopbackHost(parsed.Hostname()) {
			return nil
		}
	}
	return ErrCredentialHost
}

const maxBody = 4 << 20

// getJSON performs one GET and returns the body of a 2xx answer. 429 is
// ErrRateLimited; any other status is ErrRefused. Redirects are not followed.
func getJSON(ctx context.Context, client *http.Client, target string, header http.Header) ([]byte, int, error) {
	body, status, _, err := getJSONRetry(ctx, client, target, header)
	return body, status, err
}

// getJSONRetry is getJSON that also returns the Retry-After of a 429, as
// delta-seconds or an HTTP-date; zero when absent or unreadable.
func getJSONRetry(ctx context.Context, client *http.Client, target string, header http.Header) ([]byte, int, time.Duration, error) {
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, target, nil)
	if err != nil {
		return nil, 0, 0, ErrMalformed
	}
	for key, values := range header {
		for _, value := range values {
			request.Header.Add(key, value)
		}
	}
	httpClient := http.Client{Timeout: 10 * time.Second}
	if client != nil {
		httpClient = *client
	}
	if httpClient.Timeout <= 0 {
		httpClient.Timeout = 10 * time.Second
	}
	httpClient.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	response, err := httpClient.Do(request)
	if err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return nil, 0, 0, ctxErr
		}
		return nil, 0, 0, ErrRefused
	}
	defer response.Body.Close()
	var retryAfter time.Duration
	if response.StatusCode == http.StatusTooManyRequests {
		retryAfter = parseRetryAfter(response.Header.Get("Retry-After"), time.Now())
	}
	body, err := io.ReadAll(io.LimitReader(response.Body, maxBody))
	if err != nil {
		return nil, response.StatusCode, retryAfter, ErrMalformed
	}
	switch {
	case response.StatusCode == http.StatusTooManyRequests:
		return body, response.StatusCode, retryAfter, ErrRateLimited
	case response.StatusCode < 200 || response.StatusCode > 299:
		return body, response.StatusCode, 0, ErrRefused
	}
	return body, response.StatusCode, 0, nil
}

// parseRetryAfter reads a Retry-After header: delta-seconds or an HTTP-date
// relative to now. Absent, negative or unreadable is zero.
func parseRetryAfter(raw string, now time.Time) time.Duration {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return 0
	}
	if seconds, err := strconv.Atoi(raw); err == nil {
		if seconds > 0 {
			return time.Duration(seconds) * time.Second
		}
		return 0
	}
	if when, err := http.ParseTime(raw); err == nil {
		if wait := when.Sub(now); wait > 0 {
			return wait
		}
	}
	return 0
}

// jsonText reads a JSON scalar as text: a string as is, a number in its
// shortest form. Anything else is absent.
func jsonText(value any) (string, bool) {
	switch typed := value.(type) {
	case string:
		return typed, typed != ""
	case float64:
		return strconv.FormatFloat(typed, 'g', -1, 64), true
	case json.Number:
		return typed.String(), typed != ""
	}
	return "", false
}

// decodeJSON decodes with json.Number so a number keeps the literal text the
// provider sent; parseNumber then reads it exactly as Python's float() does.
func decodeJSON(body []byte, target any) error {
	decoder := json.NewDecoder(bytes.NewReader(body))
	decoder.UseNumber()
	if err := decoder.Decode(target); err != nil {
		return ErrMalformed
	}
	return nil
}

// optionalText is nil only for an absent or null value, which takes the
// frame_to_rows default. A present string, even blank, is kept so that
// numberText refuses it as Python's float("") does, and the lane fails over
// instead of storing a synthetic value.
func optionalText(value any) *string {
	if typed, ok := value.(string); ok {
		return &typed
	}
	text, ok := jsonText(value)
	if !ok {
		return nil
	}
	return &text
}

func requiredText(row map[string]any, key string) (string, error) {
	text, ok := jsonText(row[key])
	if !ok {
		return "", fmt.Errorf("%w: missing %s", ErrMalformed, key)
	}
	return text, nil
}
