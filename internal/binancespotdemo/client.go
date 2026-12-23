package binancespotdemo

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptrace"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/mgh3326/fillwire/internal/binancedemo"
)

// BaseURL is the only place this package sends anything.
const BaseURL = "https://" + restHost

const (
	restHost     = "demo-api.binance.com"
	recvWindowMS = "5000"
	callTimeout  = 15 * time.Second
	maxBodyBytes = 4 << 20
	maxMessage   = 200
)

type endpoint struct {
	method, path string
	signed       bool
}

var (
	exchangeInfoEndpoint = endpoint{http.MethodGet, "/api/v3/exchangeInfo", false}
	bookTickerEndpoint   = endpoint{http.MethodGet, "/api/v3/ticker/bookTicker", false}
	timeEndpoint         = endpoint{http.MethodGet, "/api/v3/time", false}
	accountEndpoint      = endpoint{http.MethodGet, "/api/v3/account", true}
	queryOrderEndpoint   = endpoint{http.MethodGet, "/api/v3/order", true}
	openOrdersEndpoint   = endpoint{http.MethodGet, "/api/v3/openOrders", true}
	myTradesEndpoint     = endpoint{http.MethodGet, "/api/v3/myTrades", true}
	newOrderEndpoint     = endpoint{http.MethodPost, "/api/v3/order", true}
	cancelOrderEndpoint  = endpoint{http.MethodDelete, "/api/v3/order", true}
)

// allowedRequests is the closed list checked again right before a request is
// sent. It is written out on its own, not derived from the endpoints above.
var allowedRequests = map[string]bool{
	"GET /api/v3/exchangeInfo":      true,
	"GET /api/v3/ticker/bookTicker": true,
	"GET /api/v3/time":              true,
	"GET /api/v3/account":           true,
	"GET /api/v3/order":             true,
	"GET /api/v3/openOrders":        true,
	"GET /api/v3/myTrades":          true,
	"POST /api/v3/order":            true,
	"DELETE /api/v3/order":          true,
}

// ErrNotSent means no byte of the request left this process.
var ErrNotSent = errors.New("binance spot demo: request not sent")

// APIError is an HTTP answer that is not a success. Code is 0 when the body
// held none.
type APIError struct {
	Status  int
	Code    int64
	Message string
}

func (e *APIError) Error() string {
	return "binance spot demo: " + describe(e.Status, e.Code, e.Message)
}

// Stop is HTTP 401, 403, 418 or 429: the caller must stop calling.
type Stop struct {
	Status        int
	Code          int64
	Message       string
	RetryAfter    time.Duration
	HasRetryAfter bool
}

func (e *Stop) Error() string {
	text := "binance spot demo: stop: " + describe(e.Status, e.Code, e.Message)
	if e.HasRetryAfter {
		text += " (retry after " + e.RetryAfter.String() + ")"
	}
	return text
}

func describe(status int, code int64, message string) string {
	text := "HTTP " + strconv.Itoa(status)
	if code != 0 {
		text += ", code " + strconv.FormatInt(code, 10)
	}
	if message != "" {
		text += ": " + message
	}
	return text
}

// Options replaces the network and the clock. The zero value is what a program
// uses: a direct HTTPS transport and time.Now.
type Options struct {
	// Transport is for tests. It receives requests already addressed to BaseURL.
	Transport http.RoundTripper
	// Now stamps signed requests.
	Now func() time.Time
}

// Client is safe for concurrent use.
type Client struct {
	// credentials is a closure because fmt follows a nested pointer under a
	// wrong verb, and it cannot look inside a func.
	credentials func() (key, secret string)
	transport   http.RoundTripper
	now         func() time.Time
	timeout     time.Duration
}

// Format keeps the credentials out of every fmt verb.
func (Client) Format(f fmt.State, _ rune) {
	_, _ = io.WriteString(f, "binancespotdemo.Client("+BaseURL+")")
}

// String implements fmt.Stringer without the credentials.
func (c Client) String() string { return fmt.Sprint(c) }

// New builds a client from the Spot Demo credential pair in environ, chosen by
// the rule of binancedemo.Credentials.
func New(environ map[string]string, options Options) (*Client, error) {
	key, secret, ok := binancedemo.Credentials(environ)
	if !ok {
		return nil, fmt.Errorf("binance spot demo: credentials are not set: need %s and %s, or %s and %s",
			binancedemo.APIKeyEnv, binancedemo.APISecretEnv, binancedemo.FallbackKeyEnv, binancedemo.FallbackSecret)
	}
	c := &Client{credentials: func() (string, string) { return key, secret }, transport: options.Transport, now: options.Now, timeout: callTimeout}
	if c.transport == nil {
		c.transport = newTransport()
	}
	if c.now == nil {
		c.now = time.Now
	}
	return c, nil
}

// newTransport uses no environment proxy. HTTP/1 without reused connections
// also means net/http never sends a request a second time.
func newTransport() *http.Transport {
	protocols := new(http.Protocols)
	protocols.SetHTTP1(true)
	return &http.Transport{
		Proxy:               nil,
		DisableKeepAlives:   true,
		Protocols:           protocols,
		DialContext:         (&net.Dialer{Timeout: 10 * time.Second}).DialContext,
		TLSHandshakeTimeout: 10 * time.Second,
	}
}

// query keeps parameters in the order they are signed and sent.
type query []string

func (q *query) add(name, value string) {
	*q = append(*q, name+"="+url.QueryEscape(value))
}

type reply struct {
	status     int
	retryAfter string
	body       []byte
	bodyErr    error
}

// call sends one request. An error is either an ErrNotSent or a failure after
// which the request may have reached the exchange.
func (c *Client) call(ctx context.Context, ep endpoint, params query) (reply, error) {
	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	if ep.signed {
		params.add("recvWindow", recvWindowMS)
		params.add("timestamp", strconv.FormatInt(c.now().UnixMilli(), 10))
	}
	raw := strings.Join(params, "&")
	if ep.signed {
		_, secret := c.credentials()
		mac := hmac.New(sha256.New, []byte(secret))
		_, _ = mac.Write([]byte(raw))
		raw += "&signature=" + hex.EncodeToString(mac.Sum(nil))
	}
	target := BaseURL + ep.path
	if raw != "" {
		target += "?" + raw
	}

	var connected atomic.Bool
	traced := httptrace.WithClientTrace(ctx, &httptrace.ClientTrace{
		GotConn: func(httptrace.GotConnInfo) { connected.Store(true) },
	})
	req, err := http.NewRequestWithContext(traced, ep.method, target, nil)
	if err != nil {
		return reply{}, fmt.Errorf("%w: build request", ErrNotSent)
	}
	if ep.signed {
		key, _ := c.credentials()
		req.Header.Set("X-MBX-APIKEY", key)
	}
	if err := ctx.Err(); err != nil {
		return reply{}, fmt.Errorf("%w: %w", ErrNotSent, err)
	}
	response, err := c.transmit(req)
	if err != nil {
		var op *net.OpError
		switch {
		case errors.Is(err, ErrNotSent):
			return reply{}, err
		case !connected.Load() && errors.As(err, &op) && op.Op == "dial":
			return reply{}, fmt.Errorf("%w: %s", ErrNotSent, c.scrub(err.Error()))
		case ctx.Err() != nil:
			return reply{}, fmt.Errorf("binance spot demo: request failed: %w", ctx.Err())
		default:
			return reply{}, errors.New("binance spot demo: request failed: " + c.scrub(err.Error()))
		}
	}
	if response == nil || response.Body == nil {
		return reply{}, errors.New("binance spot demo: transport returned no response")
	}
	defer response.Body.Close()
	out := reply{status: response.StatusCode, retryAfter: response.Header.Get("Retry-After")}
	out.body, err = io.ReadAll(io.LimitReader(response.Body, maxBodyBytes+1))
	switch {
	case err != nil:
		out.bodyErr = errors.New("binance spot demo: response body could not be read")
	case len(out.body) > maxBodyBytes:
		out.bodyErr = errors.New("binance spot demo: response body is too large")
	}
	return out, nil
}

// transmit is the only way out. It checks the built request once more, and
// calls the transport directly so that no redirect is ever followed.
func (c *Client) transmit(req *http.Request) (*http.Response, error) {
	u := req.URL
	if u.Scheme != "https" || u.Host != restHost || (req.Host != "" && req.Host != restHost) ||
		u.User != nil || u.Opaque != "" || u.RawPath != "" || !allowedRequests[req.Method+" "+u.Path] {
		return nil, fmt.Errorf("%w: method, host or path is not allowed", ErrNotSent)
	}
	return c.transport.RoundTrip(req)
}

// refusal is nil for a readable 2xx and otherwise a *Stop, an *APIError or an
// unreadable-body error.
func (c *Client) refusal(r reply) error {
	code, message := c.errorBody(r)
	switch {
	case r.status == http.StatusUnauthorized, r.status == http.StatusForbidden,
		r.status == http.StatusTeapot, r.status == http.StatusTooManyRequests:
		stop := &Stop{Status: r.status, Code: code, Message: message}
		stop.RetryAfter, stop.HasRetryAfter = c.retryAfter(r.retryAfter)
		return stop
	case r.status >= 300 && r.status < 400:
		return &APIError{Status: r.status, Message: "redirect refused"}
	case r.status < 200 || r.status >= 300:
		return &APIError{Status: r.status, Code: code, Message: message}
	}
	return r.bodyErr
}

func (c *Client) errorBody(r reply) (int64, string) {
	if r.status < 400 || r.bodyErr != nil {
		return 0, ""
	}
	var body struct {
		Code *int64 `json:"code"`
		Msg  string `json:"msg"`
	}
	if json.Unmarshal(r.body, &body) != nil || body.Code == nil {
		return 0, ""
	}
	message := []rune(c.scrub(body.Msg))
	if len(message) > maxMessage {
		message = message[:maxMessage]
	}
	return *body.Code, string(message)
}

func (c *Client) retryAfter(header string) (time.Duration, bool) {
	header = strings.TrimSpace(header)
	if seconds, err := strconv.ParseInt(header, 10, 32); err == nil && seconds >= 0 {
		return time.Duration(seconds) * time.Second, true
	}
	if at, err := http.ParseTime(header); err == nil {
		return max(at.Sub(c.now()), 0), true
	}
	return 0, false
}

// scrub removes the credentials from text that came from outside.
func (c *Client) scrub(text string) string {
	key, secret := c.credentials()
	for _, value := range []string{secret, key} {
		text = strings.ReplaceAll(text, value, "[redacted]")
	}
	return text
}

// read sends a request and decodes a 2xx body into out.
func (c *Client) read(ctx context.Context, ep endpoint, params query, out any) error {
	r, err := c.call(ctx, ep, params)
	if err != nil {
		return err
	}
	if err := c.refusal(r); err != nil {
		return err
	}
	if err := json.Unmarshal(r.body, out); err != nil {
		return fmt.Errorf("binance spot demo: malformed %s response: %s", ep.path, c.scrub(err.Error()))
	}
	return nil
}

func malformed(ep endpoint, what string) error {
	return fmt.Errorf("binance spot demo: malformed %s response: %s", ep.path, what)
}

var (
	symbolPattern        = regexp.MustCompile(`^[A-Z0-9]{2,20}$`)
	clientOrderIDPattern = regexp.MustCompile(`^[A-Za-z0-9_-]{1,36}$`)
)

func symbolQuery(symbol string) (query, error) {
	if !symbolPattern.MatchString(symbol) {
		return nil, fmt.Errorf("%w: invalid symbol", ErrNotSent)
	}
	var q query
	q.add("symbol", symbol)
	return q, nil
}
