package binancespotdemo

// Every response here is synthetic, written from the Binance Spot REST
// documentation (rest-api.md, errors.md); none was recorded from an exchange.

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/mgh3326/fillwire/internal/binancedemo"
)

const (
	testKey    = "made-up-key"
	testSecret = "made-up-secret"
)

var testTime = time.Date(2026, 1, 2, 3, 4, 5, 6_000_000, time.UTC)

func testEnviron() map[string]string {
	return map[string]string{binancedemo.APIKeyEnv: testKey, binancedemo.APISecretEnv: testSecret}
}

type seen struct {
	method, path, query, key string
}

// fakeExchange is a local HTTP server standing in for the Spot Demo host.
type fakeExchange struct {
	server *httptest.Server
	mu     sync.Mutex
	seen   []seen
}

func (f *fakeExchange) requests() []seen {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]seen(nil), f.seen...)
}

type roundTripper func(*http.Request) (*http.Response, error)

func (f roundTripper) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }

// toLocal moves a request for the real host to a local address, after the
// client has built and checked it. It sends through the production transport.
func toLocal(address string) roundTripper {
	transport := newTransport()
	return func(req *http.Request) (*http.Response, error) {
		if req.URL.Scheme != "https" || req.URL.Host != "demo-api.binance.com" {
			return nil, fmt.Errorf("unexpected target %s://%s", req.URL.Scheme, req.URL.Host)
		}
		local := req.Clone(req.Context())
		local.URL.Scheme, local.URL.Host, local.Host = "http", address, address
		return transport.RoundTrip(local)
	}
}

func newClient(t *testing.T, transport http.RoundTripper) *Client {
	t.Helper()
	c, err := New(testEnviron(), Options{Transport: transport, Now: func() time.Time { return testTime }})
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func newFake(t *testing.T, handler http.HandlerFunc) (*Client, *fakeExchange) {
	t.Helper()
	f := &fakeExchange{}
	f.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		f.seen = append(f.seen, seen{r.Method, r.URL.Path, r.URL.RawQuery, r.Header.Get("X-MBX-APIKEY")})
		f.mu.Unlock()
		handler(w, r)
	}))
	t.Cleanup(f.server.Close)
	return newClient(t, toLocal(f.server.Listener.Addr().String())), f
}

func answer(status int, body string) http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(status)
		_, _ = io.WriteString(w, body)
	}
}

func testFilters() Filters {
	return Filters{Symbol: "BTCUSDT", Status: "TRADING", MinPrice: dec("0.01"), MaxPrice: dec("1000000"),
		TickSize: dec("0.01"), MinQuantity: dec("0.00001"), MaxQuantity: dec("9000"), StepSize: dec("0.00001"),
		MinNotional: dec("5")}
}

func dec(s string) Decimal {
	d, err := ParseDecimal(s)
	if err != nil {
		panic(s)
	}
	return d
}

func testOrder() NewOrder {
	return NewOrder{Symbol: "BTCUSDT", Side: Buy, Price: "50000.12000000", Quantity: "0.00100", ClientOrderID: "zone-1"}
}

const orderBody = `{"symbol":"BTCUSDT","orderId":28,"orderListId":-1,"clientOrderId":"zone-1",
"transactTime":1767323045100,"price":"50000.12000000","origQty":"0.00100000","executedQty":"0.00000000",
"cummulativeQuoteQty":"0.00000000","status":"NEW","timeInForce":"GTC","type":"LIMIT","side":"BUY"}`

// calls makes every request the package can make.
var calls = []struct {
	name, method, path string
	call               func(context.Context, *Client) error
}{
	{"filters", "GET", "/api/v3/exchangeInfo", func(ctx context.Context, c *Client) error {
		_, err := c.Filters(ctx, "BTCUSDT")
		return err
	}},
	{"ticker", "GET", "/api/v3/ticker/bookTicker", func(ctx context.Context, c *Client) error {
		_, err := c.BookTicker(ctx, "BTCUSDT")
		return err
	}},
	{"time", "GET", "/api/v3/time", func(ctx context.Context, c *Client) error {
		_, err := c.ServerTime(ctx)
		return err
	}},
	{"account", "GET", "/api/v3/account", func(ctx context.Context, c *Client) error {
		_, err := c.Account(ctx)
		return err
	}},
	{"lookup", "GET", "/api/v3/order", func(ctx context.Context, c *Client) error {
		_, err := c.Lookup(ctx, "BTCUSDT", "zone-1")
		return err
	}},
	{"open orders", "GET", "/api/v3/openOrders", func(ctx context.Context, c *Client) error {
		_, err := c.OpenOrders(ctx, "BTCUSDT")
		return err
	}},
	{"trades by order", "GET", "/api/v3/myTrades", func(ctx context.Context, c *Client) error {
		_, err := c.TradesByOrder(ctx, "BTCUSDT", 28)
		return err
	}},
	{"trades since", "GET", "/api/v3/myTrades", func(ctx context.Context, c *Client) error {
		_, err := c.TradesSince(ctx, "BTCUSDT", testTime)
		return err
	}},
	{"place", "POST", "/api/v3/order", func(ctx context.Context, c *Client) error {
		result, err := c.Place(ctx, testFilters(), testOrder())
		if err == nil && result.Outcome != Accepted {
			err = result.Cause
		}
		return err
	}},
	{"cancel", "DELETE", "/api/v3/order", func(ctx context.Context, c *Client) error {
		_, err := c.Cancel(ctx, "BTCUSDT", "zone-1")
		return err
	}},
}

func TestOnlyTheClosedListCanBeSent(t *testing.T) {
	const host = "https://demo-api.binance.com"
	sent := 0
	c := newClient(t, roundTripper(func(*http.Request) (*http.Response, error) {
		sent++
		return &http.Response{StatusCode: 200, Body: http.NoBody}, nil
	}))
	allowed := map[string]bool{}
	for _, pair := range []string{
		"GET /api/v3/exchangeInfo", "GET /api/v3/ticker/bookTicker", "GET /api/v3/account", "GET /api/v3/order",
		"GET /api/v3/openOrders", "GET /api/v3/myTrades", "GET /api/v3/time", "POST /api/v3/order",
		"DELETE /api/v3/order",
	} {
		allowed[pair] = true
	}
	paths := []string{"/api/v3/exchangeInfo", "/api/v3/ticker/bookTicker", "/api/v3/account", "/api/v3/order",
		"/api/v3/openOrders", "/api/v3/myTrades", "/api/v3/time", "/api/v3/order/test", "/api/v3/orderList",
		"/api/v3/order/oco", "/api/v3/sor/order", "/api/v3/order/cancelReplace", "/sapi/v1/capital/withdraw/apply",
		"/fapi/v1/order", "/api/v3/order/", "/api/v3/account/../order", ""}
	for _, method := range []string{"GET", "POST", "PUT", "DELETE", "PATCH", "HEAD"} {
		for _, path := range paths {
			req, err := http.NewRequest(method, host+path, nil)
			if err != nil {
				t.Fatal(err)
			}
			before := sent
			_, err = c.transmit(req)
			want := allowed[method+" "+path]
			if got := sent == before+1; got != want || (err == nil) != want {
				t.Errorf("%s %s: sent=%v err=%v, want sent=%v", method, path, got, err, want)
			}
		}
	}
	for name, mutate := range map[string]func(*http.Request){
		"plain http":     func(r *http.Request) { r.URL.Scheme = "http" },
		"live host":      func(r *http.Request) { r.URL.Host, r.Host = "api.binance.com", "api.binance.com" },
		"testnet host":   func(r *http.Request) { r.URL.Host, r.Host = "testnet.binance.vision", "" },
		"suffix host":    func(r *http.Request) { r.URL.Host, r.Host = "demo-api.binance.com.example.invalid", "" },
		"port":           func(r *http.Request) { r.URL.Host, r.Host = "demo-api.binance.com:8443", "" },
		"host header":    func(r *http.Request) { r.Host = "api.binance.com" },
		"userinfo":       func(r *http.Request) { r.URL.User = userinfo() },
		"encoded path":   func(r *http.Request) { r.URL.RawPath = "/api/v3/%6Frder" },
		"opaque request": func(r *http.Request) { r.URL.Opaque = "//api.binance.com/api/v3/order" },
	} {
		req, err := http.NewRequest("POST", host+"/api/v3/order", nil)
		if err != nil {
			t.Fatal(err)
		}
		mutate(req)
		before := sent
		if _, err := c.transmit(req); !errors.Is(err, ErrNotSent) || sent != before {
			t.Errorf("%s: err=%v sent=%d, want ErrNotSent and nothing sent", name, err, sent-before)
		}
	}
}

func TestEveryCallSendsOneListedRequest(t *testing.T) {
	for _, tc := range calls {
		c, f := newFake(t, answer(500, ""))
		_ = tc.call(context.Background(), c)
		got := f.requests()
		if len(got) != 1 || got[0].method != tc.method || got[0].path != tc.path {
			t.Errorf("%s sent %+v, want one %s %s", tc.name, got, tc.method, tc.path)
		}
	}
}

func TestRedirectIsAnErrorAndIsNotFollowed(t *testing.T) {
	for _, status := range []int{301, 302, 303, 307, 308} {
		for _, tc := range calls {
			c, f := newFake(t, func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Location", "/api/v3/time")
				w.WriteHeader(status)
			})
			err := tc.call(context.Background(), c)
			var api *APIError
			if !errors.As(err, &api) || api.Status != status {
				t.Errorf("%d %s: err=%v, want an APIError with the status", status, tc.name, err)
			}
			if n := len(f.requests()); n != 1 {
				t.Errorf("%d %s: %d requests, want 1", status, tc.name, n)
			}
		}
	}
}

func TestDefaultTransportUsesNoProxyAndNeverResends(t *testing.T) {
	t.Setenv("HTTPS_PROXY", "http://proxy.example.invalid:3128")
	c, err := New(testEnviron(), Options{})
	if err != nil {
		t.Fatal(err)
	}
	transport, ok := c.transport.(*http.Transport)
	if !ok || transport.Proxy != nil || !transport.DisableKeepAlives ||
		transport.Protocols == nil || !transport.Protocols.HTTP1() || transport.Protocols.HTTP2() {
		t.Fatalf("default transport = %+v", c.transport)
	}
}

func TestSignedRequestMatchesTheExpectedQueryAndSignature(t *testing.T) {
	c, f := newFake(t, answer(200, orderBody))
	if _, err := c.Place(context.Background(), testFilters(), testOrder()); err != nil {
		t.Fatal(err)
	}
	// The signature is `openssl dgst -sha256 -hmac made-up-secret` of the query
	// up to "&signature=".
	const want = "symbol=BTCUSDT&side=BUY&type=LIMIT&timeInForce=GTC&quantity=0.001&price=50000.12" +
		"&newClientOrderId=zone-1&newOrderRespType=RESULT&recvWindow=5000&timestamp=1767323045006" +
		"&signature=7712f9c88c6880ce74a0dad82cdf738b45ef65a684010f99b31809e1dde7e73e"
	got := f.requests()
	if len(got) != 1 || got[0].query != want || got[0].key != testKey {
		t.Fatalf("sent %+v, want query %s with the key header", got, want)
	}

	c, f = newFake(t, answer(200, `{"serverTime":1767323045000}`))
	if _, err := c.ServerTime(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := f.requests(); got[0].query != "" || got[0].key != "" {
		t.Fatalf("public request carried %+v, want no key and no signature", got[0])
	}
}

func TestCredentialsFollowThePairRule(t *testing.T) {
	for name, environ := range map[string]map[string]string{
		"none":     {},
		"half":     {binancedemo.APIKeyEnv: testKey},
		"mixed":    {binancedemo.APIKeyEnv: testKey, binancedemo.FallbackSecret: testSecret},
		"half sec": {binancedemo.FallbackSecret: testSecret},
	} {
		_, err := New(environ, Options{})
		if err == nil {
			t.Errorf("%s: no error", name)
			continue
		}
		assertClean(t, name, err.Error())
	}
	c, err := New(map[string]string{binancedemo.FallbackKeyEnv: testKey, binancedemo.FallbackSecret: testSecret}, Options{})
	if err != nil {
		t.Fatalf("fallback pair: %v", err)
	}
	if key, secret := c.credentials(); key != testKey || secret != testSecret {
		t.Fatal("fallback pair not used")
	}
}

func assertClean(t *testing.T, name, text string) {
	t.Helper()
	if strings.Contains(text, testKey) || strings.Contains(text, testSecret) {
		t.Errorf("%s shows a credential: %s", name, text)
	}
}

func TestCredentialsAppearInNoErrorOrPrint(t *testing.T) {
	echo := fmt.Sprintf(`{"code":-2014,"msg":"bad key %s secret %s"}`, testKey, testSecret)
	for _, status := range []int{400, 401, 429, 500} {
		c, _ := newFake(t, answer(status, echo))
		for _, tc := range calls {
			err := tc.call(context.Background(), c)
			if err == nil {
				t.Fatalf("%d %s: no error", status, tc.name)
			}
			assertClean(t, tc.name, fmt.Sprintf("%v %+v %#v", err, err, err))
		}
	}
	leaky := newClient(t, roundTripper(func(*http.Request) (*http.Response, error) {
		return nil, errors.New("proxy said " + testKey + " " + testSecret)
	}))
	// A 200 whose bad value is the secret must not quote it back either.
	bad, _ := newFake(t, answer(200, `{"serverTime":"`+testSecret+`","balances":[{"asset":"BTC","free":"`+testSecret+`"}]}`))
	for _, c := range []*Client{leaky, bad} {
		for _, tc := range calls {
			if err := tc.call(context.Background(), c); err != nil {
				assertClean(t, tc.name, err.Error())
			}
		}
	}

	c := newClient(t, nil)
	holder := struct{ client Client }{*c}
	for _, verb := range []string{"%v", "%+v", "%#v", "%s", "%d", "%q", "%x"} {
		assertClean(t, verb+" pointer", fmt.Sprintf(verb, c))
		assertClean(t, verb+" value", fmt.Sprintf(verb, *c))
		assertClean(t, verb+" in a struct", fmt.Sprintf(verb, holder))
	}
	assertClean(t, "String", c.String())
}

func TestPlaceOutcomes(t *testing.T) {
	replace := func(old, new string) string { return strings.Replace(orderBody, old, new, 1) }
	for _, tc := range []struct {
		name    string
		handler http.HandlerFunc
		want    Outcome
	}{
		{"accepted", answer(200, orderBody), Accepted},
		{"accepted and filled", answer(200, replace(`"status":"NEW"`, `"status":"FILLED"`)), Accepted},
		{"insufficient balance", answer(400, `{"code":-2010,"msg":"Account has insufficient balance for requested action."}`), Rejected},
		{"filter failure", answer(400, `{"code":-1013,"msg":"Filter failure: LOT_SIZE"}`), Rejected},
		{"504", answer(504, "<html>gateway timeout</html>"), Uncertain},
		{"503 with a code", answer(503, `{"code":-1008,"msg":"busy"}`), Uncertain},
		{"500 with a rejection code", answer(500, `{"code":-2010,"msg":"x"}`), Uncertain},
		{"408", answer(408, `{"code":-1000,"msg":"x"}`), Uncertain},
		{"-1007", answer(400, `{"code":-1007,"msg":"Timeout waiting for response from backend server."}`), Uncertain},
		{"-1006", answer(400, `{"code":-1006,"msg":"unexpected response"}`), Uncertain},
		{"400 without JSON", answer(400, "blocked"), Uncertain},
		{"400 with a positive code", answer(400, `{"code":2010}`), Uncertain},
		{"400 without a code", answer(400, `{"msg":"no"}`), Uncertain},
		{"400 with trailing text", answer(400, `{"code":-2010} more`), Uncertain},
		{"unreadable 200", answer(200, "not json"), Uncertain},
		{"empty 200", answer(200, ""), Uncertain},
		{"truncated 200", func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Length", "4096")
			_, _ = io.WriteString(w, orderBody)
		}, Uncertain},
		{"another price", answer(200, replace(`"50000.12000000"`, `"50000.13000000"`)), Uncertain},
		{"another quantity", answer(200, replace(`"0.00100000"`, `"0.00200000"`)), Uncertain},
		{"another symbol", answer(200, replace("BTCUSDT", "ETHUSDT")), Uncertain},
		{"another side", answer(200, replace(`"side":"BUY"`, `"side":"SELL"`)), Uncertain},
		{"another type", answer(200, replace(`"type":"LIMIT"`, `"type":"MARKET"`)), Uncertain},
		{"another client id", answer(200, replace(`"zone-1"`, `"zone-2"`)), Uncertain},
		{"no order id", answer(200, replace(`"orderId":28,`, "")), Uncertain},
		{"no price", answer(200, replace(`"price":"50000.12000000",`, "")), Uncertain},
		{"ACK answer", answer(200, `{"symbol":"BTCUSDT","orderId":28,"clientOrderId":"zone-1"}`), Uncertain},
		{"connection dropped", func(http.ResponseWriter, *http.Request) { panic(http.ErrAbortHandler) }, Uncertain},
	} {
		c, f := newFake(t, tc.handler)
		result, err := c.Place(context.Background(), testFilters(), testOrder())
		if err != nil || result.Outcome != tc.want {
			t.Errorf("%s: outcome=%v err=%v cause=%v, want %v", tc.name, result.Outcome, err, result.Cause, tc.want)
		}
		if (result.Cause == nil) != (tc.want == Accepted) {
			t.Errorf("%s: cause=%v", tc.name, result.Cause)
		}
		if n := len(f.requests()); n != 1 {
			t.Errorf("%s: %d requests, want 1", tc.name, n)
		}
	}
}

func TestPlaceReturnsTheAcceptedOrderAndTheRejection(t *testing.T) {
	c, _ := newFake(t, answer(200, orderBody))
	result, err := c.Place(context.Background(), testFilters(), testOrder())
	want := Order{Symbol: "BTCUSDT", OrderID: 28, ClientOrderID: "zone-1", Side: Buy, Type: "LIMIT", TimeInForce: "GTC",
		Status: "NEW", Price: dec("50000.12"), Quantity: dec("0.001"), CumulativeQuoteKnown: true}
	if err != nil || result.Order != want {
		t.Fatalf("order = %+v err=%v, want %+v", result.Order, err, want)
	}
	c, _ = newFake(t, answer(400, `{"code":-2010,"msg":"Duplicate order sent."}`))
	result, _ = c.Place(context.Background(), testFilters(), testOrder())
	var api *APIError
	if !errors.As(result.Cause, &api) || api.Code != -2010 || api.Message != "Duplicate order sent." {
		t.Fatalf("cause = %v", result.Cause)
	}
}

func TestPlaceTimeoutAfterTheRequestWasRead(t *testing.T) {
	release := make(chan struct{})
	c, f := newFake(t, func(_ http.ResponseWriter, _ *http.Request) { <-release })
	t.Cleanup(func() { close(release) })
	c.timeout = 2 * time.Second
	result, err := c.Place(context.Background(), testFilters(), testOrder())
	if err != nil || result.Outcome != Uncertain || !errors.Is(result.Cause, context.DeadlineExceeded) {
		t.Fatalf("outcome=%v err=%v cause=%v", result.Outcome, err, result.Cause)
	}
	if n := len(f.requests()); n != 1 {
		t.Fatalf("%d requests, want 1", n)
	}
}

func TestPlaceThatCannotConnectIsNotSent(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address := listener.Addr().String()
	if err := listener.Close(); err != nil {
		t.Fatal(err)
	}
	attempts, local := 0, toLocal(address)
	c := newClient(t, roundTripper(func(req *http.Request) (*http.Response, error) {
		attempts++
		return local(req)
	}))
	result, err := c.Place(context.Background(), testFilters(), testOrder())
	if !errors.Is(err, ErrNotSent) || result != (PlaceResult{}) || attempts != 1 {
		t.Fatalf("result=%+v err=%v attempts=%d, want ErrNotSent after one attempt", result, err, attempts)
	}

	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := c.Place(cancelled, testFilters(), testOrder()); !errors.Is(err, ErrNotSent) ||
		!errors.Is(err, context.Canceled) || attempts != 1 {
		t.Fatalf("cancelled context: err=%v attempts=%d", err, attempts)
	}
}

func TestPlaceRefusesBeforeAnyRequest(t *testing.T) {
	c, f := newFake(t, answer(200, orderBody))
	for _, tc := range []struct {
		name string
		edit func(*NewOrder, *Filters)
		rule Rule
	}{
		{"empty client id", func(o *NewOrder, _ *Filters) { o.ClientOrderID = "" }, ""},
		{"long client id", func(o *NewOrder, _ *Filters) { o.ClientOrderID = strings.Repeat("a", 37) }, ""},
		{"client id with a space", func(o *NewOrder, _ *Filters) { o.ClientOrderID = "zone 1" }, ""},
		{"client id with a dot", func(o *NewOrder, _ *Filters) { o.ClientOrderID = "zone.1" }, ""},
		{"client id with a newline", func(o *NewOrder, _ *Filters) { o.ClientOrderID = "zone-1\n" }, ""},
		{"zero price", func(o *NewOrder, _ *Filters) { o.Price = "0.00" }, ""},
		{"negative price", func(o *NewOrder, _ *Filters) { o.Price = "-50000" }, ""},
		{"exponent price", func(o *NewOrder, _ *Filters) { o.Price = "5e4" }, ""},
		{"no price", func(o *NewOrder, _ *Filters) { o.Price = "" }, ""},
		{"zero quantity", func(o *NewOrder, _ *Filters) { o.Quantity = "0" }, ""},
		{"negative quantity", func(o *NewOrder, _ *Filters) { o.Quantity = "-0.001" }, ""},
		{"price off the tick", func(o *NewOrder, _ *Filters) { o.Price = "50000.125" }, RuleTickSize},
		{"quantity off the step", func(o *NewOrder, _ *Filters) { o.Quantity = "0.000015" }, RuleStepSize},
		{"below the minimum notional", func(o *NewOrder, _ *Filters) { o.Quantity = "0.00001" }, RuleMinNotional},
		{"above the maximum notional", func(_ *NewOrder, f *Filters) { f.MaxNotional = dec("50") }, RuleMaxNotional},
		{"symbol halted", func(_ *NewOrder, f *Filters) { f.Status = "HALT" }, RuleStatus},
		{"no filters", func(_ *NewOrder, f *Filters) { *f = Filters{} }, ""},
		{"filters of another symbol", func(_ *NewOrder, f *Filters) { f.Symbol = "ETHUSDT" }, ""},
		{"no side", func(o *NewOrder, _ *Filters) { o.Side = "" }, ""},
		{"lower case side", func(o *NewOrder, _ *Filters) { o.Side = "buy" }, ""},
		{"symbol with a parameter", func(o *NewOrder, f *Filters) { o.Symbol, f.Symbol = "BTCUSDT&type=MARKET", "BTCUSDT&type=MARKET" }, ""},
	} {
		order, filters := testOrder(), testFilters()
		tc.edit(&order, &filters)
		result, err := c.Place(context.Background(), filters, order)
		var failed *FilterError
		if !errors.Is(err, ErrNotSent) || result != (PlaceResult{}) {
			t.Errorf("%s: result=%+v err=%v, want ErrNotSent", tc.name, result, err)
		}
		if tc.rule != "" && (!errors.As(err, &failed) || failed.Rule != tc.rule) {
			t.Errorf("%s: err=%v, want rule %q", tc.name, err, tc.rule)
		}
	}
	for _, id := range []string{"", "a b", strings.Repeat("a", 37)} {
		if _, err := c.Lookup(context.Background(), "BTCUSDT", id); !errors.Is(err, ErrNotSent) {
			t.Errorf("lookup %q: %v", id, err)
		}
		if _, err := c.Cancel(context.Background(), "BTCUSDT", id); !errors.Is(err, ErrNotSent) {
			t.Errorf("cancel %q: %v", id, err)
		}
	}
	if n := len(f.requests()); n != 0 {
		t.Fatalf("%d requests, want none", n)
	}
}

func TestStopOnPlaceAndOnRead(t *testing.T) {
	for _, status := range []int{401, 403, 418, 429} {
		for _, header := range []struct {
			value string
			want  time.Duration
			has   bool
		}{
			{"", 0, false},
			{"30", 30 * time.Second, true},
			{testTime.Add(time.Minute).Format(http.TimeFormat), 59*time.Second + 994*time.Millisecond, true},
			{"soon", 0, false},
		} {
			c, f := newFake(t, func(w http.ResponseWriter, _ *http.Request) {
				if header.value != "" {
					w.Header().Set("Retry-After", header.value)
				}
				w.WriteHeader(status)
				_, _ = io.WriteString(w, `{"code":-1003,"msg":"Too much request weight used."}`)
			})
			result, placeErr := c.Place(context.Background(), testFilters(), testOrder())
			if result.Outcome != Uncertain {
				t.Errorf("%d place outcome = %v", status, result.Outcome)
			}
			_, readErr := c.Account(context.Background())
			for name, err := range map[string]error{"place": placeErr, "read": readErr} {
				var stop *Stop
				if !errors.As(err, &stop) || stop.Status != status || stop.RetryAfter != header.want ||
					stop.HasRetryAfter != header.has || errors.Is(err, ErrNotSent) {
					t.Errorf("%d %q %s: %#v", status, header.value, name, err)
				}
			}
			if n := len(f.requests()); n != 2 {
				t.Errorf("%d: %d requests, want 2", status, n)
			}
		}
	}
	// A body that cannot be read changes nothing about a stop.
	c, _ := newFake(t, func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Length", "99")
		w.WriteHeader(418)
	})
	var stop *Stop
	if _, err := c.Account(context.Background()); !errors.As(err, &stop) {
		t.Fatalf("err = %v, want a stop", err)
	}
}

func TestLookup(t *testing.T) {
	canceled := strings.Replace(orderBody, `"status":"NEW"`, `"status":"CANCELED"`, 1)
	c, f := newFake(t, answer(200, canceled))
	order, err := c.Lookup(context.Background(), "BTCUSDT", "zone-1")
	if err != nil || order.OrderID != 28 || order.Status != "CANCELED" || order.Price != dec("50000.12") {
		t.Fatalf("order=%+v err=%v", order, err)
	}
	if q := f.requests()[0].query; !strings.HasPrefix(q, "symbol=BTCUSDT&origClientOrderId=zone-1&recvWindow=5000&timestamp=1767323045006&signature=") {
		t.Fatalf("query = %s", q)
	}

	// A historical order's quote total can be negative: not available.
	c, _ = newFake(t, answer(200, strings.Replace(orderBody, `"cummulativeQuoteQty":"0.00000000"`, `"cummulativeQuoteQty":"-1.00000000"`, 1)))
	if order, err := c.Lookup(context.Background(), "BTCUSDT", "zone-1"); err != nil || order.CumulativeQuoteKnown {
		t.Fatalf("negative quote total: %+v %v", order, err)
	}

	for _, tc := range []struct {
		name     string
		status   int
		body     string
		notFound bool
	}{
		{"-2013", 400, `{"code":-2013,"msg":"Order does not exist."}`, true},
		{"500", 500, `{"code":-1000,"msg":"x"}`, false},
		{"500 with -2013", 500, `{"code":-2013}`, false},
		{"404 with -2013", 404, `{"code":-2013}`, false},
		{"archived", 400, `{"code":-2026,"msg":"archived"}`, false},
		{"404 page", 404, "not here", false},
		{"another order", 200, strings.Replace(orderBody, `"zone-1"`, `"zone-2"`, 1), false},
		{"another symbol", 200, strings.Replace(orderBody, "BTCUSDT", "ETHUSDT", 1), false},
		{"no status", 200, strings.Replace(orderBody, `"status":"NEW",`, "", 1), false},
		{"empty object", 200, `{}`, false},
		{"null", 200, `null`, false},
	} {
		c, f := newFake(t, answer(tc.status, tc.body))
		order, err := c.Lookup(context.Background(), "BTCUSDT", "zone-1")
		if err == nil || errors.Is(err, ErrNotFound) != tc.notFound || order != (Order{}) || len(f.requests()) != 1 {
			t.Errorf("%s: order=%+v err=%v", tc.name, order, err)
		}
	}
}

func TestCancel(t *testing.T) {
	body := strings.Replace(orderBody, `"clientOrderId":"zone-1"`, `"origClientOrderId":"zone-1","clientOrderId":"cancel-9"`, 1)
	body = strings.Replace(body, `"status":"NEW"`, `"status":"CANCELED"`, 1)
	c, f := newFake(t, answer(200, body))
	order, err := c.Cancel(context.Background(), "BTCUSDT", "zone-1")
	if err != nil || order.ClientOrderID != "zone-1" || order.Status != "CANCELED" || order.OrderID != 28 {
		t.Fatalf("order=%+v err=%v", order, err)
	}
	if got := f.requests(); len(got) != 1 || got[0].method != "DELETE" || !strings.HasPrefix(got[0].query, "symbol=BTCUSDT&origClientOrderId=zone-1&") {
		t.Fatalf("sent %+v", got)
	}

	for _, tc := range []struct {
		name    string
		status  int
		body    string
		notOpen bool
	}{
		{"-2011", 400, `{"code":-2011,"msg":"Unknown order sent."}`, true},
		{"500", 500, `{"code":-2011}`, false},
		{"-1007", 400, `{"code":-1007}`, false},
		{"another order", 200, strings.Replace(body, `"origClientOrderId":"zone-1"`, `"origClientOrderId":"zone-2"`, 1), false},
		{"unreadable", 200, "{", false},
	} {
		c, f := newFake(t, answer(tc.status, tc.body))
		order, err := c.Cancel(context.Background(), "BTCUSDT", "zone-1")
		if err == nil || errors.Is(err, ErrNotOpen) != tc.notOpen || errors.Is(err, ErrNotSent) ||
			order != (Order{}) || len(f.requests()) != 1 {
			t.Errorf("%s: order=%+v err=%v", tc.name, order, err)
		}
	}
}
