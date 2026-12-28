package zonedemo

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math/big"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/mgh3326/fillwire/internal/binancespotdemo"
	"github.com/mgh3326/fillwire/internal/zoneorders"
)

// t0 is the confirmed_at of the fixture zones; a test starts five minutes
// later.
var t0 = time.Date(2027, 3, 1, 12, 0, 0, 0, time.UTC)

const (
	solZone = "SOLUSDT/2027-03-01T11:00:00Z"
	btcZone = "BTCUSDT/2027-03-01T11:00:00Z"
	ethZone = "ETHUSDT/2027-03-01T11:00:00Z"
)

type testClock struct{ now time.Time }

func (c *testClock) Now() time.Time { return c.now }

func dec(s string) binancespotdemo.Decimal {
	d, err := binancespotdemo.ParseDecimal(s)
	if err != nil {
		panic(err)
	}
	return d
}

func ratDec(v *big.Rat) binancespotdemo.Decimal {
	places, _ := v.FloatPrec()
	return dec(v.FloatString(places))
}

// fakeExchange is Spot Demo. A buy fills only when a test says so; a sale
// priced at or under the bid fills at once at the bid. A buy pays 0.1 % of its
// quantity in the base asset and a sale 0.1 % of its value in USDT.
type fakeExchange struct {
	clock  *testClock
	bids   map[string]string // by symbol; the ask is 0.01 above
	status map[string]string // of a symbol's filters; TRADING without one

	calls  []string // "method symbol", every call
	sent   []string // the client order id of every order sent
	orders []*binancespotdemo.Order
	trades []binancespotdemo.Trade
	nextID int64
	uid    int64
	free   string // USDT

	fail     func(method, symbol string) error // nil answers
	lost     bool                              // the next order is taken, and its answer is lost
	rest     bool                              // a sale stays open
	onQuote  func()
	rejected map[string]bool // symbols whose orders are refused
	// unreadable is the client order id of an order whose every read fails,
	// after it took slow.
	unreadable string
	slow       time.Duration
}

func newFake(clock *testClock) *fakeExchange {
	return &fakeExchange{clock: clock, free: "100000", uid: 901234567890123, bids: map[string]string{}, status: map[string]string{}, rejected: map[string]bool{}}
}

func (f *fakeExchange) called(method, symbol string) error {
	f.calls = append(f.calls, method+" "+symbol)
	if f.fail != nil {
		return f.fail(method, symbol)
	}
	return nil
}

// count is how many calls start with prefix.
func (f *fakeExchange) count(prefix string) int {
	n := 0
	for _, call := range f.calls {
		if strings.HasPrefix(call, prefix) {
			n++
		}
	}
	return n
}

func (f *fakeExchange) filters(symbol string) binancespotdemo.Filters {
	status := f.status[symbol]
	if status == "" {
		status = "TRADING"
	}
	return binancespotdemo.Filters{Symbol: symbol, Status: status,
		MinPrice: dec("0.01"), MaxPrice: dec("100000"), TickSize: dec("0.01"),
		MinQuantity: dec("0.001"), MaxQuantity: dec("90000"), StepSize: dec("0.001"),
		MinNotional: dec("5"), MaxNotional: dec("9000000")}
}

func (f *fakeExchange) Account(context.Context) (map[string]binancespotdemo.Balance, error) {
	if err := f.called("Account", ""); err != nil {
		return nil, err
	}
	return map[string]binancespotdemo.Balance{"USDT": {Free: dec(f.free)}}, nil
}

func (f *fakeExchange) UID(context.Context) (int64, error) {
	return f.uid, f.called("UID", "")
}

func (f *fakeExchange) Filters(_ context.Context, symbol string) (binancespotdemo.Filters, error) {
	if err := f.called("Filters", symbol); err != nil {
		return binancespotdemo.Filters{}, err
	}
	return f.filters(symbol), nil
}

func (f *fakeExchange) BookTicker(_ context.Context, symbol string) (binancespotdemo.BookTicker, error) {
	if err := f.called("BookTicker", symbol); err != nil {
		return binancespotdemo.BookTicker{}, err
	}
	if f.onQuote != nil {
		f.onQuote()
	}
	bid, ok := f.bids[symbol]
	if !ok {
		bid = "106"
	}
	return binancespotdemo.BookTicker{Symbol: symbol, BidPrice: dec(bid), BidQuantity: dec("1"),
		AskPrice: ratDec(new(big.Rat).Add(dec(bid).Rat(), big.NewRat(1, 100))), AskQuantity: dec("1")}, nil
}

func (f *fakeExchange) Place(_ context.Context, filters binancespotdemo.Filters, n binancespotdemo.NewOrder) (binancespotdemo.PlaceResult, error) {
	err := f.called("Place", n.Symbol)
	var stop *binancespotdemo.Stop
	switch {
	case errors.As(err, &stop):
		return binancespotdemo.PlaceResult{Cause: stop}, stop
	case errors.Is(err, binancespotdemo.ErrNotSent):
		return binancespotdemo.PlaceResult{}, err
	}
	f.sent = append(f.sent, n.ClientOrderID)
	if err != nil {
		return binancespotdemo.PlaceResult{Cause: err}, nil
	}
	if f.rejected[n.Symbol] {
		return binancespotdemo.PlaceResult{Outcome: binancespotdemo.Rejected,
			Cause: &binancespotdemo.APIError{Status: 400, Code: -2010, Message: "no"}}, nil
	}
	// The real client refuses an order off the filters.
	price, quantity := dec(n.Price), dec(n.Quantity)
	if p, q, err := filters.Fit(price, quantity); err != nil || p != price || q != quantity || filters.Symbol != n.Symbol {
		return binancespotdemo.PlaceResult{}, fmt.Errorf("%w: off the filters: %s %s %v", binancespotdemo.ErrNotSent, price, quantity, err)
	}
	f.nextID++
	o := &binancespotdemo.Order{Symbol: n.Symbol, OrderID: f.nextID, ClientOrderID: n.ClientOrderID, Side: n.Side,
		Type: "LIMIT", TimeInForce: "GTC", Status: "NEW", Price: price, Quantity: quantity}
	f.orders = append(f.orders, o)
	bid := f.bids[n.Symbol]
	if n.Side == binancespotdemo.Sell && !f.rest && bid != "" && price.Cmp(dec(bid)) <= 0 {
		f.fill(o, dec(bid), quantity)
	}
	if f.lost {
		f.lost = false
		return binancespotdemo.PlaceResult{Cause: errors.New("connection reset")}, nil
	}
	return binancespotdemo.PlaceResult{Outcome: binancespotdemo.Accepted, Order: *o}, nil
}

// fill trades quantity of an order at price.
func (f *fakeExchange) fill(o *binancespotdemo.Order, price, quantity binancespotdemo.Decimal) {
	buy := o.Side == binancespotdemo.Buy
	commission, asset := new(big.Rat).Mul(quantity.Rat(), big.NewRat(1, 1000)), strings.TrimSuffix(o.Symbol, "USDT")
	quote := new(big.Rat).Mul(price.Rat(), quantity.Rat())
	if !buy {
		commission, asset = new(big.Rat).Mul(quote, big.NewRat(1, 1000)), "USDT"
	}
	f.trades = append(f.trades, binancespotdemo.Trade{Symbol: o.Symbol, ID: int64(len(f.trades) + 1), OrderID: o.OrderID,
		Price: price, Quantity: quantity, QuoteQuantity: ratDec(quote), Commission: ratDec(commission), CommissionAsset: asset,
		Time: f.clock.now, IsBuyer: buy})
	o.Executed = ratDec(new(big.Rat).Add(o.Executed.Rat(), quantity.Rat()))
	o.Status = "PARTIALLY_FILLED"
	if o.Executed == o.Quantity {
		o.Status = "FILLED"
	}
}

func (f *fakeExchange) find(id string) *binancespotdemo.Order {
	for _, o := range f.orders {
		if o.ClientOrderID == id {
			return o
		}
	}
	return nil
}

func (f *fakeExchange) Lookup(_ context.Context, symbol, id string) (binancespotdemo.Order, error) {
	if err := f.called("Lookup", symbol); err != nil {
		return binancespotdemo.Order{}, err
	}
	if id == f.unreadable {
		f.clock.now = f.clock.now.Add(f.slow)
		return binancespotdemo.Order{}, errors.New("connection reset")
	}
	if o := f.find(id); o != nil {
		return *o, nil
	}
	return binancespotdemo.Order{}, binancespotdemo.ErrNotFound
}

func (f *fakeExchange) Cancel(_ context.Context, symbol, id string) (binancespotdemo.Order, error) {
	if err := f.called("Cancel", symbol); err != nil {
		return binancespotdemo.Order{}, err
	}
	o := f.find(id)
	if o == nil || (o.Status != "NEW" && o.Status != "PARTIALLY_FILLED") {
		return binancespotdemo.Order{}, binancespotdemo.ErrNotOpen
	}
	o.Status = "CANCELED"
	return *o, nil
}

func (f *fakeExchange) TradesByOrder(_ context.Context, symbol string, orderID int64) (binancespotdemo.TradePage, error) {
	if err := f.called("TradesByOrder", symbol); err != nil {
		return binancespotdemo.TradePage{}, err
	}
	page := binancespotdemo.TradePage{Complete: true}
	for _, t := range f.trades {
		if t.OrderID == orderID {
			page.Trades = append(page.Trades, t)
		}
	}
	return page, nil
}

func (f *fakeExchange) TradesSince(_ context.Context, symbol string, from time.Time) (binancespotdemo.TradePage, error) {
	if err := f.called("TradesSince", symbol); err != nil {
		return binancespotdemo.TradePage{}, err
	}
	page := binancespotdemo.TradePage{Complete: true}
	for _, t := range f.trades {
		if t.Symbol == symbol && !t.Time.Before(from) {
			page.Trades = append(page.Trades, t)
		}
	}
	return page, nil
}

// fields is a JSON object of a signal file.
type fields map[string]any

// zone is the fixture zone: buys at 105, 103 and 101 (4.878, 4.878 and 9.756),
// a stop at 100.45 and t1 110. change replaces fields; nil removes one.
func zone(change ...fields) fields {
	out := fields{"formed_open": t0.Add(-time.Hour), "confirmed_at": t0, "expires_at": t0.Add(48 * time.Hour),
		"top": "105", "mid": "103", "bottom": "101", "stop": "100.45", "t1": "110", "eligible": true, "state": "waiting",
		"ignored": []int{1}}
	for _, c := range change {
		for key, value := range c {
			if value == nil {
				delete(out, key)
			} else {
				out[key] = value
			}
		}
	}
	return out
}

func symbol(name string, zones ...fields) fields {
	return fields{"symbol": name, "open": zones, "skipped": nil, "error": nil}
}

func signalText(t *testing.T, asOf time.Time, change fields, symbols ...fields) []byte {
	t.Helper()
	report := fields{"rule": "zone-fvg-1h-long-v1", "as_of": asOf, "dry_run": false, "symbols": symbols}
	for key, value := range change {
		report[key] = value
	}
	data, err := json.Marshal(report)
	if err != nil {
		t.Fatal(err)
	}
	return data
}

// bench is a runner on a temporary state directory with a fake exchange and
// clock.
type bench struct {
	t      *testing.T
	state  string
	signal string
	clock  *testClock
	ex     *fakeExchange
	out    bytes.Buffer
	runner *Runner
}

func newBench(t *testing.T) *bench {
	t.Helper()
	clock := &testClock{now: t0.Add(5 * time.Minute)}
	b := &bench{t: t, state: t.TempDir(), signal: filepath.Join(t.TempDir(), "signal.json"), clock: clock, ex: newFake(clock)}
	t.Cleanup(func() {
		if b.runner != nil {
			_ = b.runner.Close()
		}
	})
	return b
}

func (b *bench) options() Options {
	return Options{Signal: b.signal, State: b.state, Out: &b.out, Now: b.clock.Now}
}

func (b *bench) start() *bench {
	b.t.Helper()
	runner, err := Open(context.Background(), b.options(), b.ex)
	if err != nil {
		b.t.Fatalf("Open: %v", err)
	}
	b.runner = runner
	return b
}

// restart closes the journal and opens it again: nothing but the journal and
// the signal file is left.
func (b *bench) restart() {
	b.t.Helper()
	if err := b.runner.Close(); err != nil {
		b.t.Fatal(err)
	}
	b.start()
}

// onLog calls do when the runner writes a log line holding text.
func (b *bench) onLog(text string, do func()) {
	b.runner.log = slog.New(slog.NewJSONHandler(writerFunc(func(line []byte) (int, error) {
		if bytes.Contains(line, []byte(text)) {
			do()
		}
		return b.out.Write(line)
	}), nil))
}

type writerFunc func([]byte) (int, error)

func (f writerFunc) Write(line []byte) (int, error) { return f(line) }

// admittedWithoutOrders starts a bench and stops it right after the SOL zone's
// admitted note, before any order of it.
func admittedWithoutOrders(t *testing.T) *bench {
	t.Helper()
	b := newBench(t)
	b.publish(t0, symbol("SOLUSDT", zone()))
	b.start()
	ctx, stop := context.WithCancel(context.Background())
	defer stop()
	b.onLog(`"msg":"admitted"`, stop)
	b.clock.now = b.clock.now.Add(passEvery)
	if err := b.runner.Pass(ctx); err != nil {
		t.Fatal(err)
	}
	b.wantNote(solZone, noteAdmitted, true)
	b.onceEach(0)
	b.restart()
	return b
}

// publish writes the signal file with a report of this as_of.
func (b *bench) publish(asOf time.Time, symbols ...fields) {
	b.t.Helper()
	b.write(signalText(b.t, asOf, nil, symbols...))
}

func (b *bench) write(data []byte) {
	b.t.Helper()
	if err := os.WriteFile(b.signal, data, 0o600); err != nil {
		b.t.Fatal(err)
	}
}

// pass is one round, five seconds after the last.
func (b *bench) pass() {
	b.t.Helper()
	b.clock.now = b.clock.now.Add(passEvery)
	if err := b.runner.Pass(context.Background()); err != nil {
		b.t.Fatalf("Pass: %v\n%s", err, b.out.String())
	}
}

func (b *bench) passes(n int) {
	b.t.Helper()
	for range n {
		b.pass()
	}
}

func (b *bench) order(zone string, leg zoneorders.Leg) zoneorders.Order {
	b.t.Helper()
	var found []zoneorders.Order
	for _, o := range b.runner.manager.Orders() {
		if o.Zone == zone && o.Leg == leg {
			found = append(found, o)
		}
	}
	if len(found) == 0 {
		b.t.Fatalf("no %s order of %s: %v", leg, zone, b.orders(zone))
	}
	return found[len(found)-1]
}

// fillBuy fills an open buy whole at its price.
func (b *bench) fillBuy(zone string, leg zoneorders.Leg) {
	b.t.Helper()
	o := b.ex.find(b.order(zone, leg).ClientOrderID)
	if o == nil || o.Status != "NEW" {
		b.t.Fatalf("%s of %s is not open at the exchange", leg, zone)
	}
	b.ex.fill(o, o.Price, o.Quantity)
}

// orders describes the zone's orders, one string each, in claim order.
func (b *bench) orders(zone string) []string {
	var out []string
	for _, o := range b.runner.manager.Orders() {
		if o.Zone == zone {
			out = append(out, fmt.Sprintf("%s %s@%s %s", o.Leg, o.Quantity, o.Price, o.State))
		}
	}
	return out
}

func (b *bench) wantOrders(zone string, want ...string) {
	b.t.Helper()
	if got := b.orders(zone); !slices.Equal(got, want) {
		b.t.Fatalf("orders of %s\n got %q\nwant %q\n%s", zone, got, want, b.out.String())
	}
}

// onceEach checks that no client order id was sent twice.
func (b *bench) onceEach(want int) {
	b.t.Helper()
	sent := slices.Clone(b.ex.sent)
	slices.Sort(sent)
	if len(sent) != want || len(slices.Compact(sent)) != want {
		b.t.Fatalf("sent %v, want %d different orders", b.ex.sent, want)
	}
}

func (b *bench) note(zone, key string) (string, bool) {
	content, ok := b.runner.manager.ReadNote(zone, key)
	return string(content), ok
}

func (b *bench) wantNote(zone, key string, want bool) {
	b.t.Helper()
	if content, ok := b.note(zone, key); ok != want {
		b.t.Fatalf("note %s of %s: present %v (%s), want %v\n%s", key, zone, ok, content, want, b.out.String())
	}
}

// logged returns the decoded lines of stdout with this msg.
func (b *bench) logged(msg string) []fields {
	b.t.Helper()
	var out []fields
	for _, line := range strings.Split(strings.TrimSpace(b.out.String()), "\n") {
		if line == "" {
			continue
		}
		var decoded fields
		if err := json.Unmarshal([]byte(line), &decoded); err != nil {
			b.t.Fatalf("stdout line %q is not JSON: %v", line, err)
		}
		if decoded["msg"] == msg {
			out = append(out, decoded)
		}
	}
	return out
}

// results reads results.json.
func (b *bench) results() fields {
	b.t.Helper()
	data, err := os.ReadFile(filepath.Join(b.state, resultsFile))
	if err != nil {
		b.t.Fatal(err)
	}
	var out fields
	if err := json.Unmarshal(data, &out); err != nil {
		b.t.Fatalf("results: %v\n%s", err, data)
	}
	return out
}

// result is one zone of results.json.
func (b *bench) result(name string) fields {
	b.t.Helper()
	for _, z := range b.results()["zones"].([]any) {
		if z := z.(map[string]any); z["name"] == name {
			return z
		}
	}
	b.t.Fatalf("no result of %s", name)
	return nil
}

func wantFields(t *testing.T, got map[string]any, want fields) {
	t.Helper()
	for key, value := range want {
		g, present := got[key]
		a, _ := json.Marshal(g)
		w, _ := json.Marshal(value)
		if !present || !bytes.Equal(a, w) {
			t.Errorf("%s = %s (present %v), want %s", key, a, present, w)
		}
	}
}

// entered starts a bench with the SOL zone admitted and its three buys open.
func entered(t *testing.T) *bench {
	t.Helper()
	b := newBench(t)
	b.publish(t0, symbol("SOLUSDT", zone()))
	b.start().pass()
	b.wantOrders(solZone,
		"entry1 4.878@105 accepted", "entry2 4.878@103 accepted", "entry3 9.756@101 accepted")
	return b
}
