package zoneorders

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/mgh3326/fillwire/internal/binancespotdemo"
)

var start = time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)

type testClock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *testClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *testClock) advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

var errUnexpected = errors.New("unexpected call")

// fake is the exchange. A method without a function fails.
type fake struct {
	mu    sync.Mutex
	calls []string

	place   func(binancespotdemo.NewOrder) (binancespotdemo.PlaceResult, error)
	lookup  func(symbol, id string) (binancespotdemo.Order, error)
	cancel  func(symbol, id string) (binancespotdemo.Order, error)
	byOrder func(symbol string, orderID int64) (binancespotdemo.TradePage, error)
	since   func(symbol string, from time.Time) (binancespotdemo.TradePage, error)
}

func (f *fake) called(name string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, name)
}

// seen returns the calls since the last seen.
func (f *fake) seen() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	calls := f.calls
	f.calls = nil
	return calls
}

func (f *fake) count(name string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	n := 0
	for _, call := range f.calls {
		if call == name {
			n++
		}
	}
	return n
}

func (f *fake) Place(_ context.Context, _ binancespotdemo.Filters, order binancespotdemo.NewOrder) (binancespotdemo.PlaceResult, error) {
	f.called("Place")
	if f.place == nil {
		return binancespotdemo.PlaceResult{}, errUnexpected
	}
	return f.place(order)
}

func (f *fake) Lookup(_ context.Context, symbol, id string) (binancespotdemo.Order, error) {
	f.called("Lookup")
	if f.lookup == nil {
		return binancespotdemo.Order{}, errUnexpected
	}
	return f.lookup(symbol, id)
}

func (f *fake) Cancel(_ context.Context, symbol, id string) (binancespotdemo.Order, error) {
	f.called("Cancel")
	if f.cancel == nil {
		return binancespotdemo.Order{}, errUnexpected
	}
	return f.cancel(symbol, id)
}

func (f *fake) TradesByOrder(_ context.Context, symbol string, orderID int64) (binancespotdemo.TradePage, error) {
	f.called("TradesByOrder")
	if f.byOrder == nil {
		return binancespotdemo.TradePage{}, errUnexpected
	}
	return f.byOrder(symbol, orderID)
}

func (f *fake) TradesSince(_ context.Context, symbol string, from time.Time) (binancespotdemo.TradePage, error) {
	f.called("TradesSince")
	if f.since == nil {
		return binancespotdemo.TradePage{}, errUnexpected
	}
	return f.since(symbol, from)
}

func dec(t *testing.T, s string) binancespotdemo.Decimal {
	t.Helper()
	d, err := binancespotdemo.ParseDecimal(s)
	if err != nil {
		t.Fatalf("decimal %q: %v", s, err)
	}
	return d
}

// accepts answers every place as accepted with the next exchange order id.
func accepts(next *int64) func(binancespotdemo.NewOrder) (binancespotdemo.PlaceResult, error) {
	var mu sync.Mutex
	return func(binancespotdemo.NewOrder) (binancespotdemo.PlaceResult, error) {
		mu.Lock()
		defer mu.Unlock()
		*next++
		return binancespotdemo.PlaceResult{Outcome: binancespotdemo.Accepted,
			Order: binancespotdemo.Order{OrderID: *next}}, nil
	}
}

func openManager(t *testing.T, dir string, client Client, clock *testClock) *Manager {
	t.Helper()
	m, err := Open(dir, client, clock.Now)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() {
		_ = m.Close()
		// Every journal a test leaves behind opens again.
		again, err := Open(dir, client, clock.Now)
		if err != nil {
			t.Errorf("open the journal again: %v", err)
			return
		}
		_ = again.Close()
	})
	return m
}

func journalPath(dir string) string { return filepath.Join(dir, fileName) }

func readFile(t *testing.T, dir string) []byte {
	t.Helper()
	data, err := os.ReadFile(journalPath(dir))
	if err != nil {
		t.Fatal(err)
	}
	return data
}

// readLines decodes every line and checks the numbering.
func readLines(t *testing.T, dir string) []record {
	t.Helper()
	var records []record
	for _, line := range bytes.SplitAfter(readFile(t, dir), []byte{'\n'}) {
		if len(line) == 0 {
			break
		}
		r, err := decodeLine(line)
		if err != nil || line[len(line)-1] != '\n' {
			t.Fatalf("line %q: %v", line, err)
		}
		records = append(records, r)
		if r.Seq != int64(len(records)) {
			t.Fatalf("line %d has seq %d", len(records), r.Seq)
		}
	}
	return records
}

func kinds(t *testing.T, dir string) []string {
	t.Helper()
	var out []string
	for _, r := range readLines(t, dir) {
		out = append(out, r.Kind)
	}
	return out
}

func wantKinds(t *testing.T, dir string, want ...string) {
	t.Helper()
	if got := kinds(t, dir); !slices.Equal(got, want) {
		t.Fatalf("journal kinds %v, want %v", got, want)
	}
}

// lines builds a journal file, numbering the records and stamping start on
// those without a time.
func lines(t *testing.T, records ...record) []byte {
	t.Helper()
	var data []byte
	for i, r := range records {
		r.Seq = int64(i + 1)
		if r.At.IsZero() {
			r.At = start
		}
		line, err := encodeLine(r)
		if err != nil {
			t.Fatal(err)
		}
		data = append(data, line...)
	}
	return data
}

func writeJournal(t *testing.T, data []byte) string {
	t.Helper()
	dir := t.TempDir()
	if err := os.WriteFile(journalPath(dir), data, 0o600); err != nil {
		t.Fatal(err)
	}
	return dir
}

func claimLine(t *testing.T, zone string, leg Leg, attempt int, quantity string) record {
	t.Helper()
	side := binancespotdemo.Buy
	if leg == Exit {
		side = binancespotdemo.Sell
	}
	price, q := dec(t, "100"), dec(t, quantity)
	return record{Kind: kindClaim, ClientOrderID: clientOrderID(zone, leg, attempt), Zone: zone, Leg: leg,
		Attempt: attempt, Symbol: "BTCUSDT", Side: side, Price: &price, Quantity: &q}
}

func orderLine(state State, id string) record { return record{Kind: string(state), ClientOrderID: id} }

func acceptedLine(id string, orderID int64) record {
	return record{Kind: string(StateAccepted), ClientOrderID: id, OrderID: &orderID}
}

func fillsLine(t *testing.T, id string, trades ...Fill) record {
	t.Helper()
	return record{Kind: kindFills, ClientOrderID: id, Trades: trades}
}

func fill(t *testing.T, id int64, quantity, commission, asset string) Fill {
	t.Helper()
	return Fill{TradeID: id, Price: dec(t, "100"), Quantity: dec(t, quantity), QuoteQuantity: dec(t, "1"),
		Commission: dec(t, commission), CommissionAsset: asset, Time: start}
}

func doneLine(t *testing.T, id, status, executed string) record {
	t.Helper()
	q := dec(t, executed)
	return record{Kind: string(StateDone), ClientOrderID: id, Status: status, Executed: &q}
}
