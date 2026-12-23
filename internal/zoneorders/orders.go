package zoneorders

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"math/big"
	"slices"
	"strings"
	"time"

	"github.com/mgh3326/fillwire/internal/binancespotdemo"
)

const (
	// absentAfter is how old a claim must be before it can be absent.
	absentAfter = 5 * time.Minute
	// A trade from absentLead before the claim to absentTail after it may be
	// the claim's.
	absentLead = time.Minute
	absentTail = 5 * time.Minute

	duplicateOrder = "Duplicate order sent."
)

// Place claims the request, writes the claim to disk and only then sends it,
// once. filters must be the symbol's, as binancespotdemo.Client.Place needs
// them.
//
// The returned order's state says what happened. The error is nil for a
// rejected, not sent or uncertain order; it is a gate or journal error, or the
// exchange's *binancespotdemo.Stop, after which the caller must stop calling.
func (m *Manager) Place(ctx context.Context, filters binancespotdemo.Filters, request Request) (Order, error) {
	id, err := m.claim(request)
	if err != nil {
		return Order{}, err
	}
	result, err := m.client.Place(ctx, filters, binancespotdemo.NewOrder{
		Symbol: request.Symbol, Side: request.Side, Price: request.Price.String(),
		Quantity: request.Quantity.String(), ClientOrderID: id,
	})
	return m.answer(id, result, err)
}

func (m *Manager) claim(r Request) (string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	attempt := m.book.attempts(r.Zone, r.Leg) + 1
	id := clientOrderID(r.Zone, r.Leg, attempt)
	// record runs the gates.
	return id, m.record(record{Kind: kindClaim, ClientOrderID: id, Zone: r.Zone, Leg: r.Leg, Attempt: attempt,
		Symbol: r.Symbol, Side: r.Side, Price: &r.Price, Quantity: &r.Quantity})
}

// answer writes what Place learned.
func (m *Manager) answer(id string, result binancespotdemo.PlaceResult, placeErr error) (Order, error) {
	line := record{Kind: string(StateUncertain), ClientOrderID: id}
	cause := cmp.Or(placeErr, result.Cause)
	switch {
	case errors.Is(placeErr, binancespotdemo.ErrNotSent):
		line.Kind = string(StateNotSent)
	case placeErr != nil:
	case result.Outcome == binancespotdemo.Accepted:
		line.Kind, line.OrderID, cause = string(StateAccepted), &result.Order.OrderID, nil
	case result.Outcome == binancespotdemo.Rejected && !duplicate(result.Cause):
		line.Kind = string(StateRejected)
	}
	if cause != nil {
		line.Reason = cause.Error()
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	err := m.record(line)
	var stop *binancespotdemo.Stop
	if errors.As(placeErr, &stop) {
		err = errors.Join(placeErr, err)
	}
	return m.book.byID[id].clone(), err
}

// duplicate is the one refusal that may mean an earlier order under this client
// order id exists.
func duplicate(cause error) bool {
	var api *binancespotdemo.APIError
	return errors.As(cause, &api) && strings.Contains(api.Message, duplicateOrder)
}

// Resolve asks the exchange about one uncertain order. It only reads. An order
// the exchange has becomes accepted, and then done when the Refresh rules say
// so. An order it does not have becomes absent only by the rule in the package
// comment; until then it stays uncertain, with a nil error.
func (m *Manager) Resolve(ctx context.Context, clientOrderID string) (Order, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	o, err := m.find(clientOrderID, StateUncertain)
	if err != nil {
		return Order{}, err
	}
	err = m.resolve(ctx, o)
	return o.clone(), err
}

func (m *Manager) resolve(ctx context.Context, o *Order) error {
	// The age is taken before the reads, so that neither read is older than it.
	old := m.now().Sub(o.ClaimedAt) >= absentAfter
	found, err := m.client.Lookup(ctx, o.Symbol, o.ClientOrderID)
	switch {
	case err == nil:
		if !sameOrder(o, found) {
			return ErrMismatch
		}
		if err := m.record(record{Kind: string(StateAccepted), ClientOrderID: o.ClientOrderID, OrderID: &found.OrderID}); err != nil {
			return err
		}
		return m.settle(ctx, o, found)
	case !errors.Is(err, binancespotdemo.ErrNotFound):
		return err
	case !old:
		return nil
	}
	page, err := m.client.TradesSince(ctx, o.Symbol, o.ClaimedAt.Add(-absentLead))
	if err != nil {
		return err
	}
	if !page.Complete || slices.ContainsFunc(page.Trades, func(t binancespotdemo.Trade) bool { return m.book.mayFill(o, t) }) {
		return nil
	}
	return m.record(record{Kind: string(StateAbsent), ClientOrderID: o.ClientOrderID})
}

// mayFill reports whether a trade may belong to the uncertain order o.
func (b *book) mayFill(o *Order, trade binancespotdemo.Trade) bool {
	buy := o.Side == binancespotdemo.Buy
	past := trade.Price.Cmp(o.Price) // positive above the limit
	if !buy {
		past = -past
	}
	if trade.IsBuyer != buy || past > 0 || trade.Quantity.Cmp(o.Quantity) > 0 ||
		trade.Time.Before(o.ClaimedAt.Add(-absentLead)) || trade.Time.After(o.ClaimedAt.Add(absentTail)) {
		return false
	}
	return !slices.ContainsFunc(b.orders, func(other *Order) bool {
		// Only an accepted or done order has an exchange order id.
		return other != o && other.Symbol == o.Symbol && (other.State == StateAccepted || other.State == StateDone) &&
			other.ExchangeOrderID == trade.OrderID
	})
}

// Refresh reads one accepted order and writes the fills the exchange proves. It
// makes the order done when its status is final and its fills add up.
func (m *Manager) Refresh(ctx context.Context, clientOrderID string) (Order, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	o, err := m.find(clientOrderID, StateAccepted)
	if err != nil {
		return Order{}, err
	}
	err = m.refresh(ctx, o)
	return o.clone(), err
}

// Cancel cancels one accepted order and then applies the Refresh rules. An
// order that was not open is not an error: the rules say what happened to it.
// After any other error from the cancel, call Refresh.
func (m *Manager) Cancel(ctx context.Context, clientOrderID string) (Order, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	o, err := m.find(clientOrderID, StateAccepted)
	if err != nil {
		return Order{}, err
	}
	if _, err := m.client.Cancel(ctx, o.Symbol, o.ClientOrderID); err != nil && !errors.Is(err, binancespotdemo.ErrNotOpen) {
		return o.clone(), err
	}
	err = m.refresh(ctx, o)
	return o.clone(), err
}

// find returns the order an operation works on. The caller holds mu.
func (m *Manager) find(clientOrderID string, state State) (*Order, error) {
	if m.journal.failed != nil {
		return nil, m.journal.failed
	}
	o := m.book.byID[clientOrderID]
	switch {
	case o == nil:
		return nil, ErrUnknownOrder
	case o.State != state:
		return nil, fmt.Errorf("%w: it is %s, not %s", ErrWrongState, o.State, state)
	}
	return o, nil
}

func (m *Manager) refresh(ctx context.Context, o *Order) error {
	found, err := m.client.Lookup(ctx, o.Symbol, o.ClientOrderID)
	if err != nil {
		return err
	}
	return m.settle(ctx, o, found)
}

func sameOrder(o *Order, found binancespotdemo.Order) bool {
	return found.Symbol == o.Symbol && found.Side == o.Side && found.Price == o.Price && found.Quantity == o.Quantity
}

// settle applies the Refresh rules to what the exchange says about an accepted
// order.
func (m *Manager) settle(ctx context.Context, o *Order, found binancespotdemo.Order) error {
	if !sameOrder(o, found) || found.OrderID != o.ExchangeOrderID {
		return ErrMismatch
	}
	final, known := finalStatus[found.Status]
	if !known {
		return fmt.Errorf("%w: %q", ErrUnknownStatus, found.Status)
	}
	switch found.Executed.Rat().Cmp(o.filled()) {
	case -1:
		return ErrExecutedBehind
	case 1:
		if err := m.prove(ctx, o, found.Executed); err != nil {
			return err
		}
	}
	if !final {
		return nil
	}
	return m.record(record{Kind: string(StateDone), ClientOrderID: o.ClientOrderID, Status: found.Status, Executed: &found.Executed})
}

// prove writes the order's new fills, and only when a complete page of its
// trades adds up exactly to the executed quantity.
func (m *Manager) prove(ctx context.Context, o *Order, executed binancespotdemo.Decimal) error {
	page, err := m.client.TradesByOrder(ctx, o.Symbol, o.ExchangeOrderID)
	if err != nil {
		return err
	}
	if !page.Complete {
		return fmt.Errorf("%w: the trade page is not complete", ErrUnprovenFills)
	}
	// onPage sums the page, and journaled the journal with the new fills.
	onPage, journaled := new(big.Rat), o.filled()
	var fills []Fill
	for _, t := range page.Trades {
		if t.Symbol != o.Symbol || t.OrderID != o.ExchangeOrderID || t.IsBuyer != (o.Side == binancespotdemo.Buy) {
			return fmt.Errorf("%w: trade %d is not this order's", ErrUnprovenFills, t.ID)
		}
		onPage.Add(onPage, t.Quantity.Rat())
		if o.hasTrade(t.ID) {
			continue
		}
		journaled.Add(journaled, t.Quantity.Rat())
		fills = append(fills, Fill{TradeID: t.ID, Price: t.Price, Quantity: t.Quantity, QuoteQuantity: t.QuoteQuantity,
			Commission: t.Commission, CommissionAsset: t.CommissionAsset, Time: t.Time.UTC(), IsMaker: t.IsMaker})
	}
	if want := executed.Rat(); onPage.Cmp(want) != 0 || journaled.Cmp(want) != 0 {
		return ErrUnprovenFills
	}
	slices.SortFunc(fills, func(a, b Fill) int { return cmp.Compare(a.TradeID, b.TradeID) })
	// record refuses a repeated or incomplete trade.
	return m.record(record{Kind: kindFills, ClientOrderID: o.ClientOrderID, Trades: fills})
}
