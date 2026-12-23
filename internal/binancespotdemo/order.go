package binancespotdemo

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
)

// Side is BUY or SELL.
type Side string

// The two sides.
const (
	Buy  Side = "BUY"
	Sell Side = "SELL"
)

// NewOrder is a LIMIT GTC spot order; nothing else can be expressed. Price and
// Quantity are plain decimals. The caller chooses ClientOrderID, once per order.
type NewOrder struct {
	Symbol        string
	Side          Side
	Price         string
	Quantity      string
	ClientOrderID string // ^[A-Za-z0-9_-]{1,36}$
}

// Order is the exchange's view of an order.
type Order struct {
	Symbol        string
	OrderID       int64
	ClientOrderID string
	Side          Side
	Type          string
	TimeInForce   string
	Status        string
	Price         Decimal
	Quantity      Decimal
	Executed      Decimal
	// CumulativeQuote is meaningful only when CumulativeQuoteKnown: the
	// exchange answers a negative number for some old orders.
	CumulativeQuote      Decimal
	CumulativeQuoteKnown bool
}

// Outcome is what a place call learned. The zero value is Uncertain.
type Outcome int

// The three outcomes of Place.
const (
	Uncertain Outcome = iota
	Accepted
	Rejected
)

func (o Outcome) String() string {
	switch o {
	case Accepted:
		return "Accepted"
	case Rejected:
		return "Rejected"
	}
	return "Uncertain"
}

// PlaceResult is the answer to Place.
type PlaceResult struct {
	Outcome Outcome
	Order   Order // set when Accepted
	Cause   error // why, when Rejected (an *APIError) or Uncertain
}

var (
	// ErrNotFound is the exchange's code -2013 on a lookup. It does not prove
	// that an uncertain order was never accepted: read the trades too.
	ErrNotFound = errors.New("binance spot demo: order not found")
	// ErrNotOpen is the exchange's code -2011 on a cancel: nothing was canceled.
	ErrNotOpen = errors.New("binance spot demo: order is not open")
)

const (
	codeUnexpectedResponse = -1006
	codeTimeout            = -1007
	codeCancelRejected     = -2011
	codeNoSuchOrder        = -2013
)

type wireOrder struct {
	Symbol          string          `json:"symbol"`
	OrderID         *int64          `json:"orderId"`
	ClientOrderID   string          `json:"clientOrderId"`
	OrigClientID    string          `json:"origClientOrderId"`
	Side            Side            `json:"side"`
	Type            string          `json:"type"`
	TimeInForce     string          `json:"timeInForce"`
	Status          string          `json:"status"`
	Price           *Decimal        `json:"price"`
	OrigQty         *Decimal        `json:"origQty"`
	ExecutedQty     *Decimal        `json:"executedQty"`
	CumulativeQuote json.RawMessage `json:"cummulativeQuoteQty"`
}

// identified reports the fields every order answer must carry.
func (w wireOrder) identified() bool {
	return w.Symbol != "" && w.OrderID != nil && *w.OrderID >= 0 && w.Price != nil && w.OrigQty != nil &&
		(w.Side == Buy || w.Side == Sell) && w.Type != ""
}

func (w wireOrder) order(clientOrderID string) (Order, bool) {
	out := Order{
		Symbol: w.Symbol, OrderID: *w.OrderID, ClientOrderID: clientOrderID,
		Side: w.Side, Type: w.Type, TimeInForce: w.TimeInForce, Status: w.Status,
		Price: *w.Price, Quantity: *w.OrigQty,
	}
	if w.ExecutedQty != nil {
		out.Executed = *w.ExecutedQty
	}
	if len(w.CumulativeQuote) > 0 && !strings.HasPrefix(string(w.CumulativeQuote), `"-`) {
		if err := out.CumulativeQuote.UnmarshalJSON(w.CumulativeQuote); err != nil {
			return Order{}, false
		}
		out.CumulativeQuoteKnown = true
	}
	return out, true
}

// complete is order for a read, which must also say how far the order got.
func (w wireOrder) complete(clientOrderID string) (Order, bool) {
	if !w.identified() || w.Status == "" || w.ExecutedQty == nil || clientOrderID == "" {
		return Order{}, false
	}
	return w.order(clientOrderID)
}

// Place sends one new order. The error is an ErrNotSent, with nothing sent, or
// a *Stop, with an Uncertain result. Otherwise the outcome says what happened;
// see the package comment. filters must be the order symbol's, from Filters.
func (c *Client) Place(ctx context.Context, filters Filters, order NewOrder) (PlaceResult, error) {
	price, quantity, q, err := newOrderQuery(filters, order)
	if err != nil {
		return PlaceResult{}, err
	}
	r, err := c.call(ctx, newOrderEndpoint, q)
	if err != nil {
		if errors.Is(err, ErrNotSent) {
			return PlaceResult{}, err
		}
		return PlaceResult{Cause: err}, nil
	}
	if err := c.refusal(r); err != nil {
		var stop *Stop
		if errors.As(err, &stop) {
			return PlaceResult{Cause: stop}, stop
		}
		var api *APIError
		if errors.As(err, &api) && api.Status >= 400 && api.Status < 500 && api.Status != 408 &&
			api.Code < 0 && api.Code != codeUnexpectedResponse && api.Code != codeTimeout {
			return PlaceResult{Outcome: Rejected, Cause: api}, nil
		}
		return PlaceResult{Cause: err}, nil
	}
	uncertain := func(what string) (PlaceResult, error) {
		return PlaceResult{Cause: malformed(newOrderEndpoint, what)}, nil
	}
	var w wireOrder
	if json.Unmarshal(r.body, &w) != nil {
		return uncertain("unreadable order")
	}
	if !w.identified() || w.Symbol != order.Symbol || w.Side != order.Side || w.Type != "LIMIT" ||
		*w.Price != price || *w.OrigQty != quantity || w.ClientOrderID != order.ClientOrderID {
		return uncertain("answer does not match the request")
	}
	accepted, ok := w.order(order.ClientOrderID)
	if !ok {
		return uncertain("unreadable order")
	}
	return PlaceResult{Outcome: Accepted, Order: accepted}, nil
}

// newOrderQuery refuses, before anything is sent, bad input and an order that
// Filters.check refuses: symbol status, tick, step, and the price, quantity and
// notional bounds. The exchange's other filters are not checked.
func newOrderQuery(filters Filters, order NewOrder) (price, quantity Decimal, q query, err error) {
	refuse := func(what string) (Decimal, Decimal, query, error) {
		return Decimal{}, Decimal{}, nil, fmt.Errorf("%w: %s", ErrNotSent, what)
	}
	q, err = symbolQuery(order.Symbol)
	switch {
	case err != nil:
		return Decimal{}, Decimal{}, nil, err
	case order.Side != Buy && order.Side != Sell:
		return refuse("side is not BUY or SELL")
	case !clientOrderIDPattern.MatchString(order.ClientOrderID):
		return refuse("invalid client order id")
	case filters.Symbol != order.Symbol:
		return refuse("filters are for another symbol")
	}
	if price, err = ParseDecimal(order.Price); err != nil || price.Sign() == 0 {
		return refuse("price is not a positive decimal")
	}
	if quantity, err = ParseDecimal(order.Quantity); err != nil || quantity.Sign() == 0 {
		return refuse("quantity is not a positive decimal")
	}
	if err := filters.check(price, quantity); err != nil {
		return Decimal{}, Decimal{}, nil, fmt.Errorf("%w: %w", ErrNotSent, err)
	}
	q.add("side", string(order.Side))
	q.add("type", "LIMIT")
	q.add("timeInForce", "GTC")
	q.add("quantity", quantity.String())
	q.add("price", price.String())
	q.add("newClientOrderId", order.ClientOrderID)
	q.add("newOrderRespType", "RESULT")
	return price, quantity, q, nil
}

func clientOrderQuery(symbol, clientOrderID string) (query, error) {
	q, err := symbolQuery(symbol)
	if err != nil {
		return nil, err
	}
	if !clientOrderIDPattern.MatchString(clientOrderID) {
		return nil, fmt.Errorf("%w: invalid client order id", ErrNotSent)
	}
	q.add("origClientOrderId", clientOrderID)
	return q, nil
}

// exchangeCode turns HTTP 400 with the given code into meaning.
func exchangeCode(err error, code int64, meaning error) error {
	var api *APIError
	if errors.As(err, &api) && api.Status == 400 && api.Code == code {
		return fmt.Errorf("%w: %w", meaning, api)
	}
	return err
}

// Lookup reads an order by client order id. ErrNotFound is returned only for
// the exchange's code -2013.
func (c *Client) Lookup(ctx context.Context, symbol, clientOrderID string) (Order, error) {
	q, err := clientOrderQuery(symbol, clientOrderID)
	if err != nil {
		return Order{}, err
	}
	var w wireOrder
	if err := c.read(ctx, queryOrderEndpoint, q, &w); err != nil {
		return Order{}, exchangeCode(err, codeNoSuchOrder, ErrNotFound)
	}
	order, ok := w.complete(clientOrderID)
	if !ok || w.Symbol != symbol || (w.ClientOrderID != clientOrderID && w.OrigClientID != clientOrderID) {
		return Order{}, malformed(queryOrderEndpoint, "not the requested order")
	}
	return order, nil
}

// Cancel cancels an order by client order id and returns the exchange's view of
// it. ErrNotOpen is returned only for the exchange's code -2011.
func (c *Client) Cancel(ctx context.Context, symbol, clientOrderID string) (Order, error) {
	q, err := clientOrderQuery(symbol, clientOrderID)
	if err != nil {
		return Order{}, err
	}
	var w wireOrder
	if err := c.read(ctx, cancelOrderEndpoint, q, &w); err != nil {
		return Order{}, exchangeCode(err, codeCancelRejected, ErrNotOpen)
	}
	// In a cancel answer clientOrderId names the cancel; the order's own id is
	// origClientOrderId.
	order, ok := w.complete(clientOrderID)
	if !ok || w.Symbol != symbol || w.OrigClientID != clientOrderID {
		return Order{}, malformed(cancelOrderEndpoint, "not the requested order")
	}
	return order, nil
}

// OpenOrders lists a symbol's open orders, including any the account holds that
// this caller did not place.
func (c *Client) OpenOrders(ctx context.Context, symbol string) ([]Order, error) {
	q, err := symbolQuery(symbol)
	if err != nil {
		return nil, err
	}
	var rows *[]wireOrder
	if err := c.read(ctx, openOrdersEndpoint, q, &rows); err != nil {
		return nil, err
	}
	if rows == nil {
		return nil, malformed(openOrdersEndpoint, "not a list")
	}
	orders := make([]Order, 0, len(*rows))
	for _, w := range *rows {
		order, ok := w.complete(w.ClientOrderID)
		if !ok || w.Symbol != symbol {
			return nil, malformed(openOrdersEndpoint, "order row")
		}
		orders = append(orders, order)
	}
	return orders, nil
}
