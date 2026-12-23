package zoneorders

import (
	"context"
	"errors"
	"slices"
	"time"

	"github.com/mgh3326/fillwire/internal/binancespotdemo"
)

// Client is the part of binancespotdemo.Client the manager uses.
type Client interface {
	Place(ctx context.Context, filters binancespotdemo.Filters, order binancespotdemo.NewOrder) (binancespotdemo.PlaceResult, error)
	Lookup(ctx context.Context, symbol, clientOrderID string) (binancespotdemo.Order, error)
	Cancel(ctx context.Context, symbol, clientOrderID string) (binancespotdemo.Order, error)
	TradesByOrder(ctx context.Context, symbol string, orderID int64) (binancespotdemo.TradePage, error)
	TradesSince(ctx context.Context, symbol string, start time.Time) (binancespotdemo.TradePage, error)
}

var _ Client = (*binancespotdemo.Client)(nil)

// Leg is one order slot of a zone.
type Leg string

// The legs. An entry leg buys, and the exit leg sells.
const (
	Entry1 Leg = "entry1"
	Entry2 Leg = "entry2"
	Entry3 Leg = "entry3"
	Exit   Leg = "exit"
)

// State is where an order stands; see the package comment.
type State string

// The states.
const (
	StateClaimed   State = "claimed"
	StateAccepted  State = "accepted"
	StateRejected  State = "rejected"
	StateNotSent   State = "not_sent"
	StateUncertain State = "uncertain"
	StateAbsent    State = "absent"
	StateDone      State = "done"
)

// Request is one order the caller has decided on.
type Request struct {
	Zone     string // non-empty, at most 120 bytes
	Leg      Leg
	Symbol   string // a USDT pair
	Side     binancespotdemo.Side
	Price    binancespotdemo.Decimal
	Quantity binancespotdemo.Decimal
}

// Order is what the journal holds about one order.
type Order struct {
	Request
	ClientOrderID   string
	Attempt         int
	ClaimedAt       time.Time
	State           State
	ExchangeOrderID int64  // set from accepted on
	Status          string // the exchange's final status, when done
	Reason          string // why rejected, not_sent or uncertain
	Fills           []Fill // proven by the exchange

	stateAt time.Time // of the line that moved it to State; zero while claimed
}

// Fill is one trade of an order.
type Fill struct {
	TradeID         int64                   `json:"trade_id"`
	Price           binancespotdemo.Decimal `json:"price"`
	Quantity        binancespotdemo.Decimal `json:"quantity"`
	QuoteQuantity   binancespotdemo.Decimal `json:"quote_quantity"`
	Commission      binancespotdemo.Decimal `json:"commission"`
	CommissionAsset string                  `json:"commission_asset"`
	Time            time.Time               `json:"time"`
	IsMaker         bool                    `json:"is_maker"`
}

func (o *Order) clone() Order {
	c := *o
	c.Fills = slices.Clone(o.Fills)
	return c
}

// The gates before a claim. Each writes no line and sends nothing.
var (
	ErrZoneUnresolved = errors.New("zoneorders: the zone has a claimed or uncertain order")
	ErrLegOpen        = errors.New("zoneorders: the leg has an accepted order")
	ErrEntryUsed      = errors.New("zoneorders: the entry leg already had an order")
	ErrExceedsHeld    = errors.New("zoneorders: the exit quantity is larger than the zone holds")
	ErrThreeFailures  = errors.New("zoneorders: the leg's last three claims all failed")
	// ErrZoneSymbol keeps a zone to one symbol: held quantity counts one
	// base asset.
	ErrZoneSymbol = errors.New("zoneorders: the zone's orders are for another symbol")
)

// The other errors.
var (
	ErrInvalidRequest = errors.New("zoneorders: invalid request")
	ErrUnknownOrder   = errors.New("zoneorders: no order with this client order id")
	ErrWrongState     = errors.New("zoneorders: the order's state does not allow this")
	ErrMismatch       = errors.New("zoneorders: the exchange's order is not the claimed one")
	ErrUnknownStatus  = errors.New("zoneorders: unknown order status")
	ErrExecutedBehind = errors.New("zoneorders: the exchange reports less executed than the journal holds")
	ErrUnprovenFills  = errors.New("zoneorders: the trades do not add up to the executed quantity")
	ErrNegativeHeld   = errors.New("zoneorders: the zone's fills sell more than they bought")
	ErrNoteConflict   = errors.New("zoneorders: the note key already holds other content")
	ErrLocked         = errors.New("zoneorders: another process holds the journal")
	ErrClosed         = errors.New("zoneorders: the manager is closed")
	ErrCorruptJournal = errors.New("zoneorders: the journal cannot be read")
	// ErrJournalFailed latches: no further write until the journal is opened
	// again.
	ErrJournalFailed = errors.New("zoneorders: journal write failed; open it again")
)
