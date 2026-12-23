package zoneorders

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/mgh3326/fillwire/internal/binancespotdemo"
)

const maxZoneBytes = 120

const quoteAsset = "USDT"

// exitRetryAfter is how long after its latest failure an exit leg that failed
// three times in a row may be claimed again.
const exitRetryAfter = time.Minute

var symbolPattern = regexp.MustCompile(`^[A-Z0-9]{1,16}` + quoteAsset + `$`)

// transitions is the state table of the package comment.
var transitions = map[State][]State{
	StateClaimed:   {StateAccepted, StateRejected, StateNotSent, StateUncertain},
	StateUncertain: {StateAccepted, StateAbsent},
	StateAccepted:  {StateDone},
}

// finalStatus holds the exchange statuses that are known, true when the order
// can no longer fill.
var finalStatus = map[string]bool{
	"NEW": false, "PENDING_NEW": false, "PARTIALLY_FILLED": false, "PENDING_CANCEL": false,
	"FILLED": true, "CANCELED": true, "EXPIRED": true, "EXPIRED_IN_MATCH": true, "REJECTED": true,
}

type noteKey struct{ zone, key string }

// book is the journal's content. It changes only by apply, both while the file
// is read and after a line is written.
type book struct {
	seq    int64
	orders []*Order // in claim order
	byID   map[string]*Order
	notes  map[noteKey]json.RawMessage
	zones  []string        // named by a claim or a note, in journal order
	named  map[string]bool // the zones already in zones
}

func newBook() book {
	return book{byID: map[string]*Order{}, notes: map[noteKey]json.RawMessage{}, named: map[string]bool{}}
}

// clientOrderID names the attempt'th claim of a zone's leg.
func clientOrderID(zone string, leg Leg, attempt int) string {
	sum := sha256.Sum256([]byte(zone + "\x00" + string(leg) + "\x00" + strconv.Itoa(attempt)))
	return "zn1-" + hex.EncodeToString(sum[:16])
}

// validText refuses text that a journal line would not give back unchanged.
func validText(s string) bool { return s != "" && utf8.ValidString(s) }

// name records a zone the first time a claim or a note names it.
func (b *book) name(zone string) {
	if !b.named[zone] {
		b.named[zone] = true
		b.zones = append(b.zones, zone)
	}
}

func validZone(zone string) bool { return validText(zone) && len(zone) <= maxZoneBytes }

func validRequest(r Request) error {
	refuse := func(what string) error { return fmt.Errorf("%w: %s", ErrInvalidRequest, what) }
	side := binancespotdemo.Buy
	switch r.Leg {
	case Entry1, Entry2, Entry3:
	case Exit:
		side = binancespotdemo.Sell
	default:
		return refuse("unknown leg")
	}
	switch {
	case !validZone(r.Zone):
		return refuse("zone is empty, longer than 120 bytes or not UTF-8")
	case r.Side != side:
		return refuse("an entry leg buys and the exit leg sells")
	case !symbolPattern.MatchString(r.Symbol):
		return refuse("symbol is not a USDT pair")
	case r.Price.Sign() == 0:
		return refuse("price is zero")
	case r.Quantity.Sign() == 0:
		return refuse("quantity is zero")
	}
	return nil
}

func (b *book) attempts(zone string, leg Leg) int {
	n := 0
	for _, o := range b.orders {
		if o.Zone == zone && o.Leg == leg {
			n++
		}
	}
	return n
}

// gate refuses a claim made at at that the journal's orders do not allow.
func (b *book) gate(r Request, at time.Time) error {
	var otherSymbol, open, entryUsed bool
	failures := 0
	var failedAt time.Time // of the latest failure in the run
	for _, o := range b.orders {
		if o.Zone != r.Zone {
			continue
		}
		switch o.State {
		case StateClaimed:
			return ErrZoneUnresolved
		case StateUncertain:
			// A sale is at most what fills prove, so an unknown buy does not
			// hold it up. A new buy waits, and so does a sale after an unknown one.
			if r.Leg != Exit || o.Leg == Exit {
				return ErrZoneUnresolved
			}
		case StateAccepted, StateDone:
			otherSymbol = otherSymbol || o.Symbol != r.Symbol
		}
		if o.Leg != r.Leg {
			continue
		}
		switch o.State {
		case StateAccepted:
			open = true // no claim of the leg can follow it
		case StateDone:
			entryUsed, failures = entryUsed || r.Leg != Exit, 0
		default:
			failures++
			failedAt = o.stateAt
		}
	}
	switch {
	case otherSymbol:
		return ErrZoneSymbol
	case open:
		return ErrLegOpen
	case entryUsed:
		return ErrEntryUsed
	case failures >= 3 && (r.Leg != Exit || at.Sub(failedAt) < exitRetryAfter):
		return ErrThreeFailures
	case r.Leg == Exit && r.Quantity.Rat().Cmp(b.held(r.Zone)) > 0:
		return ErrExceedsHeld
	}
	return nil
}

// held is bought minus sold minus the commissions paid in the base asset.
func (b *book) held(zone string) *big.Rat {
	held := new(big.Rat)
	for _, o := range b.orders {
		if o.Zone != zone {
			continue
		}
		base := strings.TrimSuffix(o.Symbol, quoteAsset)
		for _, fill := range o.Fills {
			if o.Side == binancespotdemo.Buy {
				held.Add(held, fill.Quantity.Rat())
			} else {
				held.Sub(held, fill.Quantity.Rat())
			}
			if fill.CommissionAsset == base {
				held.Sub(held, fill.Commission.Rat())
			}
		}
	}
	return held
}

func (o *Order) filled() *big.Rat {
	sum := new(big.Rat)
	for _, fill := range o.Fills {
		sum.Add(sum, fill.Quantity.Rat())
	}
	return sum
}

func (o *Order) hasTrade(id int64) bool {
	return slices.ContainsFunc(o.Fills, func(f Fill) bool { return f.TradeID == id })
}

// check refuses a line that cannot follow the ones applied so far.
func (b *book) check(r record) error {
	switch {
	case r.Seq != b.seq+1:
		return fmt.Errorf("seq %d follows %d", r.Seq, b.seq)
	case r.At.IsZero():
		return errors.New("line has no time")
	}
	switch r.Kind {
	case kindClaim:
		return b.checkClaim(r)
	case kindNote:
		switch {
		case !validZone(r.Zone) || !validText(r.Key) || !json.Valid(r.Note) || !utf8.Valid(r.Note):
			return fmt.Errorf("%w: note zone, key or content", ErrInvalidRequest)
		case b.notes[noteKey{r.Zone, r.Key}] != nil:
			return ErrNoteConflict
		}
		return nil
	case kindTornTail:
		if r.Bytes <= 0 {
			return errors.New("torn_tail line without a byte count")
		}
		return nil
	}
	o := b.byID[r.ClientOrderID]
	if o == nil {
		return fmt.Errorf("%w: %q line", ErrUnknownOrder, r.Kind)
	}
	if r.Kind == kindFills {
		return o.checkFills(r.Trades)
	}
	next := State(r.Kind)
	if !slices.Contains(transitions[o.State], next) {
		return fmt.Errorf("%w: %s after %s", ErrWrongState, r.Kind, o.State)
	}
	switch next {
	case StateAccepted:
		if r.OrderID == nil || *r.OrderID < 0 {
			return errors.New("accepted line without an order id")
		}
	case StateDone:
		if !finalStatus[r.Status] || r.Executed == nil || r.Executed.Rat().Cmp(o.filled()) != 0 {
			return errors.New("done line without a final status and matching fills")
		}
	}
	return nil
}

func (b *book) checkClaim(r record) error {
	if r.Price == nil || r.Quantity == nil {
		return fmt.Errorf("%w: claim without price or quantity", ErrInvalidRequest)
	}
	request := Request{Zone: r.Zone, Leg: r.Leg, Symbol: r.Symbol, Side: r.Side, Price: *r.Price, Quantity: *r.Quantity}
	if err := validRequest(request); err != nil {
		return err
	}
	attempt := b.attempts(r.Zone, r.Leg) + 1
	if r.Attempt != attempt || r.ClientOrderID != clientOrderID(r.Zone, r.Leg, attempt) {
		return errors.New("claim line with the wrong attempt or client order id")
	}
	return b.gate(request, r.At)
}

func (o *Order) checkFills(fills []Fill) error {
	switch {
	case o.State != StateAccepted:
		return fmt.Errorf("%w: fills after %s", ErrWrongState, o.State)
	case len(fills) == 0:
		return fmt.Errorf("%w: fills line without a trade", ErrUnprovenFills)
	}
	sum := o.filled()
	seen := map[int64]bool{}
	for _, fill := range fills {
		if fill.TradeID < 0 || seen[fill.TradeID] || o.hasTrade(fill.TradeID) || fill.Quantity.Sign() == 0 ||
			fill.CommissionAsset == "" || fill.Time.IsZero() {
			return fmt.Errorf("%w: trade %d is repeated or incomplete", ErrUnprovenFills, fill.TradeID)
		}
		seen[fill.TradeID] = true
		sum.Add(sum, fill.Quantity.Rat())
	}
	if sum.Cmp(o.Quantity.Rat()) > 0 {
		return fmt.Errorf("%w: fills are larger than the order", ErrUnprovenFills)
	}
	return nil
}

// apply takes a line that check accepted.
func (b *book) apply(r record) {
	b.seq = r.Seq
	switch r.Kind {
	case kindClaim:
		o := &Order{
			Request:       Request{Zone: r.Zone, Leg: r.Leg, Symbol: r.Symbol, Side: r.Side, Price: *r.Price, Quantity: *r.Quantity},
			ClientOrderID: r.ClientOrderID, Attempt: r.Attempt, ClaimedAt: r.At.UTC(), State: StateClaimed,
		}
		b.orders = append(b.orders, o)
		b.byID[o.ClientOrderID] = o
		b.name(r.Zone)
	case kindNote:
		b.notes[noteKey{r.Zone, r.Key}] = r.Note
		b.name(r.Zone)
	case kindTornTail:
	case kindFills:
		o := b.byID[r.ClientOrderID]
		o.Fills = append(o.Fills, r.Trades...)
	default:
		o := b.byID[r.ClientOrderID]
		o.State, o.stateAt = State(r.Kind), r.At
		o.Reason = r.Reason
		if o.State == StateAccepted {
			o.ExchangeOrderID = *r.OrderID
		}
		o.Status = r.Status
	}
}
