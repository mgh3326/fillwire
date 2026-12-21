// Package bookfeed publishes read-only KIS snapshots and reads their Redis stream.
package bookfeed

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/mgh3326/fillwire/internal/book"
	"github.com/mgh3326/fillwire/internal/kst"
	"github.com/redis/go-redis/v9"
)

var KST = kst.Zone

type Snapshot struct {
	Symbol             string
	Exchange, Received time.Time
	Bids, Asks         [5]book.Level
	Source             string
	// Venue is "KRX" or "NXT" and Session is the KIS endpoint ("live" or
	// "mock") the frame arrived on. The kis_book_tape publisher sets both. The
	// [books] producer leaves them empty, and an empty venue means KRX.
	Venue, Session string
}

// VenueNXT marks an NXT (H0NXASP0) book. It shares the symbol's stream with
// the KRX book, so a reader must not take it for a KRX quote.
const VenueNXT = "NXT"

func SymbolOK(s string) bool {
	if len(s) != 6 {
		return false
	}
	for _, c := range s {
		if !(c >= '0' && c <= '9' || c >= 'A' && c <= 'Z') {
			return false
		}
	}
	return true
}

func (s Snapshot) Validate() error {
	if !SymbolOK(s.Symbol) || s.Exchange.IsZero() || s.Received.IsZero() || (s.Source != "ws" && s.Source != "rest") {
		return errors.New("bookfeed: invalid snapshot identity")
	}
	if s.Venue != "" && s.Venue != "KRX" && s.Venue != VenueNXT {
		return errors.New("bookfeed: invalid venue")
	}
	for i := range 5 {
		b, a := s.Bids[i], s.Asks[i]
		if b.Price <= 0 || a.Price <= 0 || b.Qty < 0 || a.Qty < 0 || b.Price > a.Price {
			return errors.New("bookfeed: invalid levels")
		}
		if i > 0 && (b.Price > s.Bids[i-1].Price || a.Price < s.Asks[i-1].Price) {
			return errors.New("bookfeed: unordered levels")
		}
	}
	return nil
}

// ExchangeTime interprets KIS's HHMMSS clock on the nearest KST receive day.
// Keeping the exchange clock, rather than stamping it with Now, exposes a stale
// REST response to consumers. The nearest-day rule handles midnight rollover.
func ExchangeTime(hour string, received time.Time) (time.Time, error) {
	t, err := time.Parse("150405", hour)
	if err != nil {
		return time.Time{}, errors.New("bookfeed: invalid exchange clock")
	}
	r := received.In(KST)
	at := time.Date(r.Year(), r.Month(), r.Day(), t.Hour(), t.Minute(), t.Second(), 0, KST)
	if at.Sub(r) > 12*time.Hour {
		at = at.Add(-24 * time.Hour)
	}
	if r.Sub(at) > 12*time.Hour {
		at = at.Add(24 * time.Hour)
	}
	return at, nil
}

func (s Snapshot) At() time.Time {
	if s.Exchange.Before(s.Received) {
		return s.Exchange
	}
	return s.Received
}
func (s Snapshot) Values() map[string]any {
	v := map[string]any{"symbol": s.Symbol, "ts_exchange": s.Exchange.Format(time.RFC3339Nano), "ts_received": s.Received.Format(time.RFC3339Nano), "source": s.Source}
	if s.Venue != "" {
		v["venue"] = s.Venue
	}
	if s.Session != "" {
		v["session"] = s.Session
	}
	for i := range 5 {
		n := strconv.Itoa(i + 1)
		v["bid_price_"+n] = strconv.FormatInt(s.Bids[i].Price, 10)
		v["bid_qty_"+n] = strconv.FormatInt(s.Bids[i].Qty, 10)
		v["ask_price_"+n] = strconv.FormatInt(s.Asks[i].Price, 10)
		v["ask_qty_"+n] = strconv.FormatInt(s.Asks[i].Qty, 10)
	}
	return v
}

func Decode(v map[string]any) (Snapshot, error) {
	var s Snapshot
	get := func(k string) string {
		v, ok := v[k].(string)
		if !ok {
			return ""
		}
		return v
	}
	s.Symbol, s.Source = get("symbol"), get("source")
	s.Venue, s.Session = get("venue"), get("session")
	var err error
	if s.Exchange, err = time.Parse(time.RFC3339Nano, get("ts_exchange")); err != nil {
		return s, errors.New("bookfeed: invalid exchange timestamp")
	}
	if s.Received, err = time.Parse(time.RFC3339Nano, get("ts_received")); err != nil {
		return s, errors.New("bookfeed: invalid receive timestamp")
	}
	for i := range 5 {
		n := strconv.Itoa(i + 1)
		for _, f := range levelFields(&s, i, "bid_price_"+n, "bid_qty_"+n, "ask_price_"+n, "ask_qty_"+n) {
			*f.dst, err = strconv.ParseInt(get(f.key), 10, 64)
			if err != nil {
				return s, errors.New("bookfeed: invalid level number")
			}
		}
	}
	return s, s.Validate()
}

type levelField struct {
	key string
	dst *int64
}

// levelFields lists level i's four numbers in a fixed order (bid price, bid
// quantity, ask price, ask quantity), so parsing stops at the same field, with
// the same partly filled Snapshot, on every run.
func levelFields(s *Snapshot, i int, bidPrice, bidQty, askPrice, askQty string) [4]levelField {
	return [4]levelField{
		{bidPrice, &s.Bids[i].Price},
		{bidQty, &s.Bids[i].Qty},
		{askPrice, &s.Asks[i].Price},
		{askQty, &s.Asks[i].Qty},
	}
}

func Publish(ctx context.Context, r redis.Cmdable, s Snapshot) error {
	return PublishBounded(ctx, r, s, 10000)
}

// PublishBounded is Publish with the caller's approximate stream bound.
func PublishBounded(ctx context.Context, r redis.Cmdable, s Snapshot, maxLen int64) error {
	if err := s.Validate(); err != nil {
		return err
	}
	return r.XAdd(ctx, &redis.XAddArgs{Stream: "book:kis:" + s.Symbol, MaxLen: maxLen, Approx: true, Values: s.Values()}).Err()
}

// Latest reads the most recent full KRX snapshot; no consumer group or cursor
// is needed. Silence remains visible through the snapshot's original
// timestamps. An NXT book in the newest entry reads as no book.
func Latest(ctx context.Context, r redis.Cmdable, symbol string) (Snapshot, bool, error) {
	if !SymbolOK(symbol) {
		return Snapshot{}, false, errors.New("bookfeed: invalid symbol")
	}
	rows, err := r.XRevRangeN(ctx, "book:kis:"+symbol, "+", "-", 1).Result()
	if err != nil {
		return Snapshot{}, false, errors.New("bookfeed: Redis read failed")
	}
	if len(rows) == 0 {
		return Snapshot{}, false, nil
	}
	s, err := Decode(rows[0].Values)
	if err != nil {
		return s, false, err
	}
	if s.Symbol != symbol {
		return s, false, fmt.Errorf("bookfeed: stream symbol mismatch")
	}
	if s.Venue == VenueNXT {
		return Snapshot{}, false, nil
	}
	return s, true, nil
}

// maxClockSkew is how far the KIS and host clocks may disagree.
const maxClockSkew = 2 * time.Second

// Newest reads the newest KRX book of a stream that several producers may
// write. Their write order is not the market's order, because kis_book_tape
// mirrors through a queue. Books are ordered by exchange time, one clock for
// every producer. Within its one-second precision a websocket book beats a
// REST book, whose receive time is when the answer ended, not when the book was
// sampled; books of one source are ordered by receive time. So a REST book that
// is really the newer one of its second loses: an accepted limit until the
// producers write a sequence.
//
// A book ahead of its receipt or of now by more than maxClockSkew is dropped.
// KIS sends no date, so the previous session's 15:30 book read at 09:00 decodes
// as 15:30 today.
//
// It considers the entries written within window of the last one. A book is
// written after it is received, so a book written earlier than that is already
// older than window. Only Redis IDs are compared for this, never two clocks.
// An undecodable or dropped entry is an error only when no KRX book is left.
func Newest(ctx context.Context, r redis.Cmdable, symbol string, now time.Time, window time.Duration) (Snapshot, bool, error) {
	if !SymbolOK(symbol) {
		return Snapshot{}, false, errors.New("bookfeed: invalid symbol")
	}
	stream := "book:kis:" + symbol
	last, err := r.XRevRangeN(ctx, stream, "+", "-", 1).Result()
	if err != nil {
		return Snapshot{}, false, errors.New("bookfeed: Redis read failed")
	}
	if len(last) == 0 {
		return Snapshot{}, false, nil
	}
	millis, _, _ := strings.Cut(last[0].ID, "-")
	written, err := strconv.ParseInt(millis, 10, 64)
	if err != nil {
		return Snapshot{}, false, errors.New("bookfeed: invalid stream ID")
	}
	rows, err := r.XRange(ctx, stream, strconv.FormatInt(max(0, written-window.Milliseconds()), 10), "+").Result()
	if err != nil {
		return Snapshot{}, false, errors.New("bookfeed: Redis read failed")
	}
	var newest Snapshot
	var found bool
	var invalid error
	for _, row := range rows {
		s, err := Decode(row.Values)
		if err == nil && s.Symbol != symbol {
			err = errors.New("bookfeed: stream symbol mismatch")
		}
		if err != nil {
			invalid = err
			continue
		}
		if s.Venue == VenueNXT {
			continue
		}
		if s.Exchange.After(s.Received.Add(maxClockSkew)) || s.Received.After(now.Add(maxClockSkew)) {
			invalid = errors.New("bookfeed: book is ahead of the clock")
			continue
		}
		if !found || !newest.newerThan(s) {
			newest, found = s, true
		}
	}
	if !found {
		return Snapshot{}, false, invalid
	}
	return newest, true, nil
}

func (s Snapshot) newerThan(other Snapshot) bool {
	if !s.Exchange.Equal(other.Exchange) {
		return s.Exchange.After(other.Exchange)
	}
	if s.Source != other.Source {
		return s.Source == "ws"
	}
	return s.Received.After(other.Received)
}
