// Package upbitminute collects closed Upbit KRW candles from public market data.
package upbitminute

import (
	"encoding/json"
	"errors"
	"math/big"
	"strconv"
	"strings"
	"time"
)

const (
	SourceWS   = "upbit_ws_1m"
	SourceREST = "upbit_rest_recovery_1m"
)

// Bar labels the exchange minute by its UTC start. ReceivedAt is the local time
// when the closed bucket was first materialized or its REST response arrived.
type Bar struct {
	Market      string    `json:"market"`
	Time        time.Time `json:"time"`
	Open        string    `json:"open"`
	High        string    `json:"high"`
	Low         string    `json:"low"`
	Close       string    `json:"close"`
	BaseVolume  string    `json:"base_volume"`
	QuoteVolume string    `json:"quote_volume"`
	ReceivedAt  time.Time `json:"first_received_at"`
	PublishedAt time.Time `json:"published_at"`
	Source      string    `json:"source"`
}

func number(raw json.Number) (*big.Rat, bool) {
	// Bound exponent expansion before constructing an exact fraction.
	s := string(raw)
	if len(s) == 0 || len(s) > 64 {
		return nil, false
	}
	if i := strings.IndexAny(s, "eE"); i >= 0 {
		exp, err := strconv.Atoi(s[i+1:])
		if err != nil || exp < -64 || exp > 64 {
			return nil, false
		}
	}
	v, ok := new(big.Rat).SetString(s)
	return v, ok
}

func decimal(v *big.Rat) string {
	// Inputs are finite decimals, so the reduced denominator contains only
	// factors of two and five. Ten raised to this bound clears all factors.
	places := v.Denom().BitLen()
	return strings.TrimRight(strings.TrimRight(v.FloatString(places), "0"), ".")
}

type trade struct {
	market      string
	stamp       int64
	seq         int64
	price, size *big.Rat
	received    time.Time
}

func decodeTrade(raw []byte, received time.Time) (trade, error) {
	var wire struct {
		Type  string      `json:"type"`
		Code  string      `json:"code"`
		Stamp int64       `json:"trade_timestamp"`
		Seq   int64       `json:"sequential_id"`
		Price json.Number `json:"trade_price"`
		Size  json.Number `json:"trade_volume"`
	}
	if err := json.Unmarshal(raw, &wire); err != nil {
		return trade{}, errors.New("invalid Upbit trade JSON")
	}
	price, priceOK := number(wire.Price)
	size, sizeOK := number(wire.Size)
	if wire.Type != "trade" || !validMarket(wire.Code) || wire.Stamp <= 0 || wire.Seq <= 0 ||
		!priceOK || price.Sign() <= 0 || !sizeOK || size.Sign() <= 0 {
		return trade{}, errors.New("invalid Upbit trade fields")
	}
	return trade{wire.Code, wire.Stamp, wire.Seq, price, size, received.UTC()}, nil
}

type tradeOrder struct{ stamp, seq int64 }

func (o tradeOrder) before(other tradeOrder) bool {
	return o.stamp < other.stamp || o.stamp == other.stamp && o.seq < other.seq
}

type bucket struct {
	open, high, low, close *big.Rat
	base, quote            big.Rat
	first, last            tradeOrder
	closed                 time.Time
	seen                   map[int64]struct{}
}

func (b *bucket) add(t trade) {
	if !b.closed.IsZero() {
		return
	}
	order := tradeOrder{t.stamp, t.seq}
	if b.seen == nil {
		b.seen = make(map[int64]struct{})
		b.open, b.high, b.low, b.close = t.price, t.price, t.price, t.price
		b.first, b.last = order, order
	}
	if _, ok := b.seen[t.seq]; ok {
		return
	}
	b.seen[t.seq] = struct{}{}
	if order.before(b.first) {
		b.first, b.open = order, t.price
	}
	if b.last.before(order) {
		b.last, b.close = order, t.price
	}
	if t.price.Cmp(b.high) > 0 {
		b.high = t.price
	}
	if t.price.Cmp(b.low) < 0 {
		b.low = t.price
	}
	b.base.Add(&b.base, t.size)
	b.quote.Add(&b.quote, new(big.Rat).Mul(t.price, t.size))
}

func (b *bucket) bar(market string, minute time.Time) Bar {
	return Bar{
		Market: market, Time: minute, Source: SourceWS, ReceivedAt: b.closed,
		Open: decimal(b.open), High: decimal(b.high), Low: decimal(b.low), Close: decimal(b.close),
		BaseVolume: decimal(&b.base), QuoteVolume: decimal(&b.quote),
	}
}

func sameOHLCV(a, b Bar) bool {
	// Both producers emit canonical decimals.
	return a.Open == b.Open && a.High == b.High && a.Low == b.Low &&
		a.Close == b.Close && a.BaseVolume == b.BaseVolume && a.QuoteVolume == b.QuoteVolume
}

func validMarket(m string) bool {
	if !strings.HasPrefix(m, "KRW-") || len(m) <= 4 || len(m) > 24 {
		return false
	}
	for _, c := range m[4:] {
		if (c < 'A' || c > 'Z') && (c < '0' || c > '9') {
			return false
		}
	}
	return true
}
