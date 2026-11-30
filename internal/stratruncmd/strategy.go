package stratruncmd

import (
	"math/big"
	"regexp"
	"time"

	"github.com/mgh3326/fillwire/internal/exec"
)

// Instrument namespaces symbols by the feed's market and venue.
type Instrument struct {
	Market string `json:"market"`
	Venue  string `json:"venue"`
	Symbol string `json:"symbol"`
}

type Bar struct {
	Instrument
	At                     time.Time
	Open, High, Low, Close string
	Volume                 string
}

type Book struct {
	Instrument
	At       time.Time
	Bid, Ask string
}

type Desired struct {
	Side   exec.Side `json:"side"`
	Price  string    `json:"limit_price"`
	Qty    string    `json:"quantity"`
	Reason string    `json:"reason"`
}

// Strategy receives closed bars and book touches in arrival order. A nil
// result means it has no desired order for that event.
type Strategy interface {
	OnBar(Bar) *Desired
	OnBook(Book) *Desired
}

type breakout struct {
	previous map[Instrument]Bar
	qty      string
}

func (s *breakout) OnBook(Book) *Desired { return nil }

func (s *breakout) OnBar(b Bar) *Desired {
	prior, ok := s.previous[b.Instrument]
	s.previous[b.Instrument] = b
	if !ok || b.At.Sub(prior.At) != time.Minute {
		return nil
	}
	closePrice, high := decimal(b.Close), decimal(prior.High)
	if closePrice.Cmp(high) <= 0 {
		return nil
	}
	return &Desired{Side: exec.Buy, Price: b.Close, Qty: s.qty, Reason: "close above previous minute high"}
}

var decimalPattern = regexp.MustCompile(`^[0-9]{1,24}(\.[0-9]{1,18})?$`)

func decimal(s string) *big.Rat {
	if !decimalPattern.MatchString(s) {
		return nil
	}
	r, _ := new(big.Rat).SetString(s)
	return r
}

func positive(s string) *big.Rat {
	r := decimal(s)
	if r == nil || r.Sign() <= 0 {
		return nil
	}
	return r
}
