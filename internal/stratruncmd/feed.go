package stratruncmd

import (
	"encoding/json"
	"errors"
	"math/big"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/mgh3326/fillwire/internal/binancedemo"
	"github.com/mgh3326/fillwire/internal/bookfeed"
	upbitexec "github.com/mgh3326/fillwire/internal/exec/upbit"
	"github.com/mgh3326/fillwire/internal/marketminute"
	"github.com/mgh3326/fillwire/internal/upbit"
)

var symbolPattern = regexp.MustCompile(`^[A-Z0-9][A-Z0-9.\-]{0,31}$`)

func (i Instrument) valid() bool {
	if !symbolPattern.MatchString(i.Symbol) {
		return false
	}
	switch i.Market {
	case "kr":
		return (i.Venue == "KRX" || i.Venue == "NTX") && bookfeed.SymbolOK(i.Symbol)
	case "us_day":
		return i.Venue == "BAQ" || i.Venue == "BAY" || i.Venue == "BAA" ||
			i.Venue == "NASD" || i.Venue == "NYSE" || i.Venue == "AMEX"
	case usMarket:
		return i.Venue == usVenue
	case "upbit":
		return i.Venue == "UPBIT" && upbit.ValidateMarkets([]string{i.Symbol}) == nil
	case "binance":
		return i.Venue == "BINANCE_SPOT_DEMO"
	}
	return false
}

// feedEvent carries exactly one normalized update. Trade ticks are aggregated
// into completed minute bars before reaching Strategy.
type feedEvent struct {
	bar                  *Bar
	book                 *Book
	trade                *trade
	reset                *feedReset
	bookReceived         time.Time
	bookEmpty            bool
	bookBidDepth         int64
	bookAskDepth         int64
	redisStream, redisID string
	redisError           error

	// Upbit sizes at the touch are decimals of the base asset; zero when the
	// frame carries none that can be read exactly.
	bookBidSize, bookAskSize upbitexec.Qty
	// recordedAt is when the recorder received an Upbit orderbook: the replay
	// clock of level plans. bookReceived stays zero for Upbit, so trend-breakout
	// keeps ordering these books by exchange time.
	recordedAt time.Time
}

type feedReset struct {
	Instrument
	at time.Time
}

type trade struct {
	Instrument
	at         time.Time
	price, qty string
}

// decodeLine decodes one feed line with a US run's recording rules. readJSONL
// passes the run's market so other runs skip old round-lot Alpaca rows.
func decodeLine(data []byte) (feedEvent, error) {
	return decodeLineForMarket(data, usMarket)
}

func decodeLineForMarket(data []byte, market string) (feedEvent, error) {
	var shape struct {
		TimeUTC string         `json:"time_utc"`
		Stream  string         `json:"stream"`
		Kind    string         `json:"kind"`
		Market  string         `json:"market"`
		Values  map[string]any `json:"values"`
	}
	if err := json.Unmarshal(data, &shape); err != nil {
		return feedEvent{}, err
	}
	switch {
	case shape.TimeUTC != "":
		var row marketminute.RowJSON
		if err := json.Unmarshal(data, &row); err != nil {
			return feedEvent{}, err
		}
		return decodeBar(row)
	case shape.Values != nil:
		return decodeKISBook(shape.Values)
	case shape.Market != "":
		return decodeUpbit(data)
	case shape.Stream == "market_data":
		return decodeAlpacaRecord(data, market == usMarket)
	case shape.Kind != "":
		return decodeBinance(data)
	default:
		return feedEvent{}, errors.New("unrecognized feed row")
	}
}

func decodeBar(row marketminute.RowJSON) (feedEvent, error) {
	i := Instrument{Market: "kr", Venue: row.Venue, Symbol: row.Symbol}
	if row.SessionSegment == marketminute.SegmentUSDay {
		i.Market = "us_day"
	} else if row.Venue != "KRX" && row.Venue != "NTX" {
		return feedEvent{}, nil // US regular-session row
	}
	at, err := time.Parse(time.RFC3339, row.TimeUTC)
	open, high, low, closePrice := positive(row.Open), positive(row.High), positive(row.Low), positive(row.Close)
	if err != nil || !i.valid() || open == nil || high == nil || low == nil || closePrice == nil ||
		high.Cmp(open) < 0 || high.Cmp(closePrice) < 0 || low.Cmp(open) > 0 || low.Cmp(closePrice) > 0 {
		return feedEvent{}, errors.New("invalid market-tap bar")
	}
	return feedEvent{bar: &Bar{i, at.UTC(), row.Open, row.High, row.Low, row.Close, row.Volume}}, nil
}

func decodeKISBook(values map[string]any) (feedEvent, error) {
	snapshot, err := bookfeed.Decode(values)
	if err != nil {
		return feedEvent{}, err
	}
	i := Instrument{"kr", "KRX", snapshot.Symbol}
	event, err := checkedBook(i, snapshot.At(), strconv.FormatInt(snapshot.Bids[0].Price, 10),
		strconv.FormatInt(snapshot.Asks[0].Price, 10))
	// An NXT book keeps its own venue. No watchlist entry or level plan can
	// name it, so it never triggers a KRX decision.
	if err == nil && snapshot.Venue == bookfeed.VenueNXT {
		event.book.Venue = snapshot.Venue
	}
	event.bookReceived = snapshot.Received
	event.bookBidDepth = snapshot.Bids[0].Qty
	event.bookAskDepth = snapshot.Asks[0].Qty
	event.bookEmpty = snapshot.Asks[0].Qty == 0 || snapshot.Bids[0].Qty == 0
	return event, err
}

func decodeUpbit(data []byte) (feedEvent, error) {
	var rec upbit.Record
	if err := json.Unmarshal(data, &rec); err != nil {
		return feedEvent{}, err
	}
	i := Instrument{"upbit", "UPBIT", rec.Market}
	if !i.valid() || rec.ReceivedAt.IsZero() {
		return feedEvent{}, errors.New("invalid Upbit record identity")
	}
	switch rec.Kind {
	case "gap", "connected":
		return feedEvent{reset: &feedReset{i, rec.ReceivedAt}}, nil
	case "trade", "orderbook":
	default:
		return feedEvent{}, nil
	}
	var frame struct {
		Type   string      `json:"type"`
		Code   string      `json:"code"`
		At     int64       `json:"timestamp"`
		Stream string      `json:"stream_type"`
		Price  json.Number `json:"trade_price"`
		Qty    json.Number `json:"trade_volume"`
		Levels []struct {
			Bid     json.Number `json:"bid_price"`
			Ask     json.Number `json:"ask_price"`
			BidSize json.Number `json:"bid_size"`
			AskSize json.Number `json:"ask_size"`
		} `json:"orderbook_units"`
	}
	if err := json.Unmarshal(rec.Raw, &frame); err != nil {
		return feedEvent{}, nil
	}
	symbol, _, _ := strings.Cut(frame.Code, ".")
	if symbol != i.Symbol || frame.Type != rec.Kind || frame.At <= 0 {
		return feedEvent{}, nil
	}
	at := time.UnixMilli(frame.At)
	var event feedEvent
	var err error
	if rec.Kind == "trade" && frame.Stream != "SNAPSHOT" {
		event, err = checkedTrade(i, at, frame.Price.String(), frame.Qty.String())
	} else if rec.Kind == "orderbook" && len(frame.Levels) > 0 {
		touch := frame.Levels[0]
		event, err = checkedBook(i, at, touch.Bid.String(), touch.Ask.String())
		event.recordedAt = rec.ReceivedAt
		event.bookBidSize, _ = upbitexec.ParseQty(touch.BidSize.String())
		event.bookAskSize, _ = upbitexec.ParseQty(touch.AskSize.String())
	}
	// The recorder preserves unusable raw rows. Skip those frames and keep
	// consuming later records, as the replay decoder did.
	if err != nil {
		return feedEvent{}, nil
	}
	return event, nil
}

func decodeBinance(data []byte) (feedEvent, error) {
	var rec binancedemo.Record
	if err := json.Unmarshal(data, &rec); err != nil {
		return feedEvent{}, err
	}
	if rec.Kind != "market_frame" {
		return feedEvent{}, nil
	}
	var frame struct {
		Stream string `json:"stream"`
		Data   struct {
			Symbol string          `json:"s"`
			Bid    json.Number     `json:"b"`
			BidQty json.Number     `json:"B"`
			Ask    json.RawMessage `json:"a"`
			AskQty json.Number     `json:"A"`
			Price  json.Number     `json:"p"`
			Qty    json.Number     `json:"q"`
			At     int64           `json:"T"`
		} `json:"data"`
	}
	i := Instrument{"binance", "BINANCE_SPOT_DEMO", rec.Symbol}
	// Depth snapshots also contain an integer lastUpdateId. Only bookTicker
	// and aggTrade supply the touch and trade fields this adapter needs.
	if !strings.HasSuffix(rec.Stream, "@bookTicker") && !strings.HasSuffix(rec.Stream, "@aggTrade") {
		return feedEvent{}, nil
	}
	if err := json.Unmarshal(rec.Payload, &frame); err != nil {
		return feedEvent{}, err
	}
	symbol, kind, ok := strings.Cut(frame.Stream, "@")
	if !ok || frame.Stream != rec.Stream || !strings.EqualFold(symbol, i.Symbol) || !strings.EqualFold(frame.Data.Symbol, i.Symbol) {
		return feedEvent{}, errors.New("Binance frame identity mismatch")
	}
	switch kind {
	case "bookTicker":
		var ask json.Number
		if err := json.Unmarshal(frame.Data.Ask, &ask); err != nil {
			return feedEvent{}, err
		}
		event, err := checkedBook(i, rec.ReceivedAt, frame.Data.Bid.String(), ask.String())
		if err == nil {
			// The recorder keeps the arrival time: level plans replay on it.
			event.bookReceived = rec.ReceivedAt
			event.bookBidSize, _ = upbitexec.ParseQty(frame.Data.BidQty.String())
			event.bookAskSize, _ = upbitexec.ParseQty(frame.Data.AskQty.String())
		}
		return event, err
	case "aggTrade":
		if frame.Data.At <= 0 {
			return feedEvent{}, errors.New("invalid Binance trade clock")
		}
		return checkedTrade(i, time.UnixMilli(frame.Data.At), frame.Data.Price.String(), frame.Data.Qty.String())
	}
	return feedEvent{}, nil
}

func checkedBook(i Instrument, at time.Time, bid, ask string) (feedEvent, error) {
	b, a := positive(bid), positive(ask)
	if !i.valid() || at.IsZero() || b == nil || a == nil || b.Cmp(a) > 0 {
		return feedEvent{}, errors.New("invalid book touch")
	}
	return feedEvent{book: &Book{i, at.UTC(), bid, ask}}, nil
}

func checkedTrade(i Instrument, at time.Time, price, qty string) (feedEvent, error) {
	if !i.valid() || positive(price) == nil || positive(qty) == nil {
		return feedEvent{}, errors.New("invalid trade tick")
	}
	return feedEvent{trade: &trade{i, at.UTC(), price, qty}}, nil
}

type formingBar struct {
	bar         Bar
	first, last time.Time
	volume      *big.Rat
}

func (f *formingBar) add(t trade) *Bar {
	minute := t.at.Truncate(time.Minute)
	if minute.Before(f.bar.At) {
		return nil
	}
	if minute.After(f.bar.At) {
		var closed *Bar
		if !f.bar.At.IsZero() {
			prior := f.bar
			prior.Volume = strings.TrimRight(strings.TrimRight(f.volume.FloatString(18), "0"), ".")
			closed = &prior
		}
		*f = formingBar{
			bar:   Bar{t.Instrument, minute, t.price, t.price, t.price, t.price, ""},
			first: t.at, last: t.at, volume: decimal(t.qty),
		}
		return closed
	}
	price := decimal(t.price)
	if price.Cmp(decimal(f.bar.High)) > 0 {
		f.bar.High = t.price
	}
	if price.Cmp(decimal(f.bar.Low)) < 0 {
		f.bar.Low = t.price
	}
	if t.at.Before(f.first) {
		f.first, f.bar.Open = t.at, t.price
	}
	if !t.at.Before(f.last) {
		f.last, f.bar.Close = t.at, t.price
	}
	f.volume.Add(f.volume, decimal(t.qty))
	return nil
}
