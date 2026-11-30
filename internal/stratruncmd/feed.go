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
	"github.com/mgh3326/fillwire/internal/exec/upbit"
	"github.com/mgh3326/fillwire/internal/marketminute"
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
	case "upbit":
		return i.Venue == "UPBIT" && upbit.ValidMarket(i.Symbol)
	case "binance":
		return i.Venue == "BINANCE_SPOT_DEMO"
	}
	return false
}

// feedEvent carries exactly one normalized update. Trade ticks are aggregated
// into completed minute bars before reaching Strategy.
type feedEvent struct {
	bar   *Bar
	book  *Book
	trade *trade
	reset *Instrument
}

type trade struct {
	Instrument
	at         time.Time
	price, qty string
}

func decodeLine(data []byte) (feedEvent, error) {
	var shape struct {
		TimeUTC string         `json:"time_utc"`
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
	return checkedBook(i, snapshot.At(), strconv.FormatInt(snapshot.Bids[0].Price, 10),
		strconv.FormatInt(snapshot.Asks[0].Price, 10))
}

func decodeUpbit(data []byte) (feedEvent, error) {
	ev, err := upbit.DecodeRecord(data)
	if err != nil {
		return feedEvent{}, err
	}
	i := Instrument{"upbit", "UPBIT", ev.Market}
	switch ev.Kind {
	case upbit.EventTrade:
		if ev.Trade.StreamType == "SNAPSHOT" {
			break
		}
		return checkedTrade(i, time.UnixMilli(ev.Trade.ExchangeMS), strconv.FormatInt(ev.Trade.PriceKRW, 10), ev.Trade.Qty.String())
	case upbit.EventBook:
		return checkedBook(i, time.UnixMilli(ev.Book.ExchangeMS), strconv.FormatInt(ev.Book.BidPriceKRW, 10), strconv.FormatInt(ev.Book.AskPriceKRW, 10))
	case upbit.EventGap, upbit.EventConnected:
		return feedEvent{reset: &i}, nil
	}
	return feedEvent{}, nil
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
			Bid    string          `json:"b"`
			Ask    json.RawMessage `json:"a"`
			Price  string          `json:"p"`
			Qty    string          `json:"q"`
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
	if !ok || frame.Stream != rec.Stream || !strings.EqualFold(symbol, i.Symbol) || frame.Data.Symbol != i.Symbol {
		return feedEvent{}, errors.New("Binance frame identity mismatch")
	}
	switch kind {
	case "bookTicker":
		var ask string
		if err := json.Unmarshal(frame.Data.Ask, &ask); err != nil {
			return feedEvent{}, err
		}
		return checkedBook(i, rec.ReceivedAt, frame.Data.Bid, ask)
	case "aggTrade":
		if frame.Data.At <= 0 {
			return feedEvent{}, errors.New("invalid Binance trade clock")
		}
		return checkedTrade(i, time.UnixMilli(frame.Data.At), frame.Data.Price, frame.Data.Qty)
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
	bar    Bar
	last   time.Time
	volume *big.Rat
}

func (f *formingBar) add(t trade) *Bar {
	if t.at.Before(f.last) {
		return nil
	}
	minute := t.at.Truncate(time.Minute)
	if minute.After(f.bar.At) {
		var closed *Bar
		if !f.bar.At.IsZero() {
			prior := f.bar
			prior.Volume = strings.TrimRight(strings.TrimRight(f.volume.FloatString(18), "0"), ".")
			closed = &prior
		}
		*f = formingBar{
			bar:  Bar{t.Instrument, minute, t.price, t.price, t.price, t.price, ""},
			last: t.at, volume: decimal(t.qty),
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
	f.last, f.bar.Close = t.at, t.price
	f.volume.Add(f.volume, decimal(t.qty))
	return nil
}
