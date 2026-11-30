package binancebars

import (
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"regexp"
	"strings"
	"time"
)

// Bar is one closed 1-minute kline of one venue. Decimal fields are the exact
// strings Binance sent, so the database numeric keeps Binance's scale just as
// the Python Decimal(k["o"]) path does.
type Bar struct {
	Venue       Venue
	Symbol      string
	OpenTime    time.Time
	CloseTime   time.Time
	Open        string
	High        string
	Low         string
	Close       string
	BaseVolume  string
	QuoteVolume string
	TradeCount  int64
	Source      string
	// ReceivedAt is when this process first held the closed bar. It is not a
	// column: the database's ingested_at default is the stored first-receipt
	// time. Shadow rows carry it so latency after close can be compared.
	ReceivedAt time.Time
}

// Key identifies a bar's row: one venue, one symbol, one minute.
type Key struct {
	Venue  Venue
	Symbol string
	Time   time.Time
}

// Key returns the bar's identity.
func (b Bar) Key() Key { return Key{b.Venue, b.Symbol, b.OpenTime} }

// RESTCloseMargin is how long after a bar's open a REST kline must be before
// it is taken as closed: auto_trader's Upbit REST collector uses the same
// 62 s CANDLE_FINALIZATION_DELAY (minute_candles/upbit_collector.py). The
// websocket path takes only frames Binance marks closed (k.x == true), as
// the Python websocket client does.
const RESTCloseMargin = 62 * time.Second

// minOpen is the earliest bar start the writer contract admits.
var minOpen = time.Date(2000, 1, 1, 0, 0, 0, 0, time.UTC)

var plainDecimal = regexp.MustCompile(`^[0-9]+(\.[0-9]+)?$`)

func ratOf(s string) (*big.Rat, bool) {
	if !plainDecimal.MatchString(s) {
		return nil, false
	}
	r, ok := new(big.Rat).SetString(s)
	return r, ok
}

// ErrInvalidBar marks a kline that would break a crypto_candles_1m CHECK or
// is not a well-formed 1-minute bar. Such a bar is skipped, never written.
var ErrInvalidBar = errors.New("binancebars: invalid bar")

// Validate checks the bar against the table's CHECK constraints and the
// 1-minute shape, so one bad kline cannot fail a whole insert batch.
func (b Bar) Validate() error {
	if _, err := ParseVenue(string(b.Venue)); err != nil || !ValidSymbol(b.Symbol) || b.Source == "" {
		return fmt.Errorf("%w: identity", ErrInvalidBar)
	}
	if b.OpenTime.Before(minOpen) || !b.OpenTime.Equal(b.OpenTime.Truncate(time.Minute)) || !b.CloseTime.Equal(b.OpenTime.Add(time.Minute-time.Millisecond)) {
		return fmt.Errorf("%w: not a 1m interval", ErrInvalidBar)
	}
	o, ok1 := ratOf(b.Open)
	h, ok2 := ratOf(b.High)
	l, ok3 := ratOf(b.Low)
	c, ok4 := ratOf(b.Close)
	_, ok5 := ratOf(b.BaseVolume)
	_, ok6 := ratOf(b.QuoteVolume)
	if !(ok1 && ok2 && ok3 && ok4 && ok5 && ok6) || b.TradeCount < 0 {
		return fmt.Errorf("%w: numeric field", ErrInvalidBar)
	}
	if h.Cmp(l) < 0 || h.Cmp(o) < 0 || h.Cmp(c) < 0 || l.Cmp(o) > 0 || l.Cmp(c) > 0 {
		return fmt.Errorf("%w: OHLC order", ErrInvalidBar)
	}
	return nil
}

// wsKline declares every key Binance sends. encoding/json matches keys
// case-insensitively when no exact field exists, so an undeclared "V" (taker
// buy volume) would overwrite "v" (volume), "Q" would overwrite "q", and "L"
// would land in "l". Declaring them all keeps each value in its own field.
type wsKline struct {
	Start      int64  `json:"t"`
	End        int64  `json:"T"`
	Symbol     string `json:"s"`
	Interval   string `json:"i"`
	FirstTrade int64  `json:"f"`
	LastTrade  int64  `json:"L"`
	Open       string `json:"o"`
	Close      string `json:"c"`
	High       string `json:"h"`
	Low        string `json:"l"`
	Volume     string `json:"v"`
	Trades     *int64 `json:"n"`
	Closed     bool   `json:"x"`
	QuoteVol   string `json:"q"`
	// Taker-buy volumes are read but not written: the Python ingester leaves
	// taker_buy_*_volume NULL and this writer mirrors it.
	TakerBase  string `json:"V"`
	TakerQuote string `json:"Q"`
	Ignore     string `json:"B"`
}

type wsFrame struct {
	Stream string `json:"stream"`
	Data   struct {
		Event     string  `json:"e"`
		EventTime int64   `json:"E"`
		Symbol    string  `json:"s"`
		Kline     wsKline `json:"k"`
	} `json:"data"`
}

// ErrNoTrade marks a closed kline with no trades. The hk 7488 writer
// contract leaves no-trade minutes absent, so such a kline is never written.
var ErrNoTrade = errors.New("binancebars: closed kline has no trades")

// ErrFrame marks a frame that is not a kline_1m event of the expected shape.
var ErrFrame = errors.New("binancebars: unexpected stream frame")

// ParseStreamFrame decodes one combined-stream frame from venue. It returns
// ok=false for a kline that is still forming, and ErrNoTrade for a closed
// kline without trades. subscribed is the set of
// symbols this connection asked for; a frame for any other symbol is an
// error, so a frame can only ever be attributed to the connection's venue.
func ParseStreamFrame(venue Venue, raw []byte, subscribed map[string]bool, receivedAt time.Time) (Bar, bool, error) {
	var f wsFrame
	if err := json.Unmarshal(raw, &f); err != nil {
		return Bar{}, false, fmt.Errorf("%w: json", ErrFrame)
	}
	k := f.Data.Kline
	if f.Data.Event != "kline" || k.Interval != "1m" || k.Symbol != f.Data.Symbol || !subscribed[k.Symbol] ||
		f.Stream != strings.ToLower(k.Symbol)+"@kline_1m" {
		return Bar{}, false, fmt.Errorf("%w: identity", ErrFrame)
	}
	if !k.Closed {
		return Bar{}, false, nil
	}
	if k.Trades == nil {
		return Bar{}, false, fmt.Errorf("%w: missing trade count", ErrFrame)
	}
	if *k.Trades == 0 {
		if !isZero(k.Volume) || !isZero(k.QuoteVol) {
			return Bar{}, false, fmt.Errorf("%w: zero trades with volume", ErrFrame)
		}
		return Bar{}, false, ErrNoTrade
	}
	bar := Bar{
		Venue: venue, Symbol: k.Symbol,
		OpenTime: time.UnixMilli(k.Start).UTC(), CloseTime: time.UnixMilli(k.End).UTC(),
		Open: k.Open, High: k.High, Low: k.Low, Close: k.Close,
		BaseVolume: k.Volume, QuoteVolume: k.QuoteVol, TradeCount: *k.Trades,
		Source: venue.WSSource(), ReceivedAt: receivedAt.UTC(),
	}
	if err := bar.Validate(); err != nil {
		return Bar{}, false, err
	}
	return bar, true, nil
}

// RESTPage is one parsed klines page.
type RESTPage struct {
	// Bars are the closed, traded, valid klines of the page.
	Bars []Bar
	// Rows is the raw row count; paging decides on it, never on len(Bars),
	// so skipped rows cannot end a fill early or pin it in place.
	Rows    int
	Forming int
	NoTrade int
	Invalid int
	// InvalidAt lists the minutes of closed rows that failed to decode or
	// validate. They are not "empty": the runner keeps them for a retry.
	InvalidAt []time.Time
	// Untimed counts rows without a usable open time; no minute of the page
	// can then be called empty.
	Untimed int
	// Next is the minute after the last closed raw row (zero if none).
	Next time.Time
}

// ParseRESTKlines decodes a /api/v3/klines or /fapi/v1/klines array. Only
// klines whose open is at least RESTCloseMargin before observedBefore (read
// before the request was sent) are closed. A closed kline with no trades is
// left absent (hk 7488 writer contract) and a malformed row is skipped; both
// still advance Next so one bad row cannot stop recovery of later minutes.
func ParseRESTKlines(venue Venue, symbol string, raw []byte, observedBefore time.Time) (RESTPage, error) {
	// A top-level null (or anything but an array) is not an empty page:
	// it would otherwise read as "no klines" and mark every minute empty.
	var members []json.RawMessage
	if err := json.Unmarshal(raw, &members); err != nil || members == nil {
		return RESTPage{}, fmt.Errorf("%w: klines json", ErrFrame)
	}
	page := RESTPage{Rows: len(members)}
	for _, member := range members {
		// Each member is decoded on its own, so one member of the wrong
		// JSON type cannot hide its valid siblings. A member that is not an
		// array, or whose open time is null, non-numeric, before 2000 or
		// off the minute grid, cannot be placed: the page is uncertain.
		var row []json.RawMessage
		var start int64
		if json.Unmarshal(member, &row) != nil || len(row) == 0 || string(row[0]) == "null" ||
			json.Unmarshal(row[0], &start) != nil || start < minOpen.UnixMilli() || start%time.Minute.Milliseconds() != 0 {
			page.Invalid++
			page.Untimed++
			continue
		}
		open := time.UnixMilli(start).UTC()
		if open.Add(RESTCloseMargin).After(observedBefore) {
			page.Forming++
			continue
		}
		if next := open.Add(time.Minute); next.After(page.Next) {
			page.Next = next
		}
		var end, trades int64
		var o, h, l, c, v, q string
		decoded := len(row) >= 9 && string(row[8]) != "null"
		for i, dst := range []any{&o, &h, &l, &c, &v, &end, &q, &trades} {
			if decoded && json.Unmarshal(row[i+1], dst) != nil {
				decoded = false
			}
		}
		if !decoded {
			page.Invalid++
			page.InvalidAt = append(page.InvalidAt, open)
			continue
		}
		if trades == 0 {
			// Confirmed no-trade only with zero volumes; a zero count with
			// volume is contradictory and stays unresolved.
			if isZero(v) && isZero(q) {
				page.NoTrade++
			} else {
				page.Invalid++
				page.InvalidAt = append(page.InvalidAt, open)
			}
			continue
		}
		bar := Bar{
			Venue: venue, Symbol: symbol, OpenTime: open, CloseTime: time.UnixMilli(end).UTC(),
			Open: o, High: h, Low: l, Close: c, BaseVolume: v, QuoteVolume: q, TradeCount: trades,
			Source: venue.RESTSource(),
		}
		if bar.Validate() != nil {
			page.Invalid++
			page.InvalidAt = append(page.InvalidAt, open)
			continue
		}
		page.Bars = append(page.Bars, bar)
	}
	return page, nil
}

// isZero reports whether s is a plain decimal equal to zero.
func isZero(s string) bool {
	r, ok := ratOf(s)
	return ok && r.Sign() == 0
}

// ShadowRow is one JSONL line of shadow mode and the fillwire side of the
// compare tool. Field order is fixed by the struct.
type ShadowRow struct {
	Venue       Venue  `json:"venue"`
	Product     string `json:"product"`
	Symbol      string `json:"symbol"`
	TimeUTC     string `json:"time_utc"`
	CloseTime   string `json:"source_event_at"`
	Open        string `json:"open"`
	High        string `json:"high"`
	Low         string `json:"low"`
	Close       string `json:"close"`
	BaseVolume  string `json:"base_volume"`
	QuoteVolume string `json:"quote_volume"`
	TradeCount  int64  `json:"trade_count"`
	Source      string `json:"source"`
	ReceivedAt  string `json:"received_at"`
}

const milliRFC3339 = "2006-01-02T15:04:05.000Z"

// Shadow converts a bar to its JSONL row.
func (b Bar) Shadow() ShadowRow {
	return ShadowRow{
		Venue: b.Venue, Product: b.Venue.Product(), Symbol: b.Symbol,
		TimeUTC:   b.OpenTime.UTC().Format(time.RFC3339),
		CloseTime: b.CloseTime.UTC().Format(milliRFC3339),
		Open:      b.Open, High: b.High, Low: b.Low, Close: b.Close,
		BaseVolume: b.BaseVolume, QuoteVolume: b.QuoteVolume, TradeCount: b.TradeCount,
		Source: b.Source, ReceivedAt: b.ReceivedAt.UTC().Format(milliRFC3339),
	}
}

// Bar parses a shadow row back into a bar.
func (r ShadowRow) Bar() (Bar, error) {
	venue, err := ParseVenue(string(r.Venue))
	if err != nil || r.Product != venue.Product() {
		return Bar{}, fmt.Errorf("%w: shadow venue/product", ErrInvalidBar)
	}
	open, err1 := time.Parse(time.RFC3339, r.TimeUTC)
	end, err2 := time.Parse(time.RFC3339Nano, r.CloseTime)
	received, err3 := time.Parse(time.RFC3339Nano, r.ReceivedAt)
	if err := errors.Join(err1, err2, err3); err != nil {
		return Bar{}, fmt.Errorf("%w: shadow time", ErrInvalidBar)
	}
	b := Bar{
		Venue: venue, Symbol: r.Symbol, OpenTime: open.UTC(), CloseTime: end.UTC(),
		Open: r.Open, High: r.High, Low: r.Low, Close: r.Close,
		BaseVolume: r.BaseVolume, QuoteVolume: r.QuoteVolume, TradeCount: r.TradeCount,
		Source: r.Source, ReceivedAt: received.UTC(),
	}
	return b, b.Validate()
}
