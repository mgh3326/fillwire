package stratruncmd

import (
	"encoding/json"
	"errors"
	"math/big"
	"strconv"
	"strings"
	"time"

	upbitexec "github.com/mgh3326/fillwire/internal/exec/upbit"
)

// What the v3 level plan runner needs for the Binance Spot Demo (hk 8794): USDT
// prices as exact 1e-8 units, and the books auto_trader's collector writes to
// Redis (scripts/binance_spot_demo_streams.py, hk 6067).

const (
	usdtPerUnit  = 100_000_000
	maxUSDTUnits = 100_000_000_000_000_000 // 1e9 USDT
)

// usdtUnits reads a plain USDT price such as "67000.01000000" as 1e-8 units, or
// 0. A price with more than eight decimals, or in exponent form, is not read.
func usdtUnits(s string) int64 {
	r := positive(s)
	if r == nil {
		return 0
	}
	scaled := new(big.Rat).Mul(r, big.NewRat(usdtPerUnit, 1))
	if !scaled.IsInt() || !scaled.Num().IsInt64() || scaled.Num().Int64() > maxUSDTUnits {
		return 0
	}
	return scaled.Num().Int64()
}

// usdtPrice reads a plan or intent price field.
func usdtPrice(s *string) (int64, bool) {
	if s == nil {
		return 0, false
	}
	n := usdtUnits(*s)
	return n, n > 0
}

// formatUSDT is the shortest plain decimal of 1e-8 USDT units.
func formatUSDT(units int64) string {
	whole, frac := units/usdtPerUnit, units%usdtPerUnit
	text := strconv.FormatInt(whole, 10)
	if frac == 0 {
		return text
	}
	digits := strconv.FormatInt(frac+usdtPerUnit, 10)[1:]
	return text + "." + strings.TrimRight(digits, "0")
}

// decodeBinanceBook reads one entry of book:binance_spot_demo:<symbol>. The
// collector writes ts_received_ms, a kind and the parsed record as json. Only
// bookticker entries carry the touch; depth and trade entries are skipped.
func decodeBinanceBook(symbol string, values map[string]any) (feedEvent, error) {
	get := func(k string) string {
		v, _ := values[k].(string)
		return v
	}
	if get("kind") != "bookticker" {
		return feedEvent{}, nil
	}
	received, err := strconv.ParseInt(get("ts_received_ms"), 10, 64)
	var record struct {
		Kind   string `json:"kind"`
		Symbol string `json:"symbol"`
		Bid    string `json:"bid"`
		BidQty string `json:"bid_qty"`
		Ask    string `json:"ask"`
		AskQty string `json:"ask_qty"`
	}
	if err != nil || received <= 0 || json.Unmarshal([]byte(get("json")), &record) != nil ||
		record.Kind != "bookticker" || record.Symbol != symbol {
		return feedEvent{}, errors.New("invalid Binance book entry")
	}
	at := time.UnixMilli(received)
	event, err := checkedBook(Instrument{binanceMarket, binanceFeedVenue, symbol}, at, record.Bid, record.Ask)
	if err != nil {
		return feedEvent{}, err
	}
	event.bookReceived = at.UTC()
	// A size that cannot be read exactly stays zero, so it never fires a leg.
	event.bookBidSize, _ = upbitexec.ParseQty(record.BidQty)
	event.bookAskSize, _ = upbitexec.ParseQty(record.AskQty)
	return event, nil
}
