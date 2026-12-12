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

// binanceStrategyPrefix starts the registry strategy AT derives for a Binance
// plan row (hk 8793): the issue route and the child both authorize that id.
const binanceStrategyPrefix = "level_plan_e1."

func binanceStrategy(row planRowV2) string { return binanceStrategyPrefix + row.RuleVersion }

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

// binanceRoundingBP bounds how far AT's rounding of the plan's target to the
// symbol's price grid may take the issued target above the plan's, in basis
// points of the target.
const binanceRoundingBP = 100

// binanceChildLimit checks an issued binance_spot_demo intent against the plan
// and returns the price its child is sent at. AT rounds the plan's prices to the
// symbol's grid: a buy limit and a stop down, a target and the protective floor
// up. A reduce intent holds a floor in limit_price_usdt, which AT's child check
// takes as the lowest price it sends at, and the price the order goes at (the
// firing bid, within the floor and the stop or target) in order_price_usdt. A
// replayed intent has no order price; it is sent at the later quote's price.
func (p v3LevelPlan) binanceChildLimit(in levelIssuedIntent, leg string, price int64, fresh bool, now time.Time) (int64, bool) {
	limit := in.Limit
	if in.Expires.After(p.Expires) || in.Expires.After(now.Add(upbitIntentLife)) ||
		in.Size.Cmp(p.size) > 0 || limit <= 0 {
		return 0, false
	}
	switch leg {
	case "entry":
		// AT prices a buy at or below the plan's entry, and orders at that price.
		return limit, limit <= p.Buy && (in.OrderPrice == nil || *in.OrderPrice == limit)
	case "target":
		// The floor and the ceiling of a target leg are both the target.
		return limit, limit >= p.Target && limit <= p.Target+p.Target*binanceRoundingBP/10_000 &&
			(in.OrderPrice == nil || *in.OrderPrice == limit)
	case "stop":
		// The floor is the plan's lower bound; the order goes at the firing bid
		// lifted to the floor, and never above the stop.
		order := max(price, limit)
		return order, limit >= p.Buy && limit <= p.Stop && order <= p.Stop &&
			(!fresh || in.OrderPrice == nil || *in.OrderPrice == order)
	}
	return 0, false
}
