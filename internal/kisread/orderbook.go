package kisread

import (
	"context"
	"encoding/json"
	"errors"
	"math/big"
	"strconv"
	"strings"
	"time"

	"github.com/mgh3326/fillwire/internal/kismockread"
	"github.com/mgh3326/fillwire/internal/kst"
	"github.com/mgh3326/fillwire/internal/netpolicy"
)

const (
	orderbookPath = "/uapi/domestic-stock/v1/quotations/inquire-asking-price-exp-ccn"
	orderbookTR   = "FHKST01010200"
	// BookClockSkew is the KIS mock executor's fixed broker-clock tolerance.
	BookClockSkew = 2 * time.Second
)

var (
	ErrBookRead    = errors.New("quote_read_failed")
	ErrBookLevel   = errors.New("invalid_level")
	ErrBookNoAsk   = errors.New("best_ask_missing")
	ErrBookNoBid   = errors.New("best_bid_missing")
	ErrBookCrossed = errors.New("crossed_book")
	ErrBookTime    = errors.New("no_book_time")
	ErrBookAhead   = errors.New("quote_ahead")
)

// Orderbook is the best occupied KRX bid/ask in whole won and the broker's
// quote acceptance time. Receipt time never substitutes for acceptance time.
type Orderbook struct {
	Bid, Ask int64
	At       time.Time
}

// NewMockOrderbookClient uses the existing VTS request budget and the mock
// app-key-specific token cache. It has no token issuance path.
func NewMockOrderbookClient(appKey, appSecret, redisURL string) (*Client, error) {
	if strings.TrimSpace(appKey) == "" || strings.TrimSpace(appSecret) == "" ||
		strings.ContainsAny(appKey+appSecret, "\r\n") || netpolicy.ValidateRedisURL(redisURL) != nil {
		return nil, ErrBookRead
	}
	getter, err := kismockread.NewRedisGETClient(redisURL)
	if err != nil {
		return nil, ErrBookRead
	}
	key, err := kismockread.TokenCacheKey(kismockread.MockBaseURL, appKey)
	if err != nil {
		return nil, ErrBookRead
	}
	return &Client{
		Mock: true, AppKey: appKey, AppSecret: appSecret,
		HTTP: kismockread.NewPinnedHTTPClient(nil, time.Second),
		cachedToken: func(ctx context.Context) string {
			token, _ := kismockread.LoadCachedToken(ctx, getter, key, time.Now())
			return token
		},
	}, nil
}

// MockOrderbook makes one VTS GET for a KRX symbol. A stale response retains
// its original timestamp for the caller's decision-time freshness check.
func (c *Client) MockOrderbook(ctx context.Context, symbol string, now func() time.Time) (Orderbook, error) {
	if !c.Mock || len(symbol) != 6 || !digits(symbol) {
		return Orderbook{}, ErrBookRead
	}
	var reply struct {
		Book    map[string]json.RawMessage `json:"output1"`
		Details map[string]json.RawMessage `json:"output2"`
	}
	err := c.Read(ctx, orderbookPath, orderbookTR, map[string]string{
		"FID_COND_MRKT_DIV_CODE": "J",
		"FID_INPUT_ISCD":         symbol,
	}, &reply)
	if err != nil {
		return Orderbook{}, ErrBookRead
	}
	received := now()
	ask, err := bestLevel(reply.Book, "ask")
	if err != nil {
		return Orderbook{}, err
	}
	bid, err := bestLevel(reply.Book, "bid")
	if err != nil {
		return Orderbook{}, err
	}
	switch {
	case ask == 0:
		return Orderbook{}, ErrBookNoAsk
	case bid == 0:
		return Orderbook{}, ErrBookNoBid
	case bid >= ask:
		return Orderbook{}, ErrBookCrossed
	}
	at, err := bookTime(reply.Book, reply.Details, received)
	if err != nil {
		return Orderbook{}, err
	}
	return Orderbook{Bid: bid, Ask: ask, At: at}, nil
}

func bestLevel(fields map[string]json.RawMessage, side string) (int64, error) {
	var best int64
	for i := 1; i <= 10; i++ {
		index := strconv.Itoa(i)
		priceText := fieldText(fields[side+"p"+index])
		qty := fields[side+"p_rsqn"+index]
		if len(qty) == 0 || string(qty) == "null" {
			qty = fields[side+"p"+index+"_rsqn"]
		}
		qtyText := fieldText(qty)
		price, qtyValue := decimal(priceText), decimal(qtyText)
		if emptyLevelField(priceText, price) && emptyLevelField(qtyText, qtyValue) {
			continue
		}
		if price == nil || !price.IsInt() || !price.Num().IsInt64() || price.Sign() <= 0 ||
			qtyValue == nil || qtyValue.Sign() < 0 {
			return 0, ErrBookLevel
		}
		if qtyValue.Sign() == 0 {
			continue
		}
		won := price.Num().Int64()
		if best == 0 || (side == "ask" && won < best) || (side == "bid" && won > best) {
			best = won
		}
	}
	return best, nil
}

func fieldText(raw json.RawMessage) string {
	if len(raw) == 0 || string(raw) == "null" {
		return ""
	}
	var value string
	if json.Unmarshal(raw, &value) == nil {
		return strings.TrimSpace(value)
	}
	return string(raw)
}

func decimal(text string) *big.Rat {
	// Accept decimal strings and JSON numbers while bounding exponent work.
	if len(text) > 32 || strings.ContainsAny(text, "eExXbBoO/_") {
		return nil
	}
	value, _ := new(big.Rat).SetString(text)
	return value
}

func emptyLevelField(text string, value *big.Rat) bool {
	return text == "" || (value != nil && value.Sign() == 0)
}

func bookTime(book, details map[string]json.RawMessage, received time.Time) (time.Time, error) {
	hour := fieldText(book["aspr_acpt_hour"])
	date := fieldText(book["stck_bsop_date"])
	otherDate := fieldText(details["stck_bsop_date"])
	if date != "" && otherDate != "" && date != otherDate {
		return time.Time{}, ErrBookTime
	}
	if date == "" {
		date = otherDate
	}
	inferred := date == ""
	if inferred {
		date = received.In(kst.Zone).Format("20060102")
	}
	if len(date) != 8 || len(hour) != 6 || !digits(date) || !digits(hour) {
		return time.Time{}, ErrBookTime
	}
	candidate, err := time.ParseInLocation("20060102150405", date+hour, kst.Zone)
	if err != nil {
		return time.Time{}, ErrBookTime
	}
	if inferred && candidate.After(received.Add(BookClockSkew)) {
		candidate = candidate.AddDate(0, 0, -1)
	}
	if candidate.After(received.Add(BookClockSkew)) {
		return time.Time{}, ErrBookAhead
	}
	return candidate, nil
}

func digits(text string) bool {
	for _, digit := range text {
		if digit < '0' || digit > '9' {
			return false
		}
	}
	return true
}
