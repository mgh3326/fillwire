package binancefills

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json/jsontext"
	json "encoding/json/v2"
	"errors"
	"math/big"
	"regexp"
	"strconv"
	"strings"
	"time"
)

type product string

const (
	spot product = "spot"
	usdm product = "usdm"
)

type fill struct {
	AccountFingerprint string    `json:"account_fingerprint"`
	Product            product   `json:"product"`
	Symbol             string    `json:"symbol"`
	TradeID            int64     `json:"trade_id"`
	OrderID            int64     `json:"order_id"`
	ClientOrderID      *string   `json:"client_order_id"`
	Side               string    `json:"side"`
	Price              string    `json:"price"`
	Qty                string    `json:"qty"`
	QuoteQty           string    `json:"quote_qty"`
	Commission         string    `json:"commission"`
	CommissionAsset    string    `json:"commission_asset"`
	IsMaker            bool      `json:"is_maker"`
	RealizedPNL        *string   `json:"realized_pnl"`
	PositionSide       *string   `json:"position_side"`
	TradeTime          time.Time `json:"trade_time"`
	ReceivedAt         time.Time `json:"received_at"`
	RawSHA256          string    `json:"raw_sha256"`
}

type tradeEvent struct {
	Status          string  `json:"X"`
	Execution       string  `json:"x"`
	Symbol          string  `json:"s"`
	TradeID         *int64  `json:"t"`
	OrderID         int64   `json:"i"`
	ClientOrderID   *string `json:"c"`
	Side            string  `json:"S"`
	Price           string  `json:"L"`
	Qty             string  `json:"l"`
	QuoteQty        string  `json:"Y"`
	Commission      string  `json:"n"`
	CommissionAsset string  `json:"N"`
	IsMaker         *bool   `json:"m"`
	RealizedPNL     *string `json:"rp"`
	PositionSide    *string `json:"ps"`
	TradeTime       int64   `json:"T"`
}

var (
	errFrame = errors.New("invalid fill frame")
	errEnded = errors.New("user stream ended")
	decimal  = regexp.MustCompile(`^-?[0-9]+(\.[0-9]+)?$`)
)

func sha(raw []byte) string {
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

func parseFrame(p product, raw []byte, fingerprint string, received time.Time) (*fill, error) {
	return parseOrderFrame(p, raw, fingerprint, received, nil)
}

func parseOrderFrame(p product, raw []byte, fingerprint string, received time.Time, onOrder func(accountMode, market, orderID, event string)) (*fill, error) {
	var envelope struct {
		Event jsontext.Value `json:"event"`
	}
	event := jsontext.Value(raw)
	if p == spot {
		if json.Unmarshal(raw, &envelope) != nil || len(envelope.Event) == 0 {
			return nil, errFrame
		}
		event = envelope.Event
	}
	var header struct {
		Type  string         `json:"e"`
		Order jsontext.Value `json:"o"`
	}
	if json.Unmarshal(event, &header) != nil || header.Type == "" {
		return nil, errFrame
	}
	switch {
	case p == spot && header.Type == "executionReport":
	case p == usdm && header.Type == "ORDER_TRADE_UPDATE":
		event = header.Order
	case header.Type == "eventStreamTerminated" || header.Type == "listenKeyExpired":
		return nil, errEnded
	default:
		return nil, nil
	}
	var fields tradeEvent
	if json.Unmarshal(event, &fields) != nil || fields.Execution == "" {
		return nil, errFrame
	}
	if fields.Execution != "TRADE" {
		notifyOrder(p, fields, onOrder)
		return nil, nil
	}
	if fields.TradeID == nil || *fields.TradeID < 0 || fields.OrderID <= 0 || fields.TradeTime <= 0 || fields.IsMaker == nil ||
		fields.Symbol == "" || (fields.Side != "BUY" && fields.Side != "SELL") ||
		!decimal.MatchString(fields.Price) || !decimal.MatchString(fields.Qty) {
		return nil, errFrame
	}
	if p == usdm {
		fields.QuoteQty = multiply(fields.Price, fields.Qty)
	} else {
		fields.RealizedPNL, fields.PositionSide = nil, nil
	}
	// USD-M can omit both commission fields for fee-free fills.
	if p == usdm && fields.Commission == "" && fields.CommissionAsset == "" {
		fields.Commission = "0"
	}
	if !decimal.MatchString(fields.QuoteQty) || !decimal.MatchString(fields.Commission) ||
		(fields.RealizedPNL != nil && !decimal.MatchString(*fields.RealizedPNL)) {
		return nil, errFrame
	}
	// NONE represents no fee asset and satisfies AT's non-empty asset token.
	if p == usdm && fields.CommissionAsset == "" && strings.Trim(fields.Commission, "0.-") == "" {
		fields.CommissionAsset = "NONE"
	}
	if fields.ClientOrderID != nil && *fields.ClientOrderID == "" {
		fields.ClientOrderID = nil
	}
	notifyOrder(p, fields, onOrder)
	return &fill{
		AccountFingerprint: fingerprint, Product: p, Symbol: fields.Symbol,
		TradeID: *fields.TradeID, OrderID: fields.OrderID, ClientOrderID: fields.ClientOrderID,
		Side: fields.Side, Price: fields.Price, Qty: fields.Qty, QuoteQty: fields.QuoteQty,
		Commission: fields.Commission, CommissionAsset: fields.CommissionAsset, IsMaker: *fields.IsMaker,
		RealizedPNL: fields.RealizedPNL, PositionSide: fields.PositionSide,
		TradeTime: time.UnixMilli(fields.TradeTime).UTC(), ReceivedAt: received.UTC(), RawSHA256: sha(raw),
	}, nil
}

func notifyOrder(p product, fields tradeEvent, onOrder func(accountMode, market, orderID, event string)) {
	if onOrder == nil || fields.OrderID <= 0 || fields.Symbol == "" {
		return
	}
	event := fields.Execution
	switch fields.Status {
	case "FILLED", "CANCELED", "REJECTED", "EXPIRED", "EXPIRED_IN_MATCH":
		event = fields.Status
	default:
		if (fields.Execution != "TRADE" && fields.Execution != "CALCULATED") ||
			!decimal.MatchString(fields.Qty) || strings.HasPrefix(fields.Qty, "-") || strings.Trim(fields.Qty, "0.") == "" {
			return
		}
	}
	account, market := "binance_spot", "crypto"
	if p == usdm {
		account, market = "binance_usdm", "crypto_futures"
	}
	onOrder(account, market, strconv.FormatInt(fields.OrderID, 10), event)
}

// USD-M does not publish a per-fill quote quantity. Preserve the full decimal
// scale of the product, including trailing zeroes.
func multiply(price, qty string) string {
	a, _ := new(big.Rat).SetString(price)
	b, _ := new(big.Rat).SetString(qty)
	return a.Mul(a, b).FloatString(scale(price) + scale(qty))
}

func scale(value string) int {
	_, fraction, _ := strings.Cut(value, ".")
	return len(fraction)
}
