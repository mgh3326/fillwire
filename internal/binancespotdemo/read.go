package binancespotdemo

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"time"
)

const tradePageLimit = 1000

// Trade is one fill of the account.
type Trade struct {
	Symbol          string
	ID              int64
	OrderID         int64
	Price           Decimal
	Quantity        Decimal
	QuoteQuantity   Decimal
	Commission      Decimal
	CommissionAsset string
	Time            time.Time
	IsBuyer         bool
	IsMaker         bool
}

// TradePage is one answer of at most 1000 trades. Complete is false when the
// page is full: more trades may exist.
type TradePage struct {
	Trades   []Trade
	Complete bool
}

// TradesByOrder reads the trades of one exchange order id.
func (c *Client) TradesByOrder(ctx context.Context, symbol string, orderID int64) (TradePage, error) {
	q, err := symbolQuery(symbol)
	if err != nil {
		return TradePage{}, err
	}
	if orderID < 0 {
		return TradePage{}, fmt.Errorf("%w: invalid order id", ErrNotSent)
	}
	q.add("orderId", strconv.FormatInt(orderID, 10))
	return c.trades(ctx, q, symbol, &orderID)
}

// TradesSince reads a symbol's trades from start, oldest first.
func (c *Client) TradesSince(ctx context.Context, symbol string, start time.Time) (TradePage, error) {
	q, err := symbolQuery(symbol)
	if err != nil {
		return TradePage{}, err
	}
	if start.UnixMilli() <= 0 {
		return TradePage{}, fmt.Errorf("%w: invalid start time", ErrNotSent)
	}
	q.add("startTime", strconv.FormatInt(start.UnixMilli(), 10))
	return c.trades(ctx, q, symbol, nil)
}

func (c *Client) trades(ctx context.Context, q query, symbol string, orderID *int64) (TradePage, error) {
	ep := myTradesEndpoint
	q.add("limit", strconv.Itoa(tradePageLimit))
	var rows *[]struct {
		Symbol          string   `json:"symbol"`
		ID              *int64   `json:"id"`
		OrderID         *int64   `json:"orderId"`
		Price           *Decimal `json:"price"`
		Qty             *Decimal `json:"qty"`
		QuoteQty        *Decimal `json:"quoteQty"`
		Commission      *Decimal `json:"commission"`
		CommissionAsset string   `json:"commissionAsset"`
		Time            *int64   `json:"time"`
		IsBuyer         *bool    `json:"isBuyer"`
		IsMaker         *bool    `json:"isMaker"`
	}
	if err := c.read(ctx, ep, q, &rows); err != nil {
		return TradePage{}, err
	}
	if rows == nil {
		return TradePage{}, malformed(ep, "not a list")
	}
	page := TradePage{Trades: make([]Trade, 0, len(*rows)), Complete: len(*rows) < tradePageLimit}
	for _, row := range *rows {
		if row.Symbol != symbol || row.ID == nil || row.OrderID == nil || row.Price == nil || row.Qty == nil ||
			row.QuoteQty == nil || row.Commission == nil || row.CommissionAsset == "" || row.Time == nil ||
			row.IsBuyer == nil || row.IsMaker == nil || (orderID != nil && *row.OrderID != *orderID) {
			return TradePage{}, malformed(ep, "trade row")
		}
		page.Trades = append(page.Trades, Trade{
			Symbol: row.Symbol, ID: *row.ID, OrderID: *row.OrderID, Price: *row.Price, Quantity: *row.Qty,
			QuoteQuantity: *row.QuoteQty, Commission: *row.Commission, CommissionAsset: row.CommissionAsset,
			Time: time.UnixMilli(*row.Time).UTC(), IsBuyer: *row.IsBuyer, IsMaker: *row.IsMaker,
		})
	}
	return page, nil
}

// UID reads the positive integer identifier of the signed Spot Demo account.
func (c *Client) UID(ctx context.Context) (int64, error) {
	var body struct {
		UID json.RawMessage `json:"uid"`
	}
	if err := c.read(ctx, accountEndpoint, nil, &body); err != nil {
		return 0, err
	}
	var uid int64
	if err := json.Unmarshal(body.UID, &uid); err != nil || uid <= 0 {
		return 0, malformed(accountEndpoint, "invalid uid")
	}
	return uid, nil
}

// Balance is one asset of the account.
type Balance struct {
	Free   Decimal
	Locked Decimal
}

// Account reads free and locked amounts by asset.
func (c *Client) Account(ctx context.Context) (map[string]Balance, error) {
	ep := accountEndpoint
	var body struct {
		Balances *[]struct {
			Asset  string   `json:"asset"`
			Free   *Decimal `json:"free"`
			Locked *Decimal `json:"locked"`
		} `json:"balances"`
	}
	if err := c.read(ctx, ep, nil, &body); err != nil {
		return nil, err
	}
	if body.Balances == nil {
		return nil, malformed(ep, "no balances")
	}
	balances := make(map[string]Balance, len(*body.Balances))
	for _, row := range *body.Balances {
		if _, dup := balances[row.Asset]; dup || row.Asset == "" || row.Free == nil || row.Locked == nil {
			return nil, malformed(ep, "balance row")
		}
		balances[row.Asset] = Balance{Free: *row.Free, Locked: *row.Locked}
	}
	return balances, nil
}

// BookTicker is the best bid and ask. It carries no exchange timestamp.
type BookTicker struct {
	Symbol      string
	BidPrice    Decimal
	BidQuantity Decimal
	AskPrice    Decimal
	AskQuantity Decimal
}

// BookTicker reads a symbol's best bid and ask.
func (c *Client) BookTicker(ctx context.Context, symbol string) (BookTicker, error) {
	ep := bookTickerEndpoint
	q, err := symbolQuery(symbol)
	if err != nil {
		return BookTicker{}, err
	}
	var body struct {
		Symbol   string   `json:"symbol"`
		BidPrice *Decimal `json:"bidPrice"`
		BidQty   *Decimal `json:"bidQty"`
		AskPrice *Decimal `json:"askPrice"`
		AskQty   *Decimal `json:"askQty"`
	}
	if err := c.read(ctx, ep, q, &body); err != nil {
		return BookTicker{}, err
	}
	if body.Symbol != symbol || body.BidPrice == nil || body.BidQty == nil || body.AskPrice == nil || body.AskQty == nil {
		return BookTicker{}, malformed(ep, "ticker")
	}
	return BookTicker{Symbol: symbol, BidPrice: *body.BidPrice, BidQuantity: *body.BidQty,
		AskPrice: *body.AskPrice, AskQuantity: *body.AskQty}, nil
}

// ServerTime reads the exchange's clock.
func (c *Client) ServerTime(ctx context.Context) (time.Time, error) {
	var body struct {
		ServerTime *int64 `json:"serverTime"`
	}
	if err := c.read(ctx, timeEndpoint, nil, &body); err != nil {
		return time.Time{}, err
	}
	if body.ServerTime == nil || *body.ServerTime <= 0 {
		return time.Time{}, malformed(timeEndpoint, "serverTime")
	}
	return time.UnixMilli(*body.ServerTime).UTC(), nil
}
