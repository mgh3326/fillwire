package tossapi

import (
	"context"
	"encoding/json"
	"errors"
	"net/url"
	"regexp"
)

var sectorID = regexp.MustCompile(`^[A-Za-z0-9_-]{1,40}$`)

// FlowClient exposes only the four market-data reads used by the collector.
type FlowClient struct {
	client *Client
}

// NewFlowClient pins flow requests to the same Toss host as NewClient.
func NewFlowClient(tokens TokenProvider, options ...Option) *FlowClient {
	return &FlowClient{client: NewClient(tokens, options...)}
}

// InvestorRankings reads all three investor groups in one RANKING request.
func (c *FlowClient) InvestorRankings(ctx context.Context) (json.RawMessage, error) {
	return c.client.get(ctx, "/api/v1/rankings/investor-trading", nil)
}

// Sectors reads the full classification in the SECTOR group.
func (c *FlowClient) Sectors(ctx context.Context) (json.RawMessage, error) {
	return c.client.get(ctx, "/api/v1/sectors", nil)
}

// SectorStocks reads Korean constituents in the SECTOR group.
func (c *FlowClient) SectorStocks(ctx context.Context, id string) (json.RawMessage, error) {
	if !sectorID.MatchString(id) {
		return nil, errors.New("toss: invalid sector ID")
	}
	// Broad sectors include the stocks of all descendants and can exceed
	// the ordinary quote response cap.
	const stocksBodyLimit = 4 * 1024 * 1024
	return c.client.getWithLimit(ctx, "/api/v1/sectors/"+id+"/stocks", url.Values{"marketCountry": {"KR"}}, stocksBodyLimit)
}

// SectorRankings reads Korean one-day rankings in the SECTOR_RANKING group.
func (c *FlowClient) SectorRankings(ctx context.Context, kind string) (json.RawMessage, error) {
	if kind != "TOP_GAINERS" && kind != "MARKET_TRADING_AMOUNT" {
		return nil, errors.New("toss: invalid sector ranking type")
	}
	return c.client.get(ctx, "/api/v1/sectors/rankings", url.Values{"type": {kind}, "marketCountry": {"KR"}, "duration": {"1d"}})
}

// Stocks reads the stock master rows used by the symbol collector.
func (c *FlowClient) Stocks(ctx context.Context, symbols []string) (json.RawMessage, error) {
	return c.client.Stocks(ctx, symbols)
}

// Prices reads quote rows used by the symbol collector.
func (c *FlowClient) Prices(ctx context.Context, symbols []string) (json.RawMessage, error) {
	return c.client.Prices(ctx, symbols)
}
