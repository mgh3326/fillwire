package tossapi

import (
	"context"
	"encoding/json"
	"errors"
	"net/url"
	"regexp"
)

var sectorID = regexp.MustCompile(`^[A-Za-z0-9_-]{1,40}$`)

// InvestorRankings reads all three investor groups in one RANKING request.
func (c *Client) InvestorRankings(ctx context.Context) (json.RawMessage, error) {
	return c.get(ctx, "/api/v1/rankings/investor-trading", nil)
}

// Sectors reads the full classification in the SECTOR group.
func (c *Client) Sectors(ctx context.Context) (json.RawMessage, error) {
	return c.get(ctx, "/api/v1/sectors", nil)
}

// SectorStocks reads Korean constituents in the SECTOR group.
func (c *Client) SectorStocks(ctx context.Context, id string) (json.RawMessage, error) {
	if !sectorID.MatchString(id) {
		return nil, errors.New("toss: invalid sector ID")
	}
	// Broad sectors include the stocks of all descendants and can exceed
	// the ordinary quote response cap.
	const stocksBodyLimit = 4 * 1024 * 1024
	return c.getWithLimit(ctx, "/api/v1/sectors/"+id+"/stocks", url.Values{"marketCountry": {"KR"}}, stocksBodyLimit)
}

// SectorRankings reads Korean one-day rankings in the SECTOR_RANKING group.
func (c *Client) SectorRankings(ctx context.Context, kind string) (json.RawMessage, error) {
	if kind != "TOP_GAINERS" && kind != "MARKET_TRADING_AMOUNT" {
		return nil, errors.New("toss: invalid sector ranking type")
	}
	return c.get(ctx, "/api/v1/sectors/rankings", url.Values{"type": {kind}, "marketCountry": {"KR"}, "duration": {"1d"}})
}
