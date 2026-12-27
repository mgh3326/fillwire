package sink

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
)

const holdingsRefreshPath = "/trading/api/holdings/refresh"
const tossOrderDonePath = "/trading/api/execution-ledger/toss/orders/done"

type TossOrderDone struct {
	OrderID string `json:"order_id"`
	Event   string `json:"event"`
}

// BookTossOrder marks one completed Toss order for execution-ledger booking.
// It uses the ingest origin, credential and no-redirect transport.
func (c *Client) BookTossOrder(ctx context.Context, order TossOrderDone) error {
	endpoint, err := url.ParseRequestURI(c.url)
	if err != nil {
		return errors.New("sink: invalid Toss order-done origin")
	}
	target := url.URL{Scheme: endpoint.Scheme, Host: endpoint.Host, Path: tossOrderDonePath}
	body, err := json.Marshal(order)
	if err != nil {
		return errors.New("sink: could not encode Toss order-done request")
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, target.String(), bytes.NewReader(body))
	if err != nil {
		return errors.New("sink: could not create Toss order-done request")
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set(c.tokenHeader, c.token)
	response, err := c.httpClient.Do(req)
	if err != nil {
		return errors.New("sink: Toss order-done network failure")
	}
	defer response.Body.Close()
	if response.StatusCode < http.StatusOK || response.StatusCode >= http.StatusMultipleChoices {
		return &HTTPStatusError{StatusCode: response.StatusCode}
	}
	return nil
}

type HoldingsRefresh struct {
	AccountMode string `json:"account_mode"`
	Market      string `json:"market"`
	Reason      string `json:"reason"`
	EventRef    string `json:"event_ref,omitempty"`
}

// RefreshHoldings uses the same validated origin, credential and no-redirect
// transport as ingestion. The route has no dependency on the ingest URL path.
func (c *Client) RefreshHoldings(ctx context.Context, signal HoldingsRefresh) error {
	endpoint, err := url.ParseRequestURI(c.url)
	if err != nil {
		return errors.New("sink: invalid holdings refresh origin")
	}
	target := url.URL{Scheme: endpoint.Scheme, Host: endpoint.Host, Path: holdingsRefreshPath}
	body, err := json.Marshal(signal)
	if err != nil {
		return errors.New("sink: could not encode holdings refresh request")
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, target.String(), bytes.NewReader(body))
	if err != nil {
		return errors.New("sink: could not create holdings refresh request")
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set(c.tokenHeader, c.token)
	response, err := c.httpClient.Do(req)
	if err != nil {
		return errors.New("sink: holdings refresh network failure")
	}
	defer response.Body.Close()
	if response.StatusCode < http.StatusOK || response.StatusCode >= http.StatusMultipleChoices {
		return &HTTPStatusError{StatusCode: response.StatusCode}
	}
	return nil
}
