package kisread

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"math/rand/v2"
	"net/http"
	"slices"
	"time"
)

type ksdEndpoint struct{ path, tr string }

const ksdPath = "/uapi/domestic-stock/v1/ksdinfo/"

var ksdEndpoints = map[string]ksdEndpoint{
	"dividend":      {ksdPath + "dividend", "HHKDB669102C0"},
	"paidin_capin":  {ksdPath + "paidin-capin", "HHKDB669100C0"},
	"bonus_issue":   {ksdPath + "bonus-issue", "HHKDB669101C0"},
	"purreq":        {ksdPath + "purreq", "HHKDB669103C0"},
	"merger_split":  {ksdPath + "merger-split", "HHKDB669104C0"},
	"rev_split":     {ksdPath + "rev-split", "HHKDB669105C0"},
	"cap_dcrs":      {ksdPath + "cap-dcrs", "HHKDB669106C0"},
	"list_info":     {ksdPath + "list-info", "HHKDB669107C0"},
	"pub_offer":     {ksdPath + "pub-offer", "HHKDB669108C0"},
	"forfeit":       {ksdPath + "forfeit", "HHKDB669109C0"},
	"mand_deposit":  {ksdPath + "mand-deposit", "HHKDB669110C0"},
	"sharehld_meet": {ksdPath + "sharehld-meet", "HHKDB669111C0"},
}

const (
	ksdLiveInterval = time.Second
	ksdHTTPTimeout  = 5 * time.Second
)

// ksdRetryBackoff mirrors auto_trader _MARKET_DATA_THROTTLE_BACKOFF_RANGES:
// two retries with uniform jitter.
var ksdRetryBackoff = [][2]time.Duration{
	{200 * time.Millisecond, 400 * time.Millisecond},
	{400 * time.Millisecond, 800 * time.Millisecond},
}

type ksdResponse struct {
	Output json.RawMessage `json:"output1"`
}

func isKSDEndpoint(path, tr string) bool {
	for _, endpoint := range ksdEndpoints {
		if endpoint.path == path && endpoint.tr == tr {
			return true
		}
	}
	return false
}

func ksdRetryable(err error) bool {
	return errors.Is(err, errReadTransport) || errors.Is(err, errReadResponseUnreadable) || errors.Is(err, errReadRateLimited)
}

// KSD reads one window from the live calendar API.
func (c *Client) KSD(ctx context.Context, kind, from, to string) ([]map[string]any, error) {
	endpoint, ok := ksdEndpoints[kind]
	if c.Mock || !ok {
		return nil, errors.New("kisread: KSD endpoint refused")
	}
	query := map[string]string{"CTS": "", "F_DT": from, "T_DT": to, "SHT_CD": ""}
	switch kind {
	case "dividend":
		query["GB1"], query["HIGH_GB"] = "0", ""
	case "paidin_capin":
		query["GB1"] = "1"
	case "rev_split":
		query["MARKET_GB"] = "0"
	}
	var response ksdResponse
	for attempt := 0; ; attempt++ {
		response = ksdResponse{}
		_, err := c.doRead(ctx, endpoint.path, endpoint.tr, query, false, &response)
		if err == nil {
			break
		}
		if !ksdRetryable(err) || attempt >= len(ksdRetryBackoff) {
			return nil, err
		}
		window := ksdRetryBackoff[attempt]
		backoff := window[0] + time.Duration(rand.Int64N(int64(window[1]-window[0])+1))
		if err := c.pause(ctx, backoff); err != nil {
			return nil, err
		}
	}
	if len(response.Output) == 0 {
		return nil, nil
	}
	var rows []map[string]any
	decoder := json.NewDecoder(bytes.NewReader(response.Output))
	decoder.UseNumber()
	if err := decoder.Decode(&rows); err != nil || rows == nil || slices.ContainsFunc(rows, func(row map[string]any) bool { return row == nil }) {
		return nil, errors.New("kisread: KSD output invalid")
	}
	return rows, nil
}

// NewLiveCachedClient uses the existing read-only Redis token cache path.
func NewLiveCachedClient(appKey, appSecret string, cache *CachedToken) *Client {
	return &Client{AppKey: appKey, AppSecret: appSecret, HTTP: &http.Client{Timeout: ksdHTTPTimeout}, cachedToken: func(ctx context.Context) string {
		token, _ := cache.Token(ctx)
		return token
	}}
}
