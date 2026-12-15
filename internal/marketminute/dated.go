package marketminute

import (
	"context"
	"net/url"
	"strings"
	"time"

	"github.com/mgh3326/fillwire/internal/kst"
)

const (
	DomesticDatedTR   = "FHKST03010230"
	domesticDatedPath = "/uapi/domestic-stock/v1/quotations/inquire-time-dailychartprice"
)

// FetchDomesticDatedPage reads one page. A retry must take a separate rate
// slot, so this method never retries internally. The cursor is inclusive.
// admit runs immediately before sending, after credentials are ready.
func (c *Client) FetchDomesticDatedPage(ctx context.Context, target Target, cursor time.Time, admit func(context.Context) error) FetchResult {
	market := "J"
	switch target.Venue {
	case "KRX":
	case "NTX":
		market = "NX"
	default:
		return FetchResult{Err: ErrMalformedResponse}
	}
	if target.Market != "kr" || target.validate() != nil || cursor.IsZero() {
		return FetchResult{Err: ErrMalformedResponse}
	}
	if err := ValidateHost(c.host()); err != nil {
		return FetchResult{Err: err}
	}
	symbol := target.Symbol
	if len(symbol) < 6 {
		symbol = strings.Repeat("0", 6-len(symbol)) + symbol
	}
	local := cursor.In(kst.Zone)
	query := url.Values{
		"FID_COND_MRKT_DIV_CODE": {market},
		"FID_INPUT_ISCD":         {symbol},
		"FID_INPUT_HOUR_1":       {local.Format("150405")},
		"FID_INPUT_DATE_1":       {local.Format("20060102")},
		"FID_PW_DATA_INCU_YN":    {"N"},
		"FID_FAKE_TICK_INCU_YN":  {""},
		"FID_ETC_CLS_CODE":       {""},
	}
	result, _ := c.fetchOnce(ctx, target, query, domesticDatedPath, DomesticDatedTR, admit)
	return result
}

// FetchDomesticMinutePage reads the same-day chart with an inclusive cursor.
func (c *Client) FetchDomesticMinutePage(ctx context.Context, target Target, cursor time.Time, admit func(context.Context) error) FetchResult {
	if target.Market != "kr" || target.validate() != nil || cursor.IsZero() {
		return FetchResult{Err: ErrMalformedResponse}
	}
	if err := ValidateHost(c.host()); err != nil {
		return FetchResult{Err: err}
	}
	query, path, tr := minuteRequest(target, cursor)
	result, _ := c.fetchOnce(ctx, target, query, path, tr, admit)
	return result
}
