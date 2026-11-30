package dailycandle

import (
	"context"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	// The distroless image has no zoneinfo; embed it for America/New_York.
	_ "time/tzdata"
)

// YahooHost serves the chart API that yfinance.download reads.
const YahooHost = "https://query2.finance.yahoo.com"

// Eastern is the XNYS exchange time zone.
var Eastern = func() *time.Location {
	location, err := time.LoadLocation("America/New_York")
	if err != nil {
		panic("dailycandle: embedded tzdata lacks America/New_York")
	}
	return location
}()

// YahooClient reads the v8 chart API with interval=1d, which is what
// yahoo.fetch_ohlcv(ticker, days=n, period="day", empty_ok=True) downloads
// (yf.download, auto_adjust=False): the raw close, no adjusted close kept.
type YahooClient struct {
	Host      string
	HTTP      *http.Client
	Now       func() time.Time
	UserAgent string
}

func (c *YahooClient) host() string {
	if c.Host == "" {
		return YahooHost
	}
	return strings.TrimRight(c.Host, "/")
}

func (c *YahooClient) now() time.Time {
	if c.Now != nil {
		return c.Now()
	}
	return time.Now()
}

// LastClosedNYSEDay is get_last_closed_bucket_nyse("day") without a holiday
// list: the newest weekday whose 16:00 ET close is at or before now. A
// holiday picked here has no Yahoo row, so the kept set is the same; an early
// close (13:00 ET) is treated as 16:00, which only matters for a run between
// the two (the scheduled run is 22:00 UTC).
func LastClosedNYSEDay(now time.Time) string {
	local := now.In(Eastern)
	day := time.Date(local.Year(), local.Month(), local.Day(), 0, 0, 0, 0, Eastern)
	for range 10 {
		closeAt := time.Date(day.Year(), day.Month(), day.Day(), 16, 0, 0, 0, Eastern)
		if day.Weekday() != time.Saturday && day.Weekday() != time.Sunday && !closeAt.After(now) {
			return day.Format("2006-01-02")
		}
		day = day.AddDate(0, 0, -1)
	}
	return day.Format("2006-01-02")
}

// Daily returns at most n closed daily bars, source yahoo_fallback, value
// close*volume and adj_close NULL.
func (c *YahooClient) Daily(ctx context.Context, target Target, n int) ([]Bar, error) {
	if err := ValidateHost(c.host()); err != nil {
		return nil, err
	}
	if n < 1 {
		return nil, ErrMalformed
	}
	started := time.Now()
	now := c.now()
	// end = UTC date + 1 day, start = end - 2n days, as dates in the exchange
	// zone (yfinance localises a date bound to the exchange time zone).
	utc := now.UTC()
	endDay := time.Date(utc.Year(), utc.Month(), utc.Day(), 0, 0, 0, 0, Eastern).AddDate(0, 0, 1)
	startDay := endDay.AddDate(0, 0, -2*n)
	query := url.Values{}
	query.Set("period1", strconv.FormatInt(startDay.Unix(), 10))
	query.Set("period2", strconv.FormatInt(endDay.Unix(), 10))
	query.Set("interval", "1d")
	query.Set("includePrePost", "false")
	query.Set("events", "div,splits,capitalGains")
	header := http.Header{}
	agent := c.UserAgent
	if agent == "" {
		agent = "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0 Safari/537.36"
	}
	header.Set("User-Agent", agent)
	header.Set("Accept", "application/json")
	ticker := url.PathEscape(strings.ReplaceAll(target.Symbol, ".", "-"))
	body, _, err := getJSON(ctx, c.HTTP, c.host()+"/v8/finance/chart/"+ticker+"?"+query.Encode(), header)
	if err != nil {
		return nil, err
	}
	var payload struct {
		Chart struct {
			Result []struct {
				Timestamp  []int64 `json:"timestamp"`
				Indicators struct {
					Quote []struct {
						Open   []any `json:"open"`
						High   []any `json:"high"`
						Low    []any `json:"low"`
						Close  []any `json:"close"`
						Volume []any `json:"volume"`
					} `json:"quote"`
				} `json:"indicators"`
			} `json:"result"`
		} `json:"chart"`
	}
	if err := decodeJSON(body, &payload); err != nil {
		return nil, err
	}
	if len(payload.Chart.Result) == 0 {
		return nil, nil
	}
	result := payload.Chart.Result[0]
	if len(result.Indicators.Quote) == 0 {
		return nil, nil
	}
	quote := result.Indicators.Quote[0]
	at := func(values []any, index int) *string {
		if index >= len(values) {
			return nil
		}
		return optionalText(values[index])
	}
	var rows []rawBar
	for index, stamp := range result.Timestamp {
		closeText := at(quote.Close, index)
		if closeText == nil {
			continue // yfinance drops rows without prices
		}
		volume := at(quote.Volume, index)
		rows = append(rows, rawBar{
			date:  time.Unix(stamp, 0).In(Eastern).Format("2006-01-02"),
			open:  at(quote.Open, index),
			high:  at(quote.High, index),
			low:   at(quote.Low, index),
			close: *closeText,
			// fetch_us_daily_yahoo_fallback: volume = float(volume or 0.0).
			volume: volume,
		})
	}
	// .tail(days) on the raw frame, then the closed-session filter.
	if len(rows) > n {
		rows = rows[len(rows)-n:]
	}
	lastClosed := LastClosedNYSEDay(now)
	kept := rows[:0]
	for _, row := range rows {
		if row.date <= lastClosed {
			kept = append(kept, row)
		}
	}
	return convert(kept, target, SourceYahooFallback, started)
}
