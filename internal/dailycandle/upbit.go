package dailycandle

import (
	"context"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/mgh3326/fillwire/internal/kst"
)

// UpbitHost is the public Upbit REST API; the day-candle read needs no key.
const UpbitHost = "https://api.upbit.com"

// UpbitClient reads GET /v1/candles/days.
type UpbitClient struct {
	Host string
	HTTP *http.Client
	Now  func() time.Time
	// Limiter spaces candle requests (Upbit allows 10/s per IP).
	Limiter *Limiter
}

func (c *UpbitClient) host() string {
	if c.Host == "" {
		return UpbitHost
	}
	return strings.TrimRight(c.Host, "/")
}

// LastClosedUpbitDay is upbit_ohlcv_cache.get_last_closed_bucket_kst("day"):
// the Upbit day bucket D runs 09:00 KST D to 09:00 KST D+1, so the anchor is
// the KST date (minus one before 09:00) and the last closed bucket is the day
// before it.
func LastClosedUpbitDay(now time.Time) string {
	local := now.In(kst.Zone)
	anchor := time.Date(local.Year(), local.Month(), local.Day(), 0, 0, 0, 0, time.UTC)
	if local.Hour() < 9 {
		anchor = anchor.AddDate(0, 0, -1)
	}
	return anchor.AddDate(0, 0, -1).Format("2006-01-02")
}

// Daily is upbit fetch_ohlcv(market, days=n, period="day"): min(max(n,1),200)
// closed candles, sorted by date. The bar date is candle_date_time_kst's
// date. The closed-bucket cutoff is fixed before the request and sent as the
// exclusive "to" bound (the open bucket's start), so a response that finishes
// after the 09:00 KST roll can never carry the still-open day, and the open
// bucket does not use up the requested count.
func (c *UpbitClient) Daily(ctx context.Context, target Target, n int) ([]Bar, error) {
	if err := ValidateHost(c.host()); err != nil {
		return nil, err
	}
	count := min(max(n, 1), 200)
	if err := c.Limiter.Wait(ctx); err != nil {
		return nil, err
	}
	now := time.Now()
	if c.Now != nil {
		now = c.Now()
	}
	lastClosed := LastClosedUpbitDay(now)
	lastClosedDay, _ := time.Parse("2006-01-02", lastClosed)
	// Bucket D starts at 09:00 KST D = 00:00 UTC D; the open bucket is D+1.
	openStart := lastClosedDay.AddDate(0, 0, 1).UTC()
	started := time.Now()
	query := url.Values{}
	query.Set("market", target.Symbol)
	query.Set("count", strconv.Itoa(count))
	query.Set("to", openStart.Format("2006-01-02T15:04:05Z"))
	header := http.Header{}
	header.Set("Accept", "application/json")
	body, _, err := getJSON(ctx, c.HTTP, c.host()+"/v1/candles/days?"+query.Encode(), header)
	if err != nil {
		return nil, err
	}
	var list []map[string]any
	if err := decodeJSON(body, &list); err != nil {
		return nil, err
	}
	rows := make([]rawBar, 0, len(list))
	for _, row := range list {
		label, err := requiredText(row, "candle_date_time_kst")
		if err != nil {
			return nil, err
		}
		if len(label) < 10 {
			return nil, ErrMalformed
		}
		date := label[:10]
		if _, err := time.Parse("2006-01-02", date); err != nil {
			return nil, ErrMalformed
		}
		if date > lastClosed {
			continue
		}
		closeText, err := requiredText(row, "trade_price")
		if err != nil {
			return nil, err
		}
		rows = append(rows, rawBar{
			date:   date,
			open:   optionalText(row["opening_price"]),
			high:   optionalText(row["high_price"]),
			low:    optionalText(row["low_price"]),
			close:  closeText,
			volume: optionalText(row["candle_acc_trade_volume"]),
			value:  optionalText(row["candle_acc_trade_price"]),
		})
	}
	sort.SliceStable(rows, func(i, j int) bool { return rows[i].date < rows[j].date })
	return convert(rows, target, SourceUpbit, started)
}
