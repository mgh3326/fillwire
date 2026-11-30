package dailycandle

import (
	"context"
	"errors"
	"math/rand/v2"
	"net/http"
	"net/url"
	"strings"
	"time"
)

// KIS daily transactions, as auto_trader's constants name them.
const (
	KISLiveHost      = "https://openapi.koreainvestment.com:9443"
	kisDomesticPath  = "/uapi/domestic-stock/v1/quotations/inquire-daily-itemchartprice"
	kisDomesticTR    = "FHKST03010100"
	kisOverseasPath  = "/uapi/overseas-price/v1/quotations/dailyprice"
	kisOverseasTR    = "HHDFS76240000"
	kisRateLimitCode = "EGW00201"
	kisPerCallDays   = 150
	kisUSMaxPages    = 20
)

var (
	kisTokenExpired   = map[string]bool{"EGW00123": true, "EGW00121": true}
	kisDailyRequired  = []string{"stck_bsop_date", "stck_oprc", "stck_hgpr", "stck_lwpr", "stck_clpr", "acml_vol", "acml_tr_pbmn"}
	kisOverseasExcode = map[string]string{"NASD": "NAS", "NYSE": "NYS", "AMEX": "AMS"}
	// kisThrottleBackoff mirrors the bounded EGW00201 retries of
	// _request_with_token_retry: two retries with jitter.
	kisThrottleBackoff = [][2]time.Duration{{500 * time.Millisecond, time.Second}, {time.Second, 2 * time.Second}}
)

// KISClient reads the two KIS daily-chart GET transactions. It never issues a
// token and allows no other path.
type KISClient struct {
	Token     TokenSource
	Reject    func(context.Context, string) error
	AppKey    string
	AppSecret string
	Host      string
	HTTP      *http.Client
	Sleep     func(context.Context, time.Duration) error
	// Limiter is the process-wide KIS request budget, taken per request.
	Limiter *Limiter
}

func (c *KISClient) host() string {
	if c.Host == "" {
		return KISLiveHost
	}
	return strings.TrimRight(c.Host, "/")
}

// AwaitReplacement is the Reject of a read-only cached token (the Redis key
// another process owns): after KIS rejects a token, it waits up to timeout,
// reading the cache every interval, for a token different from the rejected
// one, so the single retry never presents the rejected token again. It never
// writes, refreshes or issues. No replacement in time is ErrTokenUnavailable.
func AwaitReplacement(token TokenSource, timeout, interval time.Duration, sleep func(context.Context, time.Duration) error) func(context.Context, string) error {
	if sleep == nil {
		sleep = func(ctx context.Context, delay time.Duration) error { return sleepCtx(ctx, nil, delay) }
	}
	return func(ctx context.Context, rejected string) error {
		for waited := time.Duration(0); ; waited += interval {
			if current, err := token(ctx); err == nil && current != "" && current != rejected {
				return nil
			}
			if waited >= timeout {
				return ErrTokenUnavailable
			}
			if err := sleep(ctx, interval); err != nil {
				return err
			}
		}
	}
}

// KRDaily is inquire_daily_itemchartprice_unclamped(code, market="J", n,
// adj=True, period="D", end_date=today_kst()): 150-day windows walked back
// until n rows, then the newest n unique dates.
func (c *KISClient) KRDaily(ctx context.Context, target Target, n int, runDate time.Time) ([]Bar, error) {
	if n < 1 {
		return nil, ErrMalformed
	}
	started := time.Now()
	code := target.Symbol
	if len(code) < 6 {
		code = strings.Repeat("0", 6-len(code)) + code
	}
	end := time.Date(runDate.Year(), runDate.Month(), runDate.Day(), 0, 0, 0, 0, time.UTC)
	var rows []rawBar
	for len(rows) < n {
		start := end.AddDate(0, 0, -kisPerCallDays)
		query := url.Values{}
		query.Set("FID_COND_MRKT_DIV_CODE", "J")
		query.Set("FID_INPUT_ISCD", code)
		query.Set("FID_PERIOD_DIV_CODE", "D")
		query.Set("FID_ORG_ADJ_PRC", "0")
		query.Set("FID_INPUT_DATE_1", start.Format("20060102"))
		query.Set("FID_INPUT_DATE_2", end.Format("20060102"))
		chunk, err := c.get(ctx, kisDomesticPath, kisDomesticTR, query)
		if err != nil {
			return nil, err
		}
		if len(chunk) == 0 {
			break
		}
		oldest := ""
		for _, row := range chunk {
			for _, field := range kisDailyRequired {
				if _, ok := jsonText(row[field]); !ok {
					return nil, ErrMalformed
				}
			}
			raw, _ := jsonText(row["stck_bsop_date"])
			date, ok := yyyymmdd(raw)
			if !ok {
				return nil, ErrMalformed
			}
			if oldest == "" || raw < oldest {
				oldest = raw
			}
			closeText, _ := jsonText(row["stck_clpr"])
			rows = append(rows, rawBar{
				date:   date,
				open:   optionalText(row["stck_oprc"]),
				high:   optionalText(row["stck_hgpr"]),
				low:    optionalText(row["stck_lwpr"]),
				close:  closeText,
				volume: optionalText(row["acml_vol"]),
				value:  optionalText(row["acml_tr_pbmn"]),
			})
		}
		oldestDay, _ := time.Parse("20060102", oldest)
		end = oldestDay.AddDate(0, 0, -1)
	}
	return convert(lastByDate(rows, n), target, SourceKIS, started)
}

// USDaily is inquire_overseas_daily_price_unclamped(symbol, exchange, n,
// period="D", max_iterations=20, adjusted=True). The frame has no value
// column, so value is close*volume.
func (c *KISClient) USDaily(ctx context.Context, target Target, n int) ([]Bar, error) {
	excd, ok := kisOverseasExcode[target.Partition]
	if !ok || n < 1 {
		return nil, ErrMalformed
	}
	started := time.Now()
	var rows []rawBar
	oldest := ""
	for page := 0; len(rows) < n && page < kisUSMaxPages; page++ {
		bymd := ""
		if oldest != "" {
			day, err := time.Parse("20060102", oldest)
			if err == nil {
				bymd = day.AddDate(0, 0, -1).Format("20060102")
			}
		}
		query := url.Values{}
		query.Set("AUTH", "")
		query.Set("EXCD", excd)
		query.Set("SYMB", strings.ReplaceAll(target.Symbol, ".", "/"))
		query.Set("GUBN", "0")
		query.Set("BYMD", bymd)
		query.Set("MODP", "1")
		chunk, err := c.get(ctx, kisOverseasPath, kisOverseasTR, query)
		if err != nil {
			return nil, err
		}
		if len(chunk) == 0 {
			break
		}
		for _, row := range chunk {
			raw, _ := jsonText(row["xymd"])
			date, ok := yyyymmdd(raw)
			if !ok {
				return nil, ErrMalformed
			}
			if oldest == "" || raw < oldest {
				oldest = raw
			}
			closeText, err := requiredText(row, "clos")
			if err != nil {
				return nil, err
			}
			rows = append(rows, rawBar{
				date:   date,
				open:   optionalText(row["open"]),
				high:   optionalText(row["high"]),
				low:    optionalText(row["low"]),
				close:  closeText,
				volume: optionalText(row["tvol"]),
			})
		}
	}
	return convert(lastByDate(rows, n), target, SourceKIS, started)
}

// get performs one KIS GET with one token retry and the bounded EGW00201
// retries, and returns output2 (or output when output2 is empty).
func (c *KISClient) get(ctx context.Context, path, tr string, query url.Values) ([]map[string]any, error) {
	if err := ValidateHost(c.host()); err != nil {
		return nil, err
	}
	tokenRetried := false
	throttled := 0
	for {
		rows, presented, err := c.getOnce(ctx, path, tr, query)
		switch {
		case errors.Is(err, errTokenExpired) && !tokenRetried:
			tokenRetried = true
			if c.Reject != nil {
				if rejectErr := c.Reject(ctx, presented); rejectErr != nil {
					return nil, ErrTokenUnavailable
				}
			}
			continue
		case errors.Is(err, errTokenExpired):
			return nil, ErrTokenUnavailable
		case errors.Is(err, ErrRateLimited) && throttled < len(kisThrottleBackoff):
			window := kisThrottleBackoff[throttled]
			throttled++
			delay := window[0] + time.Duration(rand.Int64N(int64(window[1]-window[0])+1))
			if sleepErr := c.sleep(ctx, delay); sleepErr != nil {
				return nil, sleepErr
			}
			continue
		}
		return rows, err
	}
}

func (c *KISClient) sleep(ctx context.Context, delay time.Duration) error {
	if c.Sleep != nil {
		return c.Sleep(ctx, delay)
	}
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func (c *KISClient) getOnce(ctx context.Context, path, tr string, query url.Values) ([]map[string]any, string, error) {
	if err := c.Limiter.Wait(ctx); err != nil {
		return nil, "", err
	}
	if c.Token == nil {
		return nil, "", ErrTokenUnavailable
	}
	token, err := c.Token(ctx)
	if err != nil || token == "" || strings.ContainsAny(token, "\r\n") {
		return nil, "", ErrTokenUnavailable
	}
	if c.AppKey == "" || c.AppSecret == "" || strings.ContainsAny(c.AppKey+c.AppSecret, "\r\n") {
		return nil, token, ErrTokenUnavailable
	}
	header := http.Header{}
	header.Set("content-type", "application/json; charset=utf-8")
	header.Set("authorization", "Bearer "+token)
	header.Set("appkey", c.AppKey)
	header.Set("appsecret", c.AppSecret)
	header.Set("tr_id", tr)
	header.Set("custtype", "P")
	body, _, err := getJSON(ctx, c.HTTP, c.host()+path+"?"+query.Encode(), header)
	var envelope struct {
		RTCD    string `json:"rt_cd"`
		MsgCD   string `json:"msg_cd"`
		Output  any    `json:"output"`
		Output2 any    `json:"output2"`
	}
	if err != nil {
		// KIS answers token expiry (EGW00123) and throttling (EGW00201) with
		// a business envelope on HTTP 500 too; classify it so the token retry
		// and the throttle backoff still run. Any other refusal stays as is.
		if len(body) > 0 && decodeJSON(body, &envelope) == nil && envelope.RTCD != "" && envelope.RTCD != "0" {
			switch {
			case envelope.MsgCD == kisRateLimitCode:
				return nil, token, ErrRateLimited
			case kisTokenExpired[envelope.MsgCD]:
				return nil, token, errTokenExpired
			}
		}
		return nil, token, err
	}
	if err := decodeJSON(body, &envelope); err != nil {
		return nil, token, err
	}
	if envelope.RTCD != "0" {
		switch {
		case envelope.MsgCD == kisRateLimitCode:
			return nil, token, ErrRateLimited
		case kisTokenExpired[envelope.MsgCD]:
			return nil, token, errTokenExpired
		}
		return nil, token, ErrRefused
	}
	// Python: js.get("output2") or js.get("output") or [] — a falsy value
	// falls through, and a non-empty value that is not a list of objects is
	// malformed.
	for _, candidate := range []any{envelope.Output2, envelope.Output} {
		rows, ok, err := objectList(candidate)
		if err != nil {
			return nil, token, err
		}
		if ok {
			return rows, token, nil
		}
	}
	return nil, token, nil
}

// objectList reports a non-empty JSON array of objects. An empty or absent
// value is (nil, false, nil) so the caller can fall through.
func objectList(value any) ([]map[string]any, bool, error) {
	switch typed := value.(type) {
	case nil:
		return nil, false, nil
	case []any:
		if len(typed) == 0 {
			return nil, false, nil
		}
		rows := make([]map[string]any, 0, len(typed))
		for _, item := range typed {
			row, ok := item.(map[string]any)
			if !ok {
				return nil, false, ErrMalformed
			}
			rows = append(rows, row)
		}
		return rows, true, nil
	case map[string]any:
		if len(typed) == 0 {
			return nil, false, nil
		}
		return nil, false, ErrMalformed
	case string:
		if typed == "" {
			return nil, false, nil
		}
	}
	return nil, false, ErrMalformed
}
