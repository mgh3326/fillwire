package marketminute

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/mgh3326/fillwire/internal/kst"
	"github.com/mgh3326/fillwire/internal/netpolicy"
)

// Closed failure classes reported for a target. They never carry an upstream
// message or a credential.
const (
	classFetchError        = "fetch_error"
	classRateLimited       = "rate_limited"
	classTokenUnavailable  = "token_unavailable"
	classMalformedResponse = "malformed_response"
	classCanceled          = "canceled"
	classCredentialHost    = "credential_host"
	classCircuitOpen       = "circuit_open"
	classDayBudget         = "day_budget"
)

var (
	// ErrRateLimited reports HTTP 429 or KIS's GET rate-limit message code.
	ErrRateLimited = errors.New("marketminute: KIS rate limited the read")
	// ErrResponseRefused reports a non-zero KIS rt_cd for another reason.
	ErrResponseRefused = errors.New("marketminute: KIS refused the read")
	// ErrMalformedResponse reports a payload this reader cannot parse.
	ErrMalformedResponse = errors.New("marketminute: KIS response is malformed")
	// ErrTokenUnavailable reports that the read-only token source had no token.
	ErrTokenUnavailable = errors.New("marketminute: KIS access token unavailable")
	// ErrCredentialHost reports a host that would carry the KIS credentials
	// over cleartext or to an unpinned destination.
	ErrCredentialHost = errors.New("marketminute: credential host must be https or loopback")
)

// ErrorClass maps an error to the closed report vocabulary.
func ErrorClass(err error) string {
	switch {
	case err == nil:
		return ""
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return classCanceled
	case errors.Is(err, ErrRateLimited):
		return classRateLimited
	case errors.Is(err, ErrTokenUnavailable), errors.Is(err, errTokenExpired):
		return classTokenUnavailable
	case errors.Is(err, ErrMalformedResponse):
		return classMalformedResponse
	case errors.Is(err, ErrCredentialHost):
		return classCredentialHost
	default:
		return classFetchError
	}
}

// DefaultHost is KIS live. Mock uses the paper host.
const (
	DefaultHost = "https://openapi.koreainvestment.com:9443"
	MockHost    = "https://openapivts.koreainvestment.com:29443"
)

// tokenExpiredCodes are the KIS message codes answered when the cached access
// token expired or was rejected. The reader asks its token source once more
// and retries the GET once; it never issues a token.
var tokenExpiredCodes = map[string]bool{"EGW00123": true, "EGW00121": true}

// rateLimitMsgCode is the KIS GET rate-limit answer.
const rateLimitMsgCode = "EGW00201"

// TokenSource returns the cached KIS access token. Implementations must be
// read-only: Redis GET or gatewayd fetch, never issuance.
type TokenSource func(context.Context) (string, error)

// ValidateHost refuses a host that would send the KIS bearer token, app key
// and app secret over cleartext or to an unsigned destination. https is
// allowed anywhere an operator deliberately points it; http only to loopback
// (local smoke and tests). Credentials, queries and fragments are refused.
func ValidateHost(raw string) error {
	parsed, err := url.Parse(raw)
	if err != nil || parsed.Hostname() == "" || parsed.User != nil ||
		parsed.RawQuery != "" || parsed.Fragment != "" {
		return ErrCredentialHost
	}
	switch strings.ToLower(parsed.Scheme) {
	case "https":
		return nil
	case "http":
		if netpolicy.IsLoopbackHost(parsed.Hostname()) {
			return nil
		}
	}
	return ErrCredentialHost
}

// Client is the minute-chart REST reader. It uses fixed quotation GET paths and transactions. It refuses an invalid
// target before it reaches the network.
type Client struct {
	Token     TokenSource
	AppKey    string
	AppSecret string
	HTTP      *http.Client
	Host      string
	Now       func() time.Time
	// Admit takes a process-wide slot immediately before each quotation request.
	Admit func(context.Context) error
	// Reject is called with the token the broker rejected before the one
	// retry. A gatewayd-fetch source uses it to ask for a reissue; a Redis
	// source leaves it nil because every Token call reads a fresh value.
	Reject func(context.Context, string) error
}

// Fetch performs one minute-chart GET.
func (c *Client) Fetch(ctx context.Context, target Target) FetchResult {
	if err := target.validate(); err != nil {
		return FetchResult{Err: ErrMalformedResponse}
	}
	if err := ValidateHost(c.host()); err != nil {
		return FetchResult{Err: err}
	}
	for attempt := range 2 {
		query, path, tr := minuteRequest(target, c.now())
		result, presented := c.fetchOnce(ctx, target, query, path, tr, c.Admit)
		if attempt == 0 && errors.Is(result.Err, errTokenExpired) {
			if c.Reject != nil {
				if err := c.Reject(ctx, presented); err != nil {
					return FetchResult{Err: ErrTokenUnavailable}
				}
			}
			continue
		}
		return result
	}
	return FetchResult{Err: ErrTokenUnavailable}
}

var errTokenExpired = errors.New("marketminute: cached token expired")

func (c *Client) host() string {
	if c.Host == "" {
		return DefaultHost
	}
	return c.Host
}

func (c *Client) fetchOnce(ctx context.Context, target Target, query url.Values, path, tr string, admit func(context.Context) error) (FetchResult, string) {
	host := c.host()
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, strings.TrimRight(host, "/")+path+"?"+query.Encode(), nil)
	if err != nil {
		return FetchResult{Err: ErrMalformedResponse}, ""
	}
	if c.Token == nil {
		return FetchResult{Err: ErrTokenUnavailable}, ""
	}
	token, err := c.Token(ctx)
	if err != nil || token == "" || strings.ContainsAny(token, "\r\n") {
		return FetchResult{Err: ErrTokenUnavailable}, ""
	}
	if c.AppKey == "" || c.AppSecret == "" || strings.ContainsAny(c.AppKey+c.AppSecret, "\r\n") {
		return FetchResult{Err: ErrTokenUnavailable}, ""
	}
	request.Header.Set("authorization", "Bearer "+token)
	request.Header.Set("appkey", c.AppKey)
	request.Header.Set("appsecret", c.AppSecret)
	request.Header.Set("tr_id", tr)
	request.Header.Set("custtype", "P")

	client := http.Client{Timeout: 10 * time.Second}
	if c.HTTP != nil {
		client = *c.HTTP
	}
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	if client.Timeout <= 0 {
		client.Timeout = 10 * time.Second
	}
	if admit != nil {
		if err := admit(ctx); err != nil {
			return FetchResult{Err: err}, token
		}
	}
	response, err := client.Do(request)
	if err != nil {
		return FetchResult{Err: classedTransportError(ctx, err)}, token
	}
	defer response.Body.Close()
	retryAfter := parseRetryAfter(response.Header.Get("Retry-After"))
	if response.StatusCode != http.StatusOK {
		result := FetchResult{StatusCode: response.StatusCode, RetryAfter: retryAfter}
		switch {
		case response.StatusCode == http.StatusTooManyRequests:
			result.RateLimited = true
			result.Err = ErrRateLimited
		case response.StatusCode >= 500:
			result.Err = ErrResponseRefused
		default:
			result.Err = ErrResponseRefused
		}
		return result, token
	}
	body, err := io.ReadAll(io.LimitReader(response.Body, 1<<20))
	if err != nil {
		return FetchResult{StatusCode: response.StatusCode, Err: ErrMalformedResponse}, token
	}
	envelope := struct {
		RTCD    string           `json:"rt_cd"`
		MsgCD   string           `json:"msg_cd"`
		Output1 map[string]any   `json:"output1"`
		Output  []map[string]any `json:"output"`
		Output2 []map[string]any `json:"output2"`
	}{}
	if json.Unmarshal(body, &envelope) != nil {
		return FetchResult{StatusCode: response.StatusCode, Err: ErrMalformedResponse}, token
	}
	if envelope.RTCD != "0" {
		result := FetchResult{StatusCode: response.StatusCode}
		switch {
		case envelope.MsgCD == rateLimitMsgCode:
			result.RateLimited = true
			result.Err = ErrRateLimited
		case tokenExpiredCodes[envelope.MsgCD]:
			result.Err = errTokenExpired
		default:
			result.Err = ErrResponseRefused
		}
		return result, token
	}
	rows := envelope.Output2
	if tr == DomesticDatedTR {
		if rows == nil && envelope.Output == nil {
			return FetchResult{StatusCode: response.StatusCode, Err: ErrMalformedResponse}, token
		}
		if rows == nil {
			rows = envelope.Output
		}
	} else if len(rows) == 0 {
		rows = envelope.Output
	}
	wanted := len(rows)
	result := FetchResult{StatusCode: response.StatusCode, Rows: make([]FrameRow, 0, wanted), HasMore: overseasPaginationHasMore(envelope.Output1)}
	for _, row := range rows {
		frame, ok := frameFromRow(target, row)
		if !ok {
			result.Err = ErrMalformedResponse
			return result, token
		}
		result.Rows = append(result.Rows, frame)
	}
	return result, token
}

func (c *Client) now() time.Time {
	if c.Now != nil {
		return c.Now()
	}
	return time.Now()
}

// overseasPaginationHasMore is auto_trader's output1 rule: either next or
// more may carry the truthy continuation flag.
func overseasPaginationHasMore(output1 map[string]any) bool {
	truthy := map[string]bool{"Y": true, "1": true, "TRUE": true}
	for _, key := range []string{"next", "more"} {
		if truthy[strings.ToUpper(strings.TrimSpace(fmt.Sprint(output1[key])))] {
			return true
		}
	}
	return false
}

func classedTransportError(ctx context.Context, _ error) error {
	if ctxErr := ctx.Err(); ctxErr != nil {
		return ctxErr
	}
	return ErrResponseRefused
}

func parseRetryAfter(raw string) time.Duration {
	if raw == "" {
		return 0
	}
	if seconds, err := strconv.Atoi(strings.TrimSpace(raw)); err == nil && seconds >= 0 {
		return time.Duration(seconds) * time.Second
	}
	if when, err := http.ParseTime(raw); err == nil {
		if wait := time.Until(when); wait > 0 {
			return wait
		}
	}
	return 0
}

// FetchDomesticMinutePage reads one same-day KR minute page ending at cursor,
// the time-cursor continuation auto_trader uses for a promoted mover. It is
// the same TR and parameter shape as the trailing read; only FID_INPUT_HOUR_1
// and the date fields move back. A retry must take a separate rate slot, so
// this method never retries internally except for the one cached-token refresh
// every minute read has.
func (c *Client) FetchDomesticMinutePage(ctx context.Context, target Target, cursor time.Time, admit func(context.Context) error) FetchResult {
	if target.Market != "kr" || target.validate() != nil || cursor.IsZero() {
		return FetchResult{Err: ErrMalformedResponse}
	}
	if err := ValidateHost(c.host()); err != nil {
		return FetchResult{Err: err}
	}
	local := cursor.In(kst.Zone)
	for attempt := range 2 {
		query, path, tr := minuteRequest(target, c.now())
		query.Set("FID_INPUT_HOUR_1", local.Format("150405"))
		query.Set("FID_INPUT_DATE_1", local.Format("20060102"))
		query.Set("FID_INPUT_DATE_2", local.Format("20060102"))
		result, presented := c.fetchOnce(ctx, target, query, path, tr, admit)
		if attempt == 0 && errors.Is(result.Err, errTokenExpired) {
			if c.Reject != nil {
				if err := c.Reject(ctx, presented); err != nil {
					return FetchResult{Err: ErrTokenUnavailable}
				}
			}
			continue
		}
		return result
	}
	return FetchResult{Err: ErrTokenUnavailable}
}

// minuteRequest builds the GET query and transaction for one target. The
// parameters mirror auto_trader inquire_minute_chart (domestic) and
// inquire_overseas_minute_chart (overseas).
func minuteRequest(target Target, now time.Time) (url.Values, string, string) {
	query := url.Values{}
	switch target.Venue {
	case "KRX", "NTX":
		market := "J"
		if target.Venue == "NTX" {
			market = "NX"
		}
		local := now.In(kst.Zone)
		date := local.Format("20060102")
		symbol := target.Symbol
		if len(symbol) < 6 {
			symbol = strings.Repeat("0", 6-len(symbol)) + symbol
		}
		query.Set("FID_COND_MRKT_DIV_CODE", market)
		query.Set("FID_INPUT_ISCD", symbol)
		query.Set("FID_INPUT_HOUR_1", local.Format("150405"))
		query.Set("FID_INPUT_DATE_1", date)
		query.Set("FID_INPUT_DATE_2", date)
		query.Set("FID_INPUT_TIME_1", "01")
		query.Set("FID_INPUT_TIME_2", "01")
		query.Set("FID_PW_DATA_INCU_YN", "N")
		query.Set("FID_ETC_CLS_CODE", "")
		return query, DomesticPath, DomesticTR
	default:
		exchange := map[string]string{
			"NASD": "NAS", "NYSE": "NYS", "AMEX": "AMS",
			VenueDayNASD: VenueDayNASD, VenueDayNYSE: VenueDayNYSE, VenueDayAMEX: VenueDayAMEX,
		}[target.Venue]
		query.Set("AUTH", "")
		query.Set("EXCD", exchange)
		query.Set("SYMB", strings.ReplaceAll(target.Symbol, ".", "/"))
		query.Set("NMIN", "1")
		query.Set("PINC", "1")
		query.Set("NEXT", "")
		query.Set("NREC", "120")
		query.Set("FILL", "")
		query.Set("KEYB", "")
		return query, OverseasPath, OverseasTR
	}
}

// frameFromRow converts one raw page row into the common frame shape. An
// unsupported venue or an unreadable label is malformed.
func frameFromRow(target Target, row map[string]any) (FrameRow, bool) {
	switch target.Venue {
	case "KRX", "NTX":
		label := joinLabel(text(row["stck_bsop_date"]), text(row["stck_cntg_hour"]))
		return FrameRow{
			DateTime: label,
			Open:     number(row["stck_oprc"]),
			High:     number(row["stck_hgpr"]),
			Low:      number(row["stck_lwpr"]),
			Close:    number(row["stck_prpr"]),
			Volume:   number(row["cntg_vol"]),
			Value:    number(row["acml_tr_pbmn"]),
		}, label != ""
	case "NASD", "NYSE", "AMEX", VenueDayNASD, VenueDayNYSE, VenueDayAMEX:
		date, clock := "xymd", "xhms"
		if isDayVenue(target.Venue) {
			date, clock = "kymd", "khms"
		}
		// auto_trader's _validate_overseas_minute_chart_chunk zero-pads the
		// time to HHMMSS and falls back to clos/tvol/tamt when last/evol/eamt
		// are empty; the frame matches it.
		label := joinLabel(text(row[date]), padClock(text(row[clock])))
		return FrameRow{
			DateTime: label,
			Open:     number(row["open"]),
			High:     number(row["high"]),
			Low:      number(row["low"]),
			Close:    firstNumber(row, "last", "clos"),
			Volume:   firstNumber(row, "evol", "tvol"),
			Value:    firstNumber(row, "eamt", "tamt"),
		}, label != ""
	default:
		return FrameRow{}, false
	}
}

func text(value any) string {
	switch typed := value.(type) {
	case nil:
		return ""
	case string:
		return typed
	case float64:
		return strconv.FormatFloat(typed, 'f', -1, 64)
	default:
		return ""
	}
}

// firstNumber is the first of keys whose value is not empty.
func firstNumber(row map[string]any, keys ...string) *string {
	for _, key := range keys {
		if value := number(row[key]); value != nil {
			return value
		}
	}
	return nil
}

// padClock zero-pads a numeric time shorter than HHMMSS, as Python's
// str(xhms).zfill(6) does, so 93000 reads as 09:30:00.
func padClock(clock string) string {
	if clock != "" && len(clock) < 6 && digits(clock) {
		return strings.Repeat("0", 6-len(clock)) + clock
	}
	return clock
}

func number(value any) *string {
	raw := text(value)
	if raw == "" {
		return nil
	}
	return &raw
}

// joinLabel builds the frame label "YYYY-MM-DD HH:MM" from the two KIS fields.
// The overseas caller zero-pads a short time first (padClock); seconds are kept
// so the parser drops them like Python's minute truncation.
func joinLabel(date, clock string) string {
	if len(date) != 8 || len(clock) < 4 {
		return ""
	}
	for index := range date {
		if date[index] < '0' || date[index] > '9' {
			return ""
		}
	}
	hour, minute := clock[:2], clock[2:4]
	if !digits(hour) || !digits(minute) {
		return ""
	}
	return fmt.Sprintf("%s-%s-%s %s:%s", date[:4], date[4:6], date[6:8], hour, minute)
}

func digits(raw string) bool {
	for index := range raw {
		if raw[index] < '0' || raw[index] > '9' {
			return false
		}
	}
	return raw != ""
}
