package krdisclosure

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"time"

	"github.com/mgh3326/fillwire/internal/ctxwait"
)

// Closed failure codes of auto_trader market_events (hk 6408 / hk 6406 v2).
const (
	codeHTTP4xx     = "http_4xx"
	codeHTTP5xx     = "http_5xx"
	codeQuota       = "quota"
	codeTimeout     = "timeout"
	codeTransport   = "transport"
	codeBadResponse = "bad_response"
)

// Failure is a provider failure with a closed code. Its message never carries a
// URL, so it can never carry the OpenDART key.
type Failure struct {
	Code       string
	Message    string
	Credential bool
}

func (f *Failure) Error() string { return f.Code + ": " + f.Message }

func failure(code, message string) error { return &Failure{Code: code, Message: message} }

// FailureCode returns the closed code of err, or "" when err is not a Failure.
func FailureCode(err error) string {
	var f *Failure
	if errors.As(err, &f) {
		return f.Code
	}
	return ""
}

func httpCode(status int) string {
	switch {
	case status == http.StatusTooManyRequests:
		return codeQuota
	case status >= 500:
		return codeHTTP5xx
	default:
		return codeHTTP4xx
	}
}

// transportCode classifies a client error without reading its text: a
// *url.Error message contains the request URL and, for OpenDART, the key.
func transportCode(err error) string {
	var netErr net.Error
	if errors.Is(err, context.DeadlineExceeded) || errors.As(err, &netErr) && netErr.Timeout() {
		return codeTimeout
	}
	return codeTransport
}

// OpenDART status codes (auto_trader dart_capital._ERRORS).
func statusCode(status string) string {
	switch status {
	case "010", "011", "012", "901", "021", "100":
		return codeHTTP4xx
	case "800":
		return codeHTTP5xx
	case "020":
		return codeQuota
	default:
		return codeBadResponse
	}
}

const (
	openDARTListURL = "https://opendart.fss.or.kr/api/list.json"
	listPageCount   = 100
	// auto_trader DART_LIST_MAX_PAGES: one receipt day beyond 5,000 filings is
	// refused as incomplete.
	listMaxPages = 50
	listTimeout  = 15 * time.Second
	// Pause between keyed requests, well inside OpenDART's per-minute limit.
	listPause = 200 * time.Millisecond
)

// listClient reads OpenDART list.json (공시검색). Every HTTP attempt, 020 retries
// included, passes through spend, which enforces the call budget.
type listClient struct {
	base  string
	key   string
	http  *http.Client
	sleep func(context.Context, time.Duration) error
	spend func() error
	now   func() time.Time
	last  time.Time
}

// openDARTTLS lets the client reach opendart.fss.or.kr, which (checked
// 2026-12-01) negotiates only TLS 1.2 with RSA key exchange
// (AES128-GCM-SHA256). Go has left RSA key exchange out of its default suites
// since 1.22, so the handshake fails without naming them. ECDHE suites stay
// first; the RSA ones are used only when the server offers nothing else.
func openDARTTLS() *tls.Config {
	return &tls.Config{
		MinVersion: tls.VersionTLS12,
		CipherSuites: []uint16{
			tls.TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256, tls.TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256,
			tls.TLS_ECDHE_ECDSA_WITH_AES_256_GCM_SHA384, tls.TLS_ECDHE_RSA_WITH_AES_256_GCM_SHA384,
			tls.TLS_ECDHE_ECDSA_WITH_CHACHA20_POLY1305, tls.TLS_ECDHE_RSA_WITH_CHACHA20_POLY1305,
			tls.TLS_RSA_WITH_AES_128_GCM_SHA256, tls.TLS_RSA_WITH_AES_256_GCM_SHA384,
		},
	}
}

func newListClient(key string, spend func() error) *listClient {
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.TLSClientConfig = openDARTTLS()
	return &listClient{
		base: openDARTListURL,
		key:  key,
		http: &http.Client{
			Timeout:       listTimeout,
			Transport:     transport,
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
		sleep: ctxwait.Sleep,
		spend: spend,
		now:   time.Now,
	}
}

type listPage struct {
	Status    string           `json:"status"`
	TotalPage json.RawMessage  `json:"total_page"`
	List      []map[string]any `json:"list"`
}

// request sends one list.json query. It returns nil rows for "no data"
// (013/014) and retries 020 twice after 1 s and 2 s, as auto_trader does.
func (c *listClient) request(ctx context.Context, params url.Values) ([]map[string]any, int, error) {
	q := url.Values{}
	for k, v := range params {
		q[k] = v
	}
	q.Set("crtfc_key", c.key)
	for attempt := 0; attempt < 3; attempt++ {
		if wait := listPause - c.now().Sub(c.last); !c.last.IsZero() && wait > 0 {
			if err := c.sleep(ctx, wait); err != nil {
				return nil, 0, err
			}
		}
		if err := c.spend(); err != nil {
			return nil, 0, err
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.base+"?"+q.Encode(), nil)
		if err != nil {
			return nil, 0, errors.New("build OpenDART request")
		}
		req.Header.Set("Accept", "application/json")
		req.Header.Set("User-Agent", "auto-trader-opendart/1.0")
		resp, err := c.http.Do(req)
		c.last = c.now()
		if err != nil {
			if ctx.Err() != nil {
				return nil, 0, ctx.Err()
			}
			return nil, 0, failure(transportCode(err), "OpenDART request failed")
		}
		body, readErr := io.ReadAll(io.LimitReader(resp.Body, maxPageBytes+1))
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			return nil, 0, failure(httpCode(resp.StatusCode), fmt.Sprintf("OpenDART HTTP %d", resp.StatusCode))
		}
		if readErr != nil {
			return nil, 0, failure(transportCode(readErr), "OpenDART read failed")
		}
		if len(body) > maxPageBytes {
			return nil, 0, failure(codeBadResponse, "OpenDART response exceeds size limit")
		}
		var page listPage
		if err := json.Unmarshal(body, &page); err != nil {
			return nil, 0, failure(codeBadResponse, "OpenDART response is malformed")
		}
		switch page.Status {
		case "000":
		case "013", "014":
			return nil, 0, nil
		case "020":
			if attempt < 2 {
				if err := c.sleep(ctx, time.Duration(1<<attempt)*time.Second); err != nil {
					return nil, 0, err
				}
				continue
			}
			return nil, 0, failure(codeQuota, "OpenDART status 020")
		default:
			return nil, 0, failure(statusCode(page.Status), "OpenDART provider refusal")
		}
		if page.List == nil {
			return nil, 0, failure(codeBadResponse, "OpenDART filing list has no list field")
		}
		total, err := pageCount(page.TotalPage)
		if err != nil || total < 0 || total == 0 && len(page.List) > 0 {
			return nil, 0, failure(codeBadResponse, "OpenDART filing list page count contradicts its rows")
		}
		return page.List, total, nil
	}
	return nil, 0, failure(codeQuota, "OpenDART status 020")
}

func pageCount(raw json.RawMessage) (int, error) {
	var n int
	if err := json.Unmarshal(raw, &n); err == nil {
		return n, nil
	}
	var s string
	if err := json.Unmarshal(raw, &s); err != nil {
		return 0, err
	}
	return strconv.Atoi(s)
}

func dayParams(day time.Time, page int) url.Values {
	d := day.Format("20060102")
	return url.Values{
		"bgn_de":     {d},
		"end_de":     {d},
		"page_no":    {strconv.Itoa(page)},
		"page_count": {strconv.Itoa(listPageCount)},
		"sort":       {"date"},
		"sort_mth":   {"desc"},
	}
}

// dayHead reads page 1 of the day's market-wide list, sorted by date
// descending. One keyed call; receipts it misses fall back to corpDay.
func (c *listClient) dayHead(ctx context.Context, day time.Time) ([]map[string]any, error) {
	rows, _, err := c.request(ctx, dayParams(day, 1))
	return rows, err
}

// corpDay reads every page of one filer's list for the day.
func (c *listClient) corpDay(ctx context.Context, day time.Time, corpCode string) ([]map[string]any, error) {
	var all []map[string]any
	for page := 1; ; page++ {
		params := dayParams(day, page)
		params.Set("corp_code", corpCode)
		rows, total, err := c.request(ctx, params)
		if err != nil {
			return nil, err
		}
		if rows == nil {
			if page > 1 {
				return nil, failure(codeBadResponse, "OpenDART filing list answered no data past its reported pages")
			}
			return nil, nil
		}
		if len(rows) == 0 && page < total {
			return nil, failure(codeBadResponse, "OpenDART filing list ended before its reported page count")
		}
		all = append(all, rows...)
		if page >= total {
			return all, nil
		}
		if page >= listMaxPages {
			return nil, failure(codeBadResponse, "OpenDART filing list exceeds the page limit")
		}
	}
}
