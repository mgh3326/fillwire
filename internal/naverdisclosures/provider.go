// Package naverdisclosures polls Naver's per-symbol KR disclosure feed.
package naverdisclosures

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
	"unicode"

	"golang.org/x/text/unicode/norm"

	"github.com/mgh3326/fillwire/internal/kst"
	"github.com/mgh3326/fillwire/internal/naverbudget"
)

const Host = "m.stock.naver.com"

type Disclosure struct {
	ID, Symbol, Title, RawTime string
	ProviderAt                 time.Time
}
type Client interface {
	Page(context.Context, string, int) ([]map[string]any, error)
}
type TargetSource interface {
	Symbols(context.Context) ([]string, error)
}

func Parse(symbol string, row map[string]any) (Disclosure, error) {
	id, ok := disclosureID(row["disclosureId"])
	if !ok {
		return Disclosure{}, errors.New("naver_disclosures: id missing")
	}
	title, ok := row["title"].(string)
	if !ok || strings.TrimFunc(title, pythonSpace) == "" {
		return Disclosure{}, errors.New("naver_disclosures: title missing")
	}
	raw, at, err := parseTime(row)
	if err != nil {
		return Disclosure{}, err
	}
	return Disclosure{ID: id, Symbol: symbol, Title: strings.TrimFunc(title, pythonSpace), RawTime: raw, ProviderAt: at}, nil
}

func parseTime(row map[string]any) (string, time.Time, error) {
	raw, ok := row["datetime"].(string)
	if !ok || strings.TrimSpace(raw) == "" {
		return "", time.Time{}, errors.New("naver_disclosures: datetime missing")
	}
	parsed, err := time.Parse(time.RFC3339Nano, raw)
	if err != nil {
		parsed, err = time.ParseInLocation("2006-01-02T15:04:05", raw, kst.Zone)
	}
	if err != nil {
		parsed, err = time.ParseInLocation("2006-01-02 15:04:05", raw, kst.Zone)
	}
	if err != nil {
		return "", time.Time{}, errors.New("naver_disclosures: datetime invalid")
	}
	return raw, parsed.UTC().Truncate(time.Microsecond), nil
}

func disclosureID(value any) (string, bool) {
	switch v := value.(type) {
	case string:
		return v, v != ""
	case json.Number:
		id := v.String()
		if strings.ContainsAny(id, ".eE") {
			return "", false
		}
		return id, true
	case int:
		return strconv.Itoa(v), true
	case int64:
		return strconv.FormatInt(v, 10), true
	case uint64:
		return strconv.FormatUint(v, 10), true
	default:
		return "", false
	}
}

func pythonSpace(r rune) bool {
	return unicode.IsSpace(r) || r >= 0x1c && r <= 0x1f
}

func normTitle(s string) string {
	return strings.Join(strings.FieldsFunc(norm.NFKC.String(s), pythonSpace), " ")
}

func (d Disclosure) EventDate() string {
	return d.ProviderAt.In(kst.Zone).Format("2006-01-02")
}

type HTTPClient struct {
	HTTP *http.Client
	Gate *naverbudget.Gate
}

func (c *HTTPClient) Page(ctx context.Context, symbol string, page int) ([]map[string]any, error) {
	if len(symbol) != 6 || strings.Trim(symbol, "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ") != "" || page < 1 || page > gapPages {
		return nil, errors.New("naver_disclosures: request refused")
	}
	gate := c.Gate
	if gate == nil {
		gate = naverbudget.Default()
	}
	release, err := gate.AcquireAtInterval(ctx, 500*time.Millisecond)
	if err != nil {
		return nil, errors.New("naver_disclosures: rate wait canceled")
	}
	defer release()
	u := url.URL{Scheme: "https", Host: Host, Path: "/api/stock/" + symbol + "/disclosure"}
	q := u.Query()
	q.Set("page", fmt.Sprint(page))
	q.Set("pageSize", strconv.Itoa(pageSize))
	u.RawQuery = q.Encode()
	client := c.HTTP
	if client == nil {
		client = &http.Client{Timeout: 10 * time.Second}
	}
	copy := *client
	copy.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
	if err != nil {
		return nil, errors.New("naver_disclosures: request refused")
	}
	resp, err := copy.Do(req)
	if err != nil {
		return nil, errors.New("naver_disclosures: request failed")
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		return nil, fmt.Errorf("naver_disclosures: HTTP %d", resp.StatusCode)
	}
	mediaType, _, mediaErr := mime.ParseMediaType(resp.Header.Get("Content-Type"))
	if mediaErr != nil || mediaType != "application/json" {
		return nil, errors.New("naver_disclosures: non-JSON response")
	}
	body, readErr := io.ReadAll(io.LimitReader(resp.Body, (1<<20)+1))
	if readErr != nil || len(body) > 1<<20 {
		return nil, errors.New("naver_disclosures: response too large")
	}
	decoder := json.NewDecoder(bytes.NewReader(body))
	decoder.UseNumber()
	var rows []map[string]any
	if err := decoder.Decode(&rows); err != nil || rows == nil || len(rows) > pageSize {
		return nil, errors.New("naver_disclosures: invalid object array")
	}
	var trailing any
	if err := decoder.Decode(&trailing); err != io.EOF {
		return nil, errors.New("naver_disclosures: invalid JSON")
	}
	return rows, nil
}
