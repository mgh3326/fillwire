package krmarketdaily

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/big"
	"mime"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/mgh3326/fillwire/internal/kst"
	"github.com/mgh3326/fillwire/internal/naverbudget"
)

const (
	mobileHost = "m.stock.naver.com"
	stockHost  = "stock.naver.com"
	trendPath  = "/api/domestic/market/trend"
	bizLayout  = "20060102"
)

var investorNames = map[string]string{
	"8000": "개인", "9000": "외국인", "9001": "외국인(기타)", "1000": "금융투자",
	"2000": "보험", "3000": "투신(사모)", "3100": "투신(사모)", "4000": "은행",
	"5000": "기타금융기관", "6000": "연기금등", "7100": "기타법인(추정)", "7000": "기타",
}

type Client struct {
	http    *http.Client
	acquire func(context.Context) (func(), error)
}

func NewClient() *Client {
	return &Client{
		http: &http.Client{Timeout: 15 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		}},
		acquire: naverbudget.Default().Acquire,
	}
}

type object map[string]json.RawMessage

func (c *Client) get(ctx context.Context, host, path string, params url.Values) (json.RawMessage, error) {
	if host != mobileHost && host != stockHost {
		return nil, errors.New("unexpected Naver host")
	}
	u := url.URL{Scheme: "https", Host: host, Path: path, RawQuery: params.Encode()}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Accept", "application/json")
	req.Header.Set("User-Agent", "fillwire-kr-market-daily/1.0")
	release, err := c.acquire(ctx)
	if err != nil {
		return nil, err
	}
	defer release()
	resp, err := c.http.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, fmt.Errorf("Naver HTTP %d", resp.StatusCode)
	}
	media, _, err := mime.ParseMediaType(resp.Header.Get("Content-Type"))
	if err != nil || media != "application/json" {
		return nil, errors.New("Naver response must be application/json")
	}
	const maxBody = 8 << 20
	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxBody+1))
	if err != nil {
		return nil, err
	}
	if len(raw) > maxBody || !json.Valid(raw) {
		return nil, errors.New("invalid or oversized Naver JSON")
	}
	return raw, nil
}

func decodeList(raw json.RawMessage) ([]object, error) {
	var rows []object
	if err := json.Unmarshal(raw, &rows); err != nil || rows == nil {
		return nil, errors.New("expected object array")
	}
	for _, row := range rows {
		if row == nil {
			return nil, errors.New("expected array of non-null objects")
		}
	}
	return rows, nil
}

func list(raw json.RawMessage, key string) ([]object, error) {
	var page object
	if err := json.Unmarshal(raw, &page); err != nil {
		return nil, err
	}
	return decodeList(page[key])
}

func requiredText(raw json.RawMessage) (string, error) {
	var value string
	if err := json.Unmarshal(raw, &value); err != nil || value == "" {
		return "", errors.New("expected nonempty string")
	}
	return value, nil
}

var decimalPattern = regexp.MustCompile(`^[+-]?(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)(?:[eE]([+-]?[0-9]+))?$`)
var timePattern = regexp.MustCompile(`^[0-9]{6}$`)
var integerPattern = regexp.MustCompile(`^-?[0-9]+$`)

func decimal(raw json.RawMessage) (string, error) {
	value := string(raw)
	if len(raw) > 0 && raw[0] == '"' {
		var err error
		value, err = requiredText(raw)
		if err != nil {
			return "", err
		}
		value = strings.ReplaceAll(strings.TrimSpace(value), ",", "")
	} else if !integerPattern.MatchString(value) {
		return "", errors.New("expected a decimal string or JSON integer")
	}
	match := decimalPattern.FindStringSubmatch(value)
	if match == nil || len(value) > 1024 {
		return "", errors.New("invalid exact decimal")
	}
	if match[1] != "" {
		exp, err := strconv.Atoi(match[1])
		if err != nil || exp < -1000 || exp > 1000 {
			return "", errors.New("decimal exponent out of range")
		}
	}
	return value, nil
}

func dateField(row object) (time.Time, error) {
	value, err := requiredText(row["bizdate"])
	if err != nil {
		return time.Time{}, err
	}
	day, err := time.ParseInLocation(bizLayout, value, kst.Zone)
	if err != nil || day.Year() == 0 {
		return time.Time{}, errors.New("invalid bizdate")
	}
	return day, nil
}

func (c *Client) Breadth(ctx context.Context, market string) (Breadth, error) {
	out := Breadth{Market: market}
	seen := make(map[string]bool)
	for page := 1; ; page++ {
		raw, err := c.get(ctx, mobileHost, "/api/stocks/marketValue/"+market, url.Values{
			"page": {strconv.Itoa(page)}, "pageSize": {"100"},
		})
		if err != nil {
			return Breadth{}, err
		}
		var wire struct {
			Total  *int            `json:"totalCount"`
			Stocks json.RawMessage `json:"stocks"`
		}
		if err := json.Unmarshal(raw, &wire); err != nil || wire.Total == nil || *wire.Total < 0 {
			return Breadth{}, errors.New("invalid breadth totalCount")
		}
		if page > 1 && *wire.Total != out.Total {
			return Breadth{}, errors.New("breadth totalCount changed")
		}
		out.Total = *wire.Total
		stocks, err := decodeList(wire.Stocks)
		if err != nil {
			return Breadth{}, err
		}
		for _, stock := range stocks {
			codeRaw, changeRaw := stock["itemCode"], stock["compareToPreviousClosePriceRaw"]
			if codeRaw == nil && changeRaw == nil {
				codeRaw, changeRaw = stock["stockCode"], stock["compareToPreviousClosePrice"]
			}
			code, err := requiredText(codeRaw)
			if err != nil || strings.TrimSpace(code) == "" || seen[code] {
				return Breadth{}, errors.New("blank or duplicate breadth stock code")
			}
			seen[code] = true
			change, err := decimal(changeRaw)
			if err != nil {
				return Breadth{}, err
			}
			n, _ := new(big.Rat).SetString(change)
			switch n.Sign() {
			case 1:
				out.Up++
			case -1:
				out.Down++
			default:
				out.Flat++
			}
		}
		if len(stocks) == 0 || len(seen) >= out.Total {
			out.Fetched = len(seen)
			out.Complete = out.Fetched == out.Total
			return out, nil
		}
	}
}

func groups(row object) ([]Group, error) {
	items, err := decodeList(row["netAmounts"])
	if err != nil {
		return nil, err
	}
	out := make([]Group, 0, len(items))
	for _, item := range items {
		code, err := requiredText(item["investorGubun"])
		if err != nil {
			return nil, err
		}
		group := Group{Code: code, AmountUnit: "KRW", QuantityUnit: "주"}
		if name, ok := investorNames[code]; ok {
			group.Name = &name
		}
		for _, field := range []struct {
			key string
			dst *string
		}{
			{"diffValue", &group.Net}, {"buyPrice", &group.Buy}, {"sellPrice", &group.Sell},
			{"buyQuant", &group.BuyQuantity}, {"sellQuant", &group.SellQuantity},
		} {
			*field.dst, err = decimal(item[field.key])
			if err != nil {
				return nil, fmt.Errorf("%s: %w", field.key, err)
			}
		}
		out = append(out, group)
	}
	return out, nil
}

func (c *Client) Investors(ctx context.Context, market string, day time.Time) ([]Group, error) {
	raw, err := c.get(ctx, stockHost, trendPath+"/daily", url.Values{
		"tradeType": {"KRX"}, "marketType": {market}, "bizdate": {day.Format(bizLayout)},
		"startIdx": {"0"}, "pageSize": {"30"},
	})
	if err != nil {
		return nil, err
	}
	rows, err := list(raw, "content")
	if err != nil {
		return nil, err
	}
	var result []Group
	for _, row := range rows {
		date, err := dateField(row)
		if err != nil {
			return nil, err
		}
		if date.Equal(day) {
			items, err := groups(row)
			if err != nil {
				return nil, err
			}
			result = append(result, items...)
		}
	}
	return result, nil
}

func (c *Client) Deposits(ctx context.Context) ([]Deposit, error) {
	raw, err := c.get(ctx, stockHost, trendPath+"Deposit", url.Values{"startIdx": {"0"}, "pageSize": {"20"}})
	if err != nil {
		return nil, err
	}
	rows, err := list(raw, "content")
	if err != nil {
		return nil, err
	}
	var result []Deposit
	for _, row := range rows {
		day, err := dateField(row)
		if err != nil {
			return nil, err
		}
		d := Deposit{Bizdate: day.Format(time.DateOnly), AmountUnit: "억원"}
		for _, field := range []struct {
			key string
			dst *string
		}{
			{"customerDeposit", &d.Customer}, {"creditLoan", &d.Credit}, {"creditLoanDiff", &d.Diff},
		} {
			*field.dst, err = decimal(row[field.key])
			if err != nil {
				return nil, err
			}
		}
		if v := row["beneficiaryCertificate"]; len(v) > 0 && string(v) != "null" {
			value, err := decimal(v)
			if err != nil {
				return nil, err
			}
			d.Beneficiary = &value
		}
		result = append(result, d)
	}
	return result, nil
}

func (c *Client) Intraday(ctx context.Context, venue, market string) ([]Snapshot, error) {
	raw, err := c.get(ctx, stockHost, trendPath+"/time", url.Values{
		"tradeType": {venue}, "marketType": {market}, "startIdx": {"0"}, "pageSize": {"100"},
	})
	if err != nil {
		return nil, err
	}
	if strings.HasPrefix(strings.TrimSpace(string(raw)), "[") {
		return parseSnapshots(decodeList(raw))
	}
	return parseSnapshots(list(raw, "content"))
}

func parseSnapshots(rows []object, err error) ([]Snapshot, error) {
	if err != nil {
		return nil, err
	}
	seen := make(map[time.Time][]Group)
	var result []Snapshot
	for _, row := range rows {
		day, err := dateField(row)
		if err != nil {
			return nil, err
		}
		rawTime, err := requiredText(row["time"])
		if err != nil || !timePattern.MatchString(rawTime) {
			return nil, errors.New("invalid provider time")
		}
		at, err := time.ParseInLocation(bizLayout+"150405", day.Format(bizLayout)+rawTime, kst.Zone)
		if err != nil {
			return nil, err
		}
		items, err := groups(row)
		if err != nil {
			return nil, err
		}
		if err := uniqueGroups(items); err != nil {
			return nil, err
		}
		if prior, exists := seen[at]; exists {
			if !sameGroups(prior, items) {
				return nil, errors.New("conflicting intraday provider time")
			}
			continue
		}
		seen[at] = items
		for _, item := range items {
			result = append(result, Snapshot{Group: item, Day: day.Format(time.DateOnly), ProviderAt: at, RawTime: rawTime})
		}
	}
	return result, nil
}
