package marketevents

import (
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
)

const Benzinga = "benzinga"

type benzingaEndpoint struct {
	path, key, style string
	size, lookback   int
	requiresSymbols  bool
}

var benzingaEndpoints = map[string]benzingaEndpoint{
	"earnings":           {"/api/v2.1/calendar/earnings", "earnings", "calendar", 1000, 0, false},
	"analyst_rating":     {"/api/v2.1/calendar/ratings", "ratings", "calendar", 1000, 0, false},
	"guidance":           {"/api/v2.1/calendar/guidance", "guidance", "calendar", 1000, 0, false},
	"dividend":           {"/api/v2.2/calendar/dividends", "dividends", "calendar", 1000, 0, false},
	"economic":           {"/api/v2.1/calendar/economics", "economics", "calendar", 1000, 0, false},
	"conference":         {"/api/v2.1/calendar/conference-calls", "conference", "calendar", 1000, 0, false},
	"split":              {"/api/v2.1/calendar/splits", "splits", "calendar", 1000, 0, false},
	"merger_acquisition": {"/api/v2.1/calendar/ma", "ma", "calendar", 1000, 0, false},
	"offering":           {"/api/v2.1/calendar/offerings", "offerings", "calendar", 1000, 0, false},
	"fda":                {"/api/v2.1/calendar/fda", "fda", "calendar", 1000, 0, false},
	"ipo":                {"/api/v2.1/calendar/ipos", "ipos", "calendar", 1000, 0, false},
	"option_activity":    {"/api/v1/signal/option_activity", "option_activity", "options", 1000, 0, false},
	"insider_trade":      {"/api/v1/sec/insider_transactions/filings", "data", "insider", 1000, 0, false},
	"congress_trade":     {"/api/v1/gov/usa/congress/trades", "data", "congress", 1000, 30, false},
	"analyst_insight":    {"/api/v1/analyst/insights", "analyst-insights", "analyst", 100, 0, false},
	"wiim":               {"/api/v2/news", "", "news", 100, 0, false},
	"short_interest":     {"/api/v1/shortinterest", "shortInterestData", "short", 1000, 0, true},
}

type BenzingaClient struct {
	Key       string
	Transport http.RoundTripper
	maxPages  int
}

func (e benzingaEndpoint) params(page int, from, to time.Time, symbols string) url.Values {
	q := url.Values{"page": {strconv.Itoa(page)}}
	start, end := from.Format(time.DateOnly), to.Format(time.DateOnly)
	dates := func(a, b string) { q.Set(a, start); q.Set(b, end) }
	size := "pagesize"
	symbolParam := "parameters[tickers]"
	switch e.style {
	case "news":
		size, symbolParam = "pageSize", "primaryTickers"
		dates("dateFrom", "dateTo")
		q.Set("channels", "WIIM")
		q.Set("displayOutput", "headline")
	case "short":
		size, symbolParam = "pageSize", "symbols"
		dates("from", "to")
	case "insider", "congress":
		symbolParam = "search_keys"
		searchType := "symbol"
		if e.style == "congress" {
			searchType = "ticker"
			d, _ := time.Parse(time.DateOnly, start)
			q.Set("updated_since", strconv.FormatInt(d.Unix(), 10))
		} else {
			dates("date_from", "date_to")
		}
		if symbols != "" {
			q.Set("search_keys_type", searchType)
		}
	case "analyst":
		size, symbolParam = "pageSize", "symbols"
		dates("date_from", "date_to")
	default:
		dates("parameters[date_from]", "parameters[date_to]")
		if e.style == "options" {
			size = "pageSize"
		}
		if e.key == "fda" {
			symbolParam = "parameters[securities]"
		}
	}
	q.Set(size, strconv.Itoa(e.size))
	if symbols != "" {
		q.Set(symbolParam, symbols)
	}
	return q
}

func (c BenzingaClient) Fetch(ctx context.Context, category string, from, to time.Time, symbols string) ([]map[string]any, error) {
	e, ok := benzingaEndpoints[category]
	if !ok || (e.requiresSymbols && symbols == "") {
		return nil, errors.New("invalid Benzinga category or missing symbols")
	}
	if c.Key == "" {
		return nil, errors.New("Benzinga key missing")
	}
	client := http.Client{Transport: c.Transport, Timeout: 15 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	cap := c.maxPages
	if cap == 0 {
		cap = 20
	}
	var rows []map[string]any
	for page := 0; page < cap; page++ {
		q := e.params(page, from, to, symbols)
		q.Set("token", c.Key)
		batch, err := benzingaPage(ctx, &client, e, q, c.Key)
		if err != nil {
			return nil, err
		}
		rows = append(rows, batch...)
		if len(batch) == 0 || (e.style == "news" && len(batch) < 25) {
			return rows, nil
		}
	}
	return nil, errors.New("Benzinga page cap reached")
}

func benzingaPage(ctx context.Context, client *http.Client, e benzingaEndpoint, q url.Values, key string) ([]map[string]any, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "https://api.benzinga.com"+e.path+"?"+q.Encode(), nil)
	if err != nil {
		return nil, errors.New("Benzinga request invalid")
	}
	req.Header.Set("Accept", "application/json")
	res, err := client.Do(req)
	if err != nil {
		return nil, errors.New("Benzinga request failed")
	}
	defer res.Body.Close()
	if res.StatusCode != 200 && res.StatusCode != 404 {
		return nil, fmt.Errorf("Benzinga HTTP %d", res.StatusCode)
	}
	if res.StatusCode == http.StatusOK {
		mediaType, _, err := mime.ParseMediaType(res.Header.Get("Content-Type"))
		if err != nil || mediaType != "application/json" {
			return nil, errors.New("Benzinga non-JSON response")
		}
	}
	const limit = 32 << 20
	body, err := io.ReadAll(io.LimitReader(res.Body, limit+1))
	if err != nil || len(body) > limit {
		return nil, errors.New("Benzinga response unreadable or too large")
	}
	decoder := json.NewDecoder(strings.NewReader(string(body)))
	decoder.UseNumber()
	var payload any
	if decoder.Decode(&payload) != nil || decoder.Decode(new(any)) != io.EOF {
		return nil, errors.New("Benzinga invalid JSON")
	}
	obj, _ := payload.(map[string]any)
	if res.StatusCode == 404 {
		if obj["ok"] == false {
			problems, _ := obj["errors"].([]any)
			if len(problems) > 0 {
				empty := true
				for _, problem := range problems {
					p, _ := problem.(map[string]any)
					if p["code"] != "no_data_found" {
						empty = false
						break
					}
				}
				if empty {
					return nil, nil
				}
			}
		}
		return nil, errors.New("Benzinga HTTP 404")
	}
	if obj["ok"] == false {
		return nil, errors.New("Benzinga response ok=false")
	}
	if arr, ok := payload.([]any); ok && len(arr) == 0 {
		return nil, nil
	}
	var raw any = payload
	if e.key != "" {
		raw = obj[e.key]
	}
	if e.requiresSymbols {
		if obj != nil && len(obj) == 0 {
			return nil, nil
		}
		groups, ok := raw.(map[string]any)
		if !ok {
			return nil, errors.New("Benzinga invalid symbol map")
		}
		var flat []any
		for symbol, group := range groups {
			block, _ := group.(map[string]any)
			data, ok := block["data"].([]any)
			if !ok {
				return nil, errors.New("Benzinga invalid symbol block")
			}
			for _, item := range data {
				if row, ok := item.(map[string]any); ok {
					if _, present := row["symbol"]; !present {
						row["symbol"] = symbol
					}
				}
				flat = append(flat, item)
			}
		}
		raw = flat
	}
	data, ok := raw.([]any)
	if !ok {
		return nil, errors.New("Benzinga missing row list")
	}
	rows := make([]map[string]any, 0, len(data))
	for _, item := range data {
		row, ok := item.(map[string]any)
		if !ok {
			return nil, errors.New("Benzinga non-object row")
		}
		rows = append(rows, benzingaRedactKey(row, key).(map[string]any))
	}
	return rows, nil
}

func benzingaRedactKey(value any, key string) any {
	switch value := value.(type) {
	case string:
		for _, secret := range []string{key, url.QueryEscape(key), url.PathEscape(key)} {
			value = strings.ReplaceAll(value, secret, "[REDACTED]")
		}
		return value
	case []any:
		for i, item := range value {
			value[i] = benzingaRedactKey(item, key)
		}
	case map[string]any:
		safe := make(map[string]any, len(value))
		for name, item := range value {
			safe[benzingaRedactKey(name, key).(string)] = benzingaRedactKey(item, key)
		}
		return safe
	}
	return value
}
