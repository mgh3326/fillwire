package marketevents

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"time"
)

const dateLayout = "2006-01-02"

type Value struct {
	Metric   string             `json:"metric_name"`
	Period   *string            `json:"period"`
	Actual   *string            `json:"actual"`
	Forecast *string            `json:"forecast"`
	Unit     string             `json:"unit"`
	Details  map[string]*string `json:"value_details,omitempty"`
}

type Earnings struct {
	Symbol   string         `json:"symbol"`
	Date     string         `json:"event_date"`
	Title    string         `json:"title"`
	Year     *int           `json:"fiscal_year"`
	Quarter  *int           `json:"fiscal_quarter"`
	TimeHint string         `json:"time_hint"`
	Status   string         `json:"status"`
	Payload  map[string]any `json:"raw_payload_json"`
	Values   []Value        `json:"values"`
}

type Finnhub struct {
	Key    string
	Client *http.Client
}

const finnhubURL = "https://api.finnhub.io/api/v1/calendar/earnings"

func (f Finnhub) Fetch(ctx context.Context, from, to string) ([]Earnings, error) {
	key := strings.TrimSpace(f.Key)
	if key == "" || strings.ContainsFunc(key, func(r rune) bool { return r < 33 || r > 126 }) {
		return nil, errors.New("FINNHUB_API_KEY invalid or unset")
	}
	client := f.Client
	if client == nil {
		client = &http.Client{
			Timeout:       8 * time.Second,
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		}
	}
	for attempt := 0; ; attempt++ {
		rows, code, retry := fetchEarnings(ctx, client, key, from, to)
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		if code == "" {
			return rows, nil
		}
		if !retry || attempt == 2 {
			return nil, errors.New(code)
		}
		timer := time.NewTimer(time.Duration(1<<attempt) * 500 * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil, ctx.Err()
		case <-timer.C:
		}
	}
}

func fetchEarnings(ctx context.Context, client *http.Client, key, from, to string) ([]Earnings, string, bool) {
	q := url.Values{"from": {from}, "to": {to}}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, finnhubURL+"?"+q.Encode(), nil)
	if err != nil {
		return nil, "bad_response", false
	}
	req.Header.Set("X-Finnhub-Token", key)
	resp, err := client.Do(req)
	if err != nil {
		return nil, transportCode(err), true
	}
	defer resp.Body.Close()
	switch {
	case resp.StatusCode == 429:
		return nil, "quota", false
	case resp.StatusCode >= 500:
		return nil, "http_5xx", true
	case resp.StatusCode < 200 || resp.StatusCode >= 300:
		return nil, "http_4xx", false
	case !strings.Contains(strings.ToLower(resp.Header.Get("Content-Type")), "application/json"):
		return nil, "bad_response", false
	}
	const maxBody = 8 << 20
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxBody+1))
	if err != nil {
		return nil, transportCode(err), true
	}
	if len(body) > maxBody {
		return nil, "bad_response", false
	}
	rows, err := decodeEarnings(body)
	if err != nil {
		return nil, "bad_response", false
	}
	return rows, "", false
}

func transportCode(err error) string {
	var network net.Error
	if errors.Is(err, context.DeadlineExceeded) || errors.As(err, &network) && network.Timeout() {
		return "timeout"
	}
	return "transport"
}

func decodeEarnings(body []byte) ([]Earnings, error) {
	var payload map[string]json.RawMessage
	if err := json.Unmarshal(body, &payload); err != nil {
		return nil, err
	}
	if _, exists := payload["error"]; exists {
		return nil, errors.New("Finnhub error response")
	}
	var raw []map[string]any
	decoder := json.NewDecoder(bytes.NewReader(payload["earningsCalendar"]))
	decoder.UseNumber()
	if err := decoder.Decode(&raw); err != nil || raw == nil {
		return nil, errors.New("invalid Finnhub calendar")
	}
	rows := make([]Earnings, 0, len(raw))
	for _, item := range raw {
		date, _ := item["date"].(string)
		if _, err := time.Parse(dateLayout, date); err != nil || len(date) != len(dateLayout) || strings.HasPrefix(date, "0000") {
			return nil, errors.New("invalid Finnhub date")
		}
		symbol, _ := item["symbol"].(string)
		symbol = strings.ToUpper(strings.TrimSpace(symbol))
		if symbol == "" {
			continue
		}
		row, err := normalizeEarnings(item, date, symbol)
		if err != nil {
			return nil, err
		}
		rows = append(rows, row)
	}
	return rows, nil
}

func normalizeEarnings(item map[string]any, date, symbol string) (Earnings, error) {
	hour, _ := item["hour"].(string)
	timeHint := map[string]string{"bmo": "before_open", "amc": "after_close", "dmh": "during_market", "dmt": "during_market"}[strings.ToLower(strings.TrimSpace(hour))]
	if timeHint == "" {
		timeHint = "unknown"
	}
	status := "scheduled"
	if item["epsActual"] != nil || item["revenueActual"] != nil {
		status = "released"
	}
	row := Earnings{Symbol: symbol, Date: date, Title: symbol + " earnings release", TimeHint: timeHint, Status: status}
	row.Payload = map[string]any{
		"symbol": item["symbol"], "date": date, "hour": item["hour"],
		"eps_actual": item["epsActual"], "eps_estimate": item["epsEstimate"],
		"revenue_actual": item["revenueActual"], "revenue_estimate": item["revenueEstimate"],
		"year": item["year"], "quarter": item["quarter"],
	}
	if _, ok := item["hour"]; !ok {
		row.Payload["hour"] = ""
	}
	var period *string
	for _, field := range []struct {
		name   string
		target **int
	}{{"year", &row.Year}, {"quarter", &row.Quarter}} {
		if item[field.name] == nil {
			continue
		}
		n, ok := item[field.name].(json.Number)
		if !ok {
			return Earnings{}, errors.New("invalid Finnhub fiscal period")
		}
		value, err := n.Int64()
		if err != nil || value < -2147483648 || value > 2147483647 {
			return Earnings{}, errors.New("invalid Finnhub fiscal period")
		}
		converted := int(value)
		*field.target = &converted
	}
	if row.Year != nil && row.Quarter != nil {
		p := "Q" + item["quarter"].(json.Number).String() + "-" + item["year"].(json.Number).String()
		period = &p
	}
	for _, metric := range []string{"eps", "revenue"} {
		actual, forecast := row.Payload[metric+"_actual"], row.Payload[metric+"_estimate"]
		if actual != nil || forecast != nil {
			row.Values = append(row.Values, Value{Metric: metric, Period: period, Actual: decimal(actual), Forecast: decimal(forecast), Unit: "USD"})
		}
	}
	return row, nil
}

var decimalPattern = regexp.MustCompile(`^[+-]?([0-9]+(\.[0-9]*)?|\.[0-9]+)([eE][+-]?[0-9]+)?$`)

func decimal(raw any) *string {
	var value string
	switch n := raw.(type) {
	case json.Number:
		value = n.String()
	case string:
		value = strings.TrimSpace(n)
	}
	if !decimalPattern.MatchString(value) {
		return nil
	}
	return &value
}
