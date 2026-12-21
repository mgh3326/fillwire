package naverresearch

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	APIBaseURL = "https://stock.naver.com/api/stockSecurity/researches/v2"
	userAgent  = "fillwire-naver-research/1.0"
)

var nidPattern = regexp.MustCompile(`^[0-9]+$`)

type HTTPDoer interface {
	Do(*http.Request) (*http.Response, error)
}

type HTTPClient struct {
	HTTP  HTTPDoer
	mu    sync.Mutex
	last  time.Time
	Now   func() time.Time
	Sleep func(context.Context, time.Duration) error
}

func NewHTTPClient() *HTTPClient {
	return &HTTPClient{HTTP: &http.Client{Timeout: 15 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}, Now: time.Now, Sleep: sleepContext}
}

func sleepContext(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

func (c *HTTPClient) get(ctx context.Context, path string, q url.Values) ([]byte, error) {
	if c.HTTP == nil {
		return nil, errors.New("client_unconfigured")
	}
	now := time.Now
	if c.Now != nil {
		now = c.Now
	}
	sleep := sleepContext
	if c.Sleep != nil {
		sleep = c.Sleep
	}
	c.mu.Lock()
	delay := 500*time.Millisecond - now().Sub(c.last)
	c.mu.Unlock()
	if delay > 0 {
		if err := sleep(ctx, delay); err != nil {
			return nil, errors.New("request_cancelled")
		}
	}
	u, _ := url.Parse(APIBaseURL + "/" + strings.TrimLeft(path, "/"))
	if q != nil {
		u.RawQuery = q.Encode()
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
	if err != nil {
		return nil, errors.New("request_failed")
	}
	req.Header.Set("Accept", "application/json")
	req.Header.Set("User-Agent", userAgent)
	c.mu.Lock()
	c.last = now()
	c.mu.Unlock()
	resp, err := c.HTTP.Do(req)
	if err != nil {
		return nil, errors.New("transport")
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 && resp.StatusCode < 400 {
		return nil, errors.New("redirect_refused")
	}
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("http_%d", resp.StatusCode)
	}
	if ct := strings.ToLower(strings.TrimSpace(strings.Split(resp.Header.Get("Content-Type"), ";")[0])); ct != "application/json" {
		return nil, errors.New("invalid_content_type")
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, 2<<20))
	if err != nil {
		return nil, errors.New("response_read")
	}
	if len(body) >= 2<<20 {
		return nil, errors.New("response_too_large")
	}
	return body, nil
}

func (c *HTTPClient) List(ctx context.Context, category string, size, index int) (Page, error) {
	if !validCategory(category) || size < 1 || size > 100 || index < 0 {
		return Page{}, errors.New("bad_request")
	}
	q := url.Values{"size": {strconv.Itoa(size)}, "index": {strconv.Itoa(index)}}
	body, err := c.get(ctx, category, q)
	if err != nil {
		return Page{}, err
	}
	var raw struct {
		HasNext *bool             `json:"hasNext"`
		Items   []json.RawMessage `json:"items"`
		Index   json.RawMessage   `json:"index"`
		Size    json.RawMessage   `json:"size"`
		Total   json.RawMessage   `json:"totalCount"`
	}
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.UseNumber()
	if err := dec.Decode(&raw); err != nil || raw.HasNext == nil || raw.Items == nil {
		return Page{}, errors.New("invalid_list_response")
	}
	got, err := jsonInt(raw.Index)
	if err != nil || got != index {
		return Page{}, errors.New("list_index_mismatch")
	}
	if _, err = jsonInt(raw.Size); err != nil {
		return Page{}, errors.New("invalid_list_response")
	}
	if _, err = jsonInt(raw.Total); err != nil {
		return Page{}, errors.New("invalid_list_response")
	}
	items := make([]Item, 0, len(raw.Items))
	for _, row := range raw.Items {
		item, err := parseItem(row)
		if err != nil {
			return Page{}, err
		}
		items = append(items, item)
	}
	return Page{Items: items, HasNext: *raw.HasNext, Index: got}, nil
}

func (c *HTTPClient) Detail(ctx context.Context, category, id string) (Detail, error) {
	if !validCategory(category) || !nidPattern.MatchString(id) {
		return Detail{}, errors.New("bad_request")
	}
	body, err := c.get(ctx, category+"/"+id, nil)
	if err != nil {
		return Detail{}, err
	}
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(body, &raw); err != nil {
		return Detail{}, errors.New("invalid_detail_response")
	}
	content := raw
	if wrapped, ok := raw["researchContent"]; ok && string(wrapped) != "null" {
		if err := json.Unmarshal(wrapped, &content); err != nil {
			return Detail{}, errors.New("invalid_detail_response")
		}
	}
	var out Detail
	nidRaw := content["nid"]
	delete(content, "nid")
	if err := json.Unmarshal(mustJSON(content), &out); err != nil {
		return Detail{}, errors.New("invalid_detail_response")
	}
	out.NID, err = parseNID(nidRaw)
	if err != nil {
		return Detail{}, errors.New("invalid_detail_response")
	}
	if out.NID != id {
		return Detail{}, errors.New("detail_nid_mismatch")
	}
	return out, nil
}

func parseItem(raw json.RawMessage) (Item, error) {
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(raw, &fields); err != nil {
		return Item{}, errors.New("invalid_list_item")
	}
	nidRaw := fields["nid"]
	delete(fields, "nid")
	var item Item
	if err := json.Unmarshal(mustJSON(fields), &item); err != nil {
		return Item{}, errors.New("invalid_list_item")
	}
	nid, err := parseNID(nidRaw)
	if err != nil {
		return Item{}, errors.New("invalid_nid")
	}
	item.NID = nid
	for _, k := range []string{"title", "content", "brokerName", "brokerCode", "writeDate", "itemCode", "itemName", "goalPrice", "opinionText", "opinionType"} {
		v, ok := fields[k]
		if ok && string(v) != "null" {
			var s string
			if err := json.Unmarshal(v, &s); err != nil {
				return Item{}, fmt.Errorf("invalid_%s", k)
			}
		}
	}
	return item, nil
}

func parseNID(raw json.RawMessage) (string, error) {
	var value string
	if json.Unmarshal(raw, &value) == nil && nidPattern.MatchString(value) {
		return value, nil
	}
	var number json.Number
	if json.Unmarshal(raw, &number) == nil && nidPattern.MatchString(number.String()) {
		return number.String(), nil
	}
	return "", errors.New("invalid_nid")
}

func jsonInt(raw json.RawMessage) (int, error) {
	var n json.Number
	if err := json.Unmarshal(raw, &n); err != nil {
		return 0, err
	}
	v, err := strconv.Atoi(n.String())
	if err != nil || v < 0 {
		return 0, errors.New("invalid_integer")
	}
	return v, nil
}
func mustJSON(v any) []byte { b, _ := json.Marshal(v); return b }
func validCategory(v string) bool {
	for _, c := range Categories {
		if c == v {
			return true
		}
	}
	return false
}
