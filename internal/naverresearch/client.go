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
	"time"

	"github.com/mgh3326/fillwire/internal/naverbudget"
)

const (
	APIBaseURL = "https://stock.naver.com/api/stockSecurity/researches/v2"
	userAgent  = "fillwire-naver-research/1.0"
)

var nidPattern = regexp.MustCompile(`^[0-9]+$`)

type BadItemError struct {
	NID    string
	Reason string
}

func (e *BadItemError) Error() string { return e.Reason }
func (e *BadItemError) Code() string  { return e.Reason }

type statusError struct{ status int }

func (e statusError) Error() string { return fmt.Sprintf("http_%d", e.status) }

type HTTPDoer interface {
	Do(*http.Request) (*http.Response, error)
}

type HTTPClient struct {
	HTTP HTTPDoer
	Gate interface {
		Acquire(context.Context) (func(), error)
	}
}

func NewHTTPClient() *HTTPClient {
	return &HTTPClient{HTTP: &http.Client{Timeout: 15 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}, Gate: naverbudget.Default()}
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
	gate := c.Gate
	if gate == nil {
		gate = naverbudget.Default()
	}
	release, err := gate.Acquire(ctx)
	if err != nil {
		return nil, errors.New("request_cancelled")
	}
	defer release()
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
	resp, err := c.HTTP.Do(req)
	if err != nil {
		return nil, errors.New("transport")
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 && resp.StatusCode < 400 {
		return nil, errors.New("redirect_refused")
	}
	if resp.StatusCode != http.StatusOK {
		return nil, statusError{status: resp.StatusCode}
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
	for _, optional := range []json.RawMessage{raw.Size, raw.Total} {
		if len(optional) > 0 && string(optional) != "null" {
			if _, err = jsonInt(optional); err != nil {
				return Page{}, errors.New("invalid_list_response")
			}
		}
	}
	items := make([]Item, 0, len(raw.Items))
	itemErrors := make([]ItemError, 0)
	for i, row := range raw.Items {
		item, err := parseItem(row)
		if err != nil {
			itemErrors = append(itemErrors, ItemError{NID: rawNID(row), Code: err.Error(), Position: i + 1})
			continue
		}
		item.Position = i + 1
		items = append(items, item)
	}
	return Page{Items: items, Errors: itemErrors, Count: len(raw.Items), HasNext: *raw.HasNext, Index: got}, nil
}

func (c *HTTPClient) Detail(ctx context.Context, category, id string) (Detail, error) {
	if !validCategory(category) || !nidPattern.MatchString(id) {
		return Detail{}, errors.New("bad_request")
	}
	body, err := c.get(ctx, category+"/"+id, nil)
	if err != nil {
		var status statusError
		if errors.As(err, &status) && (status.status == http.StatusNotFound || status.status == http.StatusGone) {
			return Detail{}, &BadItemError{NID: id, Reason: status.Error()}
		}
		return Detail{}, err
	}
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(body, &raw); err != nil {
		return Detail{}, &BadItemError{NID: id, Reason: "invalid_detail_response"}
	}
	content := raw
	if wrapped, ok := raw["researchContent"]; ok && string(wrapped) != "null" {
		if err := json.Unmarshal(wrapped, &content); err != nil {
			return Detail{}, &BadItemError{NID: id, Reason: "invalid_detail_response"}
		}
	}
	var out Detail
	nidRaw := content["nid"]
	for key, dst := range map[string]*string{"attachUrl": &out.AttachURL, "attachName": &out.AttachName, "goalPrice": &out.GoalPrice, "opinionText": &out.OpinionText, "opinionType": &out.OpinionType} {
		value, err := providerText(content[key])
		if err == nil {
			*dst = value
		}
	}
	out.NID, err = parseNID(nidRaw)
	if err != nil {
		return Detail{}, &BadItemError{NID: id, Reason: "invalid_detail_response"}
	}
	if out.NID != id {
		return Detail{}, &BadItemError{NID: id, Reason: "detail_nid_mismatch"}
	}
	return out, nil
}

func parseItem(raw json.RawMessage) (Item, error) {
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(raw, &fields); err != nil {
		return Item{}, errors.New("invalid_list_item")
	}
	nidRaw := fields["nid"]
	var item Item
	for key, dst := range map[string]*string{"title": &item.Title, "content": &item.Content, "brokerName": &item.BrokerName, "brokerCode": &item.BrokerCode, "writeDate": &item.WriteDate, "itemCode": &item.ItemCode, "itemName": &item.ItemName, "goalPrice": &item.GoalPrice, "opinionText": &item.OpinionText, "opinionType": &item.OpinionType} {
		value, err := providerText(fields[key])
		if err == nil {
			*dst = value
		}
	}
	nid, err := parseNID(nidRaw)
	if err != nil {
		return Item{}, errors.New("invalid_nid")
	}
	item.NID = nid
	return item, nil
}

func providerText(raw json.RawMessage) (string, error) {
	if len(raw) == 0 || string(raw) == "null" {
		return "", nil
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	var value any
	if err := decoder.Decode(&value); err != nil {
		return "", err
	}
	switch v := value.(type) {
	case string:
		return v, nil
	case json.Number:
		return v.String(), nil
	case bool:
		return strconv.FormatBool(v), nil
	default:
		return "", errors.New("invalid_text")
	}
}

func rawNID(raw json.RawMessage) string {
	var fields map[string]json.RawMessage
	if json.Unmarshal(raw, &fields) != nil {
		return ""
	}
	id, _ := parseNID(fields["nid"])
	return id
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
