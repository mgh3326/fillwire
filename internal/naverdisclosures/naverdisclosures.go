// Package naverdisclosures polls Naver's per-symbol KR disclosure feed.
package naverdisclosures

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"golang.org/x/text/unicode/norm"
	"io"
	"mime"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/mgh3326/fillwire/internal/eventscheduler"
	"github.com/mgh3326/fillwire/internal/krcandles"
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
type Event struct {
	Symbol, ID, Title, EventDate, RawTime string
	ProviderAt, ReceivedAt                time.Time
	Raw                                   map[string]any
	DartReceipt                           *string
}
type Store interface {
	Newest(context.Context, string) (*time.Time, error)
	DART(context.Context, string, string, string) ([]string, error)
	InsertBatch(context.Context, []Event) (int, error)
}
type Source struct {
	Client  Client
	Targets TargetSource
	Store   Store
	Now     func() time.Time
}

type scanCursor struct {
	Frontier *time.Time `json:"frontier,omitempty"`
	NextPage int        `json:"next_page"`
}

func Parse(symbol string, row map[string]any) (Disclosure, error) {
	id := fmt.Sprint(row["disclosureId"])
	if id == "<nil>" || id == "" {
		return Disclosure{}, errors.New("naver_disclosures: id missing")
	}
	title, ok := row["title"].(string)
	if !ok || strings.TrimSpace(title) == "" {
		return Disclosure{}, errors.New("naver_disclosures: title missing")
	}
	raw, ok := row["datetime"].(string)
	if !ok || strings.TrimSpace(raw) == "" {
		return Disclosure{}, errors.New("naver_disclosures: datetime missing")
	}
	parsed, err := time.Parse(time.RFC3339Nano, raw)
	if err != nil {
		parsed, err = time.ParseInLocation("2006-01-02T15:04:05", raw, time.FixedZone("Asia/Seoul", 9*60*60))
	}
	if err != nil {
		parsed, err = time.ParseInLocation("2006-01-02 15:04:05", raw, time.FixedZone("Asia/Seoul", 9*60*60))
	}
	if err != nil {
		return Disclosure{}, errors.New("naver_disclosures: datetime invalid")
	}
	return Disclosure{ID: id, Symbol: symbol, Title: strings.TrimSpace(title), RawTime: raw, ProviderAt: parsed.UTC()}, nil
}

func normTitle(s string) string {
	return strings.Join(strings.Fields(norm.NFKC.String(s)), " ")
}

func (s *Source) Poll(ctx context.Context, previous json.RawMessage) (json.RawMessage, any, error) {
	if s.Client == nil || s.Targets == nil || s.Store == nil {
		return nil, nil, errors.New("naver_disclosures: dependency unavailable")
	}
	now := time.Now
	if s.Now != nil {
		now = s.Now
	}
	symbols, err := s.Targets.Symbols(ctx)
	if err != nil {
		return nil, nil, err
	}
	if len(symbols) > 30 {
		symbols = symbols[:30]
	}
	cursors := map[string]scanCursor{}
	if len(previous) > 0 {
		if err := json.Unmarshal(previous, &cursors); err != nil {
			return previous, map[string]any{"symbols": len(symbols), "errors": 1}, errors.New("naver_disclosures: scan cursor invalid")
		}
		for _, state := range cursors {
			if state.NextPage < 1 {
				return previous, map[string]any{"symbols": len(symbols), "errors": 1}, errors.New("naver_disclosures: scan cursor invalid")
			}
		}
	}
	inserted, observed, pages, errorsN := 0, 0, 0, 0
	completed := 0
	for _, symbol := range symbols {
		state, hasState := cursors[symbol]
		if !hasState {
			frontier, err := s.Store.Newest(ctx, symbol)
			if err != nil {
				errorsN++
				continue
			}
			state = scanCursor{Frontier: frontier, NextPage: 1}
		}
		page := state.NextPage
		failed := false
		for count := 0; count < 5; count++ {
			rows, err := s.Client.Page(ctx, symbol, page)
			pages++
			if err != nil {
				errorsN++
				cursors[symbol] = scanCursor{Frontier: state.Frontier, NextPage: maxInt(1, page-1)}
				failed = true
				break
			}
			if len(rows) == 0 {
				delete(cursors, symbol)
				completed++
				break
			}
			parsedRows := make([]Disclosure, 0, len(rows))
			receivedAt := now().UTC()
			for _, row := range rows {
				d, parseErr := Parse(symbol, row)
				if parseErr != nil {
					errorsN++
					failed = true
					break
				}
				parsedRows = append(parsedRows, d)
			}
			if failed {
				cursors[symbol] = scanCursor{Frontier: state.Frontier, NextPage: maxInt(1, page-1)}
				break
			}
			batch := make([]Event, 0, len(parsedRows))
			stop := false
			for _, d := range parsedRows {
				observed++
				var receipt *string
				darts, matchErr := s.Store.DART(ctx, symbol, d.EventDate(), normTitle(d.Title))
				if matchErr == nil && len(darts) == 1 {
					receipt = &darts[0]
				} else if matchErr != nil {
					errorsN++
					failed = true
					break
				}
				var raw map[string]any
				for _, candidate := range rows {
					if fmt.Sprint(candidate["disclosureId"]) == d.ID {
						raw = candidate
						break
					}
				}
				ev := Event{Symbol: symbol, ID: d.ID, Title: d.Title, EventDate: d.EventDate(), RawTime: d.RawTime, ProviderAt: d.ProviderAt, ReceivedAt: receivedAt, Raw: raw, DartReceipt: receipt}
				batch = append(batch, ev)
				if state.Frontier != nil && !d.ProviderAt.After(*state.Frontier) {
					stop = true
				}
			}
			if failed {
				cursors[symbol] = scanCursor{Frontier: state.Frontier, NextPage: maxInt(1, page-1)}
				break
			}
			added, writeErr := s.Store.InsertBatch(ctx, batch)
			if writeErr != nil {
				errorsN++
				cursors[symbol] = scanCursor{Frontier: state.Frontier, NextPage: maxInt(1, page-1)}
				failed = true
				break
			}
			inserted += added
			if stop {
				delete(cursors, symbol)
				completed++
				break
			}
			page++
			if count == 4 {
				cursors[symbol] = scanCursor{Frontier: state.Frontier, NextPage: maxInt(1, page-1)}
				completed++
			}
		}
		if !failed && !hasState && page == 1 {
			delete(cursors, symbol)
		}
	}
	next, _ := json.Marshal(cursors)
	summary := map[string]any{"symbols": len(symbols), "pages": pages, "observed": observed, "inserted": inserted, "errors": errorsN}
	if len(symbols) > 0 && completed == 0 {
		return next, summary, errors.New("naver_disclosures: all symbol scans failed")
	}
	if errorsN > 0 {
		return next, summary, errors.New("naver_disclosures: partial scan failed")
	}
	return next, summary, nil
}

func maxInt(a, b int) int {
	if a > b {
		return a
	}
	return b
}
func (d Disclosure) EventDate() string {
	return d.ProviderAt.In(time.FixedZone("Asia/Seoul", 9*60*60)).Format("2006-01-02")
}

type HTTPClient struct {
	HTTP *http.Client
	mu   sync.Mutex
	last time.Time
}

func (c *HTTPClient) pace(ctx context.Context) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.last.IsZero() {
		wait := time.Until(c.last.Add(500 * time.Millisecond))
		if wait > 0 {
			timer := time.NewTimer(wait)
			defer timer.Stop()
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-timer.C:
			}
		}
	}
	c.last = time.Now()
	return nil
}

func (c *HTTPClient) Page(ctx context.Context, symbol string, page int) ([]map[string]any, error) {
	if len(symbol) != 6 || page < 1 || page > 500 {
		return nil, errors.New("naver_disclosures: request refused")
	}
	if err := c.pace(ctx); err != nil {
		return nil, errors.New("naver_disclosures: rate wait canceled")
	}
	u := url.URL{Scheme: "https", Host: Host, Path: "/api/stock/" + symbol + "/disclosure"}
	q := u.Query()
	q.Set("page", fmt.Sprint(page))
	q.Set("pageSize", "20")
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
	var payload any
	if err := json.Unmarshal(body, &payload); err != nil {
		return nil, errors.New("naver_disclosures: invalid JSON")
	}
	if rows, ok := payload.([]any); ok {
		out := []map[string]any{}
		for _, v := range rows {
			if m, ok := v.(map[string]any); ok {
				out = append(out, m)
			}
		}
		return out, nil
	}
	if obj, ok := payload.(map[string]any); ok {
		for _, key := range []string{"disclosures", "items", "list"} {
			if rows, ok := obj[key].([]any); ok {
				out := []map[string]any{}
				for _, v := range rows {
					if m, ok := v.(map[string]any); ok {
						out = append(out, m)
					}
				}
				return out, nil
			}
		}
	}
	return nil, errors.New("naver_disclosures: response shape")
}

type TargetAPI struct {
	Client             *http.Client
	URL, Header, Token string
}

func (t TargetAPI) Symbols(ctx context.Context) ([]string, error) {
	set, err := krcandles.FetchTargets(ctx, t.Client, t.URL, t.Header, t.Token)
	if err != nil {
		return nil, err
	}
	if len(set.Symbols) > 30 {
		set.Symbols = set.Symbols[:30]
	}
	return set.Symbols, nil
}

var _ eventscheduler.Source = (*Source)(nil)
