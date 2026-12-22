// Package investorflow collects Naver Finance investor trends into the
// Auto Trader investor_flow_snapshots contract.
package investorflow

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"mime"
	"net/http"
	"net/url"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/mgh3326/fillwire/internal/naverbudget"
)

const SourceName = "kr_investor_flow"

// Row is one investor_flow_snapshots upsert. Its identity is market, symbol,
// snapshot_date and source; zero and nil values have the same meaning as AT.
type Row struct {
	Market                         string    `json:"market"`
	Symbol                         string    `json:"symbol"`
	SnapshotDate                   time.Time `json:"snapshot_date"`
	ForeignNet                     *int64    `json:"foreign_net"`
	InstitutionNet                 *int64    `json:"institution_net"`
	IndividualNet                  *int64    `json:"individual_net"`
	ForeignNetBuyRank              *int      `json:"foreign_net_buy_rank"`
	ForeignNetSellRank             *int      `json:"foreign_net_sell_rank"`
	InstitutionNetBuyRank          *int      `json:"institution_net_buy_rank"`
	InstitutionNetSellRank         *int      `json:"institution_net_sell_rank"`
	DoubleBuy                      bool      `json:"double_buy"`
	DoubleSell                     bool      `json:"double_sell"`
	Close                          *float64  `json:"close"`
	ChangeRate                     *float64  `json:"change_rate"`
	Volume                         *int64    `json:"volume"`
	ForeignHoldingShares           *int64    `json:"foreign_holding_shares"`
	ForeignHoldingRate             *float64  `json:"foreign_holding_rate"`
	ForeignConsecutiveBuyDays      *int      `json:"foreign_consecutive_buy_days"`
	ForeignConsecutiveSellDays     *int      `json:"foreign_consecutive_sell_days"`
	InstitutionConsecutiveBuyDays  *int      `json:"institution_consecutive_buy_days"`
	InstitutionConsecutiveSellDays *int      `json:"institution_consecutive_sell_days"`
	IndividualConsecutiveBuyDays   *int      `json:"individual_consecutive_buy_days"`
	IndividualConsecutiveSellDays  *int      `json:"individual_consecutive_sell_days"`
	Source                         string    `json:"source"`
	CollectedAt                    time.Time `json:"collected_at"`
}

// Fetcher returns provider trend rows for one symbol.
type Fetcher interface {
	Fetch(context.Context, string, int) ([]Trend, map[string]int, error)
}

// Trend is a row from Naver's trend response. Partial marks a trading session
// whose foreign, institution or individual value is missing or invalid. Partial
// sessions are never emitted, but they keep their place in the sequence so they
// still break streaks, as AT's per-investor streak calculation does.
type Trend struct {
	Date                                      time.Time
	ForeignNet, InstitutionNet, IndividualNet *int64
	Close, ChangeRate, ForeignHoldingRate     *float64
	Volume, ForeignHoldingShares              *int64
	Partial                                   bool
}

// Client reads the public Naver Finance trend endpoint.
type Client struct {
	HTTP    *http.Client
	BaseURL string
	Gate    *naverbudget.Gate
}

func NewClient() *Client {
	return &Client{HTTP: &http.Client{Timeout: 15 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}, BaseURL: "https://m.stock.naver.com/api/stock"}
}

type providerRow struct {
	BizDate     json.RawMessage `json:"bizdate"`
	Foreign     json.RawMessage `json:"foreignerPureBuyQuant"`
	Institution json.RawMessage `json:"organPureBuyQuant"`
	Individual  json.RawMessage `json:"individualPureBuyQuant"`
	Close       json.RawMessage `json:"closePrice"`
	Volume      json.RawMessage `json:"accumulatedTradingVolume"`
	HoldingRate json.RawMessage `json:"foreignerHoldRatio"`
}

func rawText(raw json.RawMessage) (string, bool) {
	trimmed := strings.TrimSpace(string(raw))
	if trimmed == "" || trimmed == "null" {
		return "", true
	}
	if strings.HasPrefix(trimmed, `"`) {
		var value string
		if err := json.Unmarshal(raw, &value); err != nil {
			return "", false
		}
		return value, true
	}
	if strings.HasPrefix(trimmed, "-") || (trimmed[0] >= '0' && trimmed[0] <= '9') {
		return trimmed, true
	}
	return "", false
}

func rawSigned(raw json.RawMessage) (*int64, bool) {
	text, ok := rawText(raw)
	if !ok {
		return nil, false
	}
	trimmed := strings.TrimSpace(string(raw))
	if strings.HasPrefix(trimmed, `"`) || trimmed == "" || trimmed == "null" {
		return parseSigned(text)
	}
	integer, err := strconv.ParseInt(trimmed, 10, 64)
	if err == nil {
		return &integer, true
	}
	number, err := strconv.ParseFloat(trimmed, 64)
	if err != nil || math.IsNaN(number) || math.IsInf(number, 0) || math.Trunc(number) != number || number < math.MinInt64 || number >= math.MaxInt64 {
		return nil, false
	}
	integer = int64(number)
	return &integer, true
}

func rawDecimal(raw json.RawMessage) (*float64, bool) {
	text, ok := rawText(raw)
	if !ok {
		return nil, false
	}
	return parseDecimal(text)
}

func parseSigned(text string) (*int64, bool) {
	text = strings.TrimSpace(text)
	if text == "" {
		return nil, true
	}
	if !signedIntegerPattern.MatchString(text) {
		return nil, false
	}
	n, err := strconv.ParseInt(strings.ReplaceAll(text, ",", ""), 10, 64)
	if err != nil {
		return nil, false
	}
	return &n, true
}

var signedIntegerPattern = regexp.MustCompile(`^[+-]?([0-9]+|[0-9]{1,3}(,[0-9]{3})+)$`)

func parseDecimal(text string) (*float64, bool) {
	text = strings.TrimSuffix(strings.ReplaceAll(strings.TrimSpace(text), ",", ""), "%")
	if text == "" {
		return nil, true
	}
	n, err := strconv.ParseFloat(text, 64)
	if err != nil || math.IsNaN(n) || math.IsInf(n, 0) {
		return nil, false
	}
	return &n, true
}

// Parse validates and maps the recorded provider response using AT's row
// semantics. Naver close is stored as delivered and change is in percent.
func Parse(body []byte, days int) ([]Trend, map[string]int, error) {
	var raw []json.RawMessage
	if err := json.Unmarshal(body, &raw); err != nil {
		return nil, nil, errors.New("investorflow: invalid provider JSON")
	}
	if raw == nil && strings.TrimSpace(string(body)) != "[]" {
		return nil, map[string]int{"payload is not a JSON list": 1}, nil
	}
	var rows []Trend
	skipped := map[string]int{}
	complete := 0
	for index, item := range raw {
		// The window is the newest `days` complete sessions. Partial sessions
		// inside that window stay in the sequence so they can break streaks.
		if complete >= days {
			break
		}
		var provider providerRow
		if err := json.Unmarshal(item, &provider); err != nil {
			skipped["row is not an object"]++
			continue
		}
		bizDate, validDate := rawText(provider.BizDate)
		date, err := time.Parse("20060102", strings.TrimSpace(bizDate))
		if !validDate || err != nil {
			skipped["invalid date"]++
			continue
		}
		foreign, ok1 := rawSigned(provider.Foreign)
		institution, ok2 := rawSigned(provider.Institution)
		individual, ok3 := rawSigned(provider.Individual)
		partial := !(ok1 && foreign != nil && ok2 && institution != nil && ok3 && individual != nil)
		if partial {
			skipped["invalid numeric field"]++
		} else {
			complete++
		}
		closeInt, _ := rawSigned(provider.Close)
		var closeValue *float64
		if closeInt != nil {
			value := float64(*closeInt)
			closeValue = &value
		}
		volume, _ := rawSigned(provider.Volume)
		holding, _ := rawDecimal(provider.HoldingRate)
		// AT derives change_rate from today's provider close and the next
		// (previous trading day) row's provider close. The oldest row is NULL.
		var change *float64
		if closeValue != nil && index+1 < len(raw) {
			var previousRow providerRow
			_ = json.Unmarshal(raw[index+1], &previousRow)
			previousInt, valid := rawSigned(previousRow.Close)
			if valid && previousInt != nil && *previousInt != 0 {
				previous := float64(*previousInt)
				pct := (*closeValue - previous) / previous * 100
				change = &pct
			}
		}
		rows = append(rows, Trend{Date: date, ForeignNet: foreign, InstitutionNet: institution, IndividualNet: individual, Close: closeValue, ChangeRate: change, Volume: volume, ForeignHoldingRate: holding, Partial: partial})
	}
	return rows, skipped, nil
}

func (c *Client) Fetch(ctx context.Context, symbol string, days int) ([]Trend, map[string]int, error) {
	base := strings.TrimRight(c.BaseURL, "/")
	u, err := url.Parse(base + "/" + url.PathEscape(symbol) + "/trend")
	if err != nil || u.Scheme != "https" || u.Host != "m.stock.naver.com" {
		return nil, nil, errors.New("investorflow: provider URL refused")
	}
	q := u.Query()
	q.Set("pageSize", strconv.Itoa(days))
	u.RawQuery = q.Encode()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
	if err != nil {
		return nil, nil, errors.New("investorflow: request failed")
	}
	h := c.HTTP
	if h == nil {
		h = NewClient().HTTP
	}
	gate := c.Gate
	if gate == nil {
		gate = naverbudget.Default()
	}
	release, err := gate.Acquire(ctx)
	if err != nil {
		return nil, nil, errors.New("investorflow: provider request budget unavailable")
	}
	defer release()
	resp, err := h.Do(req)
	if err != nil {
		return nil, nil, errors.New("investorflow: provider request failed")
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, nil, fmt.Errorf("investorflow: provider status %d", resp.StatusCode)
	}
	mediaType, _, mediaErr := mime.ParseMediaType(resp.Header.Get("Content-Type"))
	if mediaErr != nil || mediaType != "application/json" {
		return nil, nil, errors.New("investorflow: provider response is not JSON")
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, (2<<20)+1))
	if err != nil || len(body) > 2<<20 {
		return nil, nil, errors.New("investorflow: provider response unreadable")
	}
	return Parse(body, days)
}

func normalize(symbol string) string { return strings.ToUpper(strings.TrimSpace(symbol)) }

// Build converts successful per-symbol responses into the AT snapshot rows.
// A failed symbol is omitted and reported; successful symbols remain usable.
func Build(ctx context.Context, symbols []string, fetch Fetcher, days int, at time.Time, concurrency int) ([]Row, []string) {
	if concurrency < 1 {
		concurrency = 1
	}
	if days < 1 {
		days = 5
	}
	semaphore := make(chan struct{}, concurrency)
	type result struct {
		sessions []session
		warning  string
	}
	results := make([]result, len(symbols))
	var wg sync.WaitGroup
	for i, symbol := range symbols {
		i, symbol := i, normalize(symbol)
		wg.Add(1)
		go func() {
			defer wg.Done()
			semaphore <- struct{}{}
			defer func() { <-semaphore }()
			trends, skipped, err := fetch.Fetch(ctx, symbol, days)
			if err != nil {
				results[i].warning = symbol + ": fetch failed"
				return
			}
			if skipped != nil {
				keys := make([]string, 0, len(skipped))
				for key := range skipped {
					keys = append(keys, key)
				}
				sort.Strings(keys)
				for _, key := range keys {
					results[i].warning += fmt.Sprintf("%s: %d row(s) skipped: %s; ", symbol, skipped[key], key)
				}
			}
			emitted := 0
			for _, trend := range trends {
				individual := trend.IndividualNet
				// A partial session never derives a value: its missing investor stays nil.
				if individual == nil && !trend.Partial && trend.ForeignNet != nil && trend.InstitutionNet != nil {
					n := -(*trend.ForeignNet + *trend.InstitutionNet)
					individual = &n
				}
				row := Row{Market: "kr", Symbol: symbol, SnapshotDate: trend.Date, ForeignNet: trend.ForeignNet, InstitutionNet: trend.InstitutionNet, IndividualNet: individual, Close: trend.Close, ChangeRate: trend.ChangeRate, Volume: trend.Volume, ForeignHoldingShares: trend.ForeignHoldingShares, ForeignHoldingRate: trend.ForeignHoldingRate, DoubleBuy: trend.ForeignNet != nil && trend.InstitutionNet != nil && *trend.ForeignNet > 0 && *trend.InstitutionNet > 0, DoubleSell: trend.ForeignNet != nil && trend.InstitutionNet != nil && *trend.ForeignNet < 0 && *trend.InstitutionNet < 0, Source: "naver_finance", CollectedAt: at.UTC()}
				results[i].sessions = append(results[i].sessions, session{row: row, emit: !trend.Partial})
				if !trend.Partial {
					emitted++
				}
			}
			if emitted == 0 {
				results[i].warning += symbol + ": no investor-flow rows returned"
			}
		}()
	}
	wg.Wait()
	var sessions []session
	var warnings []string
	for _, result := range results {
		sessions = append(sessions, result.sessions...)
		if result.warning != "" {
			warnings = append(warnings, strings.TrimSuffix(result.warning, "; "))
		}
	}
	rows := applyRanksAndStreaks(sessions)
	sort.Slice(rows, func(i, j int) bool {
		if rows[i].Symbol != rows[j].Symbol {
			return rows[i].Symbol < rows[j].Symbol
		}
		return rows[i].SnapshotDate.Before(rows[j].SnapshotDate)
	})
	return rows, warnings
}

// BuildBatches mirrors AT's 100-symbol job batches. Ranking runs within each
// batch, while each symbol's streak remains local to its own five-day series.
func BuildBatches(ctx context.Context, symbols []string, fetch Fetcher, days int, at time.Time, concurrency, batchSize int) ([]Row, []string) {
	if batchSize < 1 {
		batchSize = 100
	}
	var allRows []Row
	var allWarnings []string
	for start := 0; start < len(symbols); start += batchSize {
		end := min(start+batchSize, len(symbols))
		rows, warnings := Build(ctx, symbols[start:end], fetch, days, at, concurrency)
		allRows = append(allRows, rows...)
		allWarnings = append(allWarnings, warnings...)
	}
	return allRows, allWarnings
}

// session is one provider trading session of a symbol. Only complete sessions
// are emitted and ranked; partial sessions stay in the per-symbol sequence so
// that they break streaks where AT's calculation would.
type session struct {
	row  Row
	emit bool
}

func applyRanksAndStreaks(sessions []session) []Row {
	rows := make([]Row, len(sessions))
	emit := make([]bool, len(sessions))
	byDate := map[string][]int{}
	bySymbol := map[string][]int{}
	for i, s := range sessions {
		rows[i], emit[i] = s.row, s.emit
		bySymbol[s.row.Symbol] = append(bySymbol[s.row.Symbol], i)
		if s.emit {
			date := s.row.SnapshotDate.Format("2006-01-02")
			byDate[date] = append(byDate[date], i)
		}
	}
	// Rank values are dense positional ranks, matching AT's Python sorted order.
	for _, indices := range byDate {
		rank(indices, rows, func(r Row) *int64 { return r.ForeignNet }, func(i, n int) { rows[i].ForeignNetBuyRank = &n }, func(i, n int) { rows[i].ForeignNetSellRank = &n })
		rank(indices, rows, func(r Row) *int64 { return r.InstitutionNet }, func(i, n int) { rows[i].InstitutionNetBuyRank = &n }, func(i, n int) { rows[i].InstitutionNetSellRank = &n })
	}
	for _, indices := range bySymbol {
		sort.Slice(indices, func(i, j int) bool { return rows[indices[i]].SnapshotDate.After(rows[indices[j]].SnapshotDate) })
		streak(indices, rows, emit, func(r Row) *int64 { return r.ForeignNet }, func(i, n int, buy bool) {
			if buy {
				rows[i].ForeignConsecutiveBuyDays = &n
			} else {
				rows[i].ForeignConsecutiveSellDays = &n
			}
		})
		streak(indices, rows, emit, func(r Row) *int64 { return r.InstitutionNet }, func(i, n int, buy bool) {
			if buy {
				rows[i].InstitutionConsecutiveBuyDays = &n
			} else {
				rows[i].InstitutionConsecutiveSellDays = &n
			}
		})
		streak(indices, rows, emit, func(r Row) *int64 { return r.IndividualNet }, func(i, n int, buy bool) {
			if buy {
				rows[i].IndividualConsecutiveBuyDays = &n
			} else {
				rows[i].IndividualConsecutiveSellDays = &n
			}
		})
	}
	var out []Row
	for i, row := range rows {
		if emit[i] {
			out = append(out, row)
		}
	}
	return out
}

func rank(indices []int, rows []Row, value func(Row) *int64, setBuy, setSell func(int, int)) {
	var buys, sells []int
	for _, idx := range indices {
		v := value(rows[idx])
		if v == nil || *v == 0 {
			continue
		}
		if *v > 0 {
			buys = append(buys, idx)
		} else {
			sells = append(sells, idx)
		}
	}
	sort.SliceStable(buys, func(i, j int) bool { return *value(rows[buys[i]]) > *value(rows[buys[j]]) })
	sort.SliceStable(sells, func(i, j int) bool { return *value(rows[sells[i]]) < *value(rows[sells[j]]) })
	for position, idx := range buys {
		setBuy(idx, position+1)
	}
	for position, idx := range sells {
		setSell(idx, position+1)
	}
}

// streak counts consecutive sessions with the same sign, newest first. indices
// holds every session of one symbol, so a partial or zero session ends the run.
func streak(indices []int, rows []Row, emit []bool, value func(Row) *int64, set func(int, int, bool)) {
	for pos, idx := range indices {
		if !emit[idx] {
			continue
		}
		v := value(rows[idx])
		if v == nil || *v == 0 {
			continue
		}
		sign := *v > 0
		n := 0
		for _, next := range indices[pos:] {
			x := value(rows[next])
			if x == nil || *x == 0 || (*x > 0) != sign {
				break
			}
			n++
		}
		set(idx, n, sign)
	}
}
