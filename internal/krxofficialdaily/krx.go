// Package krxofficialdaily collects KRX Open API official daily trading rows.
package krxofficialdaily

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net/http"
	"net/url"
	"os"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/mgh3326/fillwire/internal/eventscheduler"
	"github.com/mgh3326/fillwire/internal/kst"
	"github.com/mgh3326/fillwire/internal/netpolicy"
)

const (
	AuthKeyEnv = "KRX_OPENAPI_AUTH_KEY"
	host       = "data-dbg.krx.co.kr"
	sourceName = "krx_openapi"
)

var (
	shortCode = regexp.MustCompile(`^[0-9A-Z]{6}$`)
	decimal   = regexp.MustCompile(`^[+-]?(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)(?:[eE][+-]?[0-9]+)?$`)
	endpoints = map[string]string{
		"kospi":  "https://data-dbg.krx.co.kr/svc/apis/sto/stk_bydd_trd",
		"kosdaq": "https://data-dbg.krx.co.kr/svc/apis/sto/ksq_bydd_trd",
	}
)

type CodeError struct {
	code string
	err  error
}

func (e *CodeError) Error() string { return e.code }
func (e *CodeError) Code() string  { return e.code }
func (e *CodeError) Unwrap() error { return e.err }

func coded(code string) error { return &CodeError{code: code} }

func openPingErrorCode(err error) string {
	var codeErr interface{ Code() string }
	if errors.As(err, &codeErr) && codeErr.Code() == "wrong_role" {
		return "wrong_role"
	}
	return "database_connect"
}

type HTTPDoer interface {
	Do(*http.Request) (*http.Response, error)
}

// Client only sends requests to the exact KRX debug host over HTTPS.
type Client struct {
	HTTP  HTTPDoer
	key   string
	pacer *requestPacer
}

const requestInterval = time.Second

type requestPacer struct {
	gate        chan struct{}
	lastRequest time.Time
	now         func() time.Time
	wait        func(context.Context, time.Duration) error
}

var requestPacers = struct {
	sync.Mutex
	byKey map[string]*requestPacer
}{byKey: make(map[string]*requestPacer)}

func pacerForKey(key string) *requestPacer {
	requestPacers.Lock()
	defer requestPacers.Unlock()
	if pacer := requestPacers.byKey[key]; pacer != nil {
		return pacer
	}
	pacer := &requestPacer{gate: make(chan struct{}, 1)}
	pacer.gate <- struct{}{}
	requestPacers.byKey[key] = pacer
	return pacer
}

func waitForRequestInterval(ctx context.Context, delay time.Duration) error {
	if delay <= 0 {
		return nil
	}
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func (p *requestPacer) acquire(ctx context.Context) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-p.gate:
	}
	if err := ctx.Err(); err != nil {
		p.release()
		return err
	}
	now := time.Now
	if p.now != nil {
		now = p.now
	}
	if !p.lastRequest.IsZero() {
		delay := p.lastRequest.Add(requestInterval).Sub(now())
		wait := waitForRequestInterval
		if p.wait != nil {
			wait = p.wait
		}
		if err := wait(ctx, delay); err != nil {
			p.release()
			return err
		}
	}
	if err := ctx.Err(); err != nil {
		p.release()
		return err
	}
	return nil
}

func (p *requestPacer) release() { p.gate <- struct{}{} }

func (p *requestPacer) attemptReturned() {
	now := time.Now
	if p.now != nil {
		now = p.now
	}
	p.lastRequest = now()
	p.release()
}

func (*Client) String() string   { return "Client(auth_key=<redacted>)" }
func (*Client) GoString() string { return "Client(auth_key=<redacted>)" }

func NewClientFromEnv() (*Client, error) {
	return NewClient(os.Getenv(AuthKeyEnv))
}

func NewClient(key string) (*Client, error) {
	if strings.TrimSpace(key) == "" {
		return nil, coded("missing_auth_key")
	}
	normalizedKey := strings.TrimSpace(key)
	return &Client{key: normalizedKey, pacer: pacerForKey(normalizedKey), HTTP: &http.Client{
		Timeout:       15 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}}, nil
}

func (c *Client) Fetch(ctx context.Context, market string, day time.Time) (json.RawMessage, error) {
	endpoint, ok := endpoints[market]
	if !ok {
		return nil, coded("invalid_market")
	}
	u, _ := url.Parse(endpoint)
	if u.Scheme != "https" || u.Hostname() != host || u.Port() != "" {
		return nil, coded("host_refused")
	}
	q := u.Query()
	q.Set("basDd", day.Format("20060102"))
	u.RawQuery = q.Encode()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
	if err != nil {
		return nil, coded("request_failed")
	}
	req.Header.Set("AUTH_KEY", c.key)
	req.Header.Set("Accept", "application/json")
	req.Header.Set("User-Agent", "fillwire-krx-official-daily/1.0")
	client := c.HTTP
	if client == nil {
		return nil, coded("client_unconfigured")
	}
	pacer := c.pacer
	if pacer == nil {
		// A Client built as a struct literal has no pacer; use the process-wide pacer that
		// NewClient would have chosen for this key, so a literal cannot bypass pacing.
		pacer = pacerForKey(strings.TrimSpace(c.key))
	}
	if err := pacer.acquire(ctx); err != nil {
		return nil, coded("request_failed")
	}
	resp, err := client.Do(req)
	pacer.attemptReturned()
	if err != nil {
		return nil, coded("transport")
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 && resp.StatusCode < 400 {
		return nil, coded("redirect_refused")
	}
	if resp.StatusCode == http.StatusUnauthorized {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
		var response struct {
			Message string `json:"respMsg"`
		}
		_ = json.Unmarshal(body, &response)
		switch response.Message {
		case "Unauthorized Key":
			return nil, coded("unauthorized_key")
		case "Unauthorized API Call":
			return nil, coded("service_not_approved")
		default:
			return nil, coded("http_401_unclassified")
		}
	}
	if resp.StatusCode != http.StatusOK {
		return nil, coded(fmt.Sprintf("http_%d", resp.StatusCode))
	}
	if ct := strings.ToLower(strings.TrimSpace(strings.Split(resp.Header.Get("Content-Type"), ";")[0])); ct != "application/json" {
		return nil, coded("content_type")
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, 16<<20))
	if err != nil {
		return nil, coded("response_read")
	}
	if !json.Valid(body) {
		return nil, coded("malformed_json")
	}
	return append(json.RawMessage(nil), body...), nil
}

type Row struct {
	Symbol       string            `json:"symbol"`
	SessionDate  time.Time         `json:"session_date"`
	Market       string            `json:"market"`
	Name         *string           `json:"name"`
	OpenPrice    *string           `json:"open_price"`
	HighPrice    *string           `json:"high_price"`
	LowPrice     *string           `json:"low_price"`
	ClosePrice   *string           `json:"close_price"`
	Volume       *string           `json:"volume"`
	TradeValue   *string           `json:"trade_value"`
	MarketCap    *string           `json:"market_cap"`
	ListedShares *string           `json:"listed_shares"`
	FullDayZero  *bool             `json:"full_day_zero_volume"`
	FieldReasons map[string]string `json:"field_reasons"`
	Source       string            `json:"source"`
}

type MarketResult struct {
	Status     string         `json:"status"`
	Rows       []Row          `json:"rows,omitempty"`
	Rejected   map[string]int `json:"rejected,omitempty"`
	ReceivedAt time.Time      `json:"received_at,omitempty"`
}

type Summary struct {
	SessionDate string                   `json:"session_date"`
	Status      string                   `json:"status"`
	ErrorCode   string                   `json:"error_code,omitempty"`
	Markets     map[string]MarketSummary `json:"markets"`
	Inserted    *int                     `json:"inserted"`
}

type MarketSummary struct {
	Status   string         `json:"status"`
	Rows     int            `json:"rows"`
	Rejected map[string]int `json:"rejected"`
}

type Fetcher interface {
	Fetch(context.Context, string, time.Time) (json.RawMessage, error)
}

type Store interface {
	Save(context.Context, time.Time, map[string]MarketResult) (int, error)
}

type Source struct {
	Fetcher Fetcher
	Store   Store
	Write   bool
	Now     func() time.Time
}

func (*Source) RecoveryWindow() time.Duration { return 24 * time.Hour }

func (*Source) NextPoll(after time.Time) time.Time {
	local := after.In(kst.Zone)
	for offset := 0; offset < 9; offset++ {
		day := time.Date(local.Year(), local.Month(), local.Day()+offset, 0, 0, 0, 0, kst.Zone)
		if day.Weekday() < time.Tuesday || day.Weekday() > time.Saturday {
			continue
		}
		for _, hour := range []int{8, 10} {
			slot := time.Date(day.Year(), day.Month(), day.Day(), hour, 30, 0, 0, kst.Zone)
			if slot.After(after) {
				return slot
			}
		}
	}
	return after.Add(24 * time.Hour)
}

func (s *Source) Poll(ctx context.Context, _ json.RawMessage) (json.RawMessage, any, error) {
	slot, ok := eventscheduler.ScheduledSlot(ctx)
	if !ok {
		return nil, nil, coded("scheduled_slot_missing")
	}
	nowFn := s.Now
	if nowFn == nil {
		nowFn = time.Now
	}
	day := slot.In(kst.Zone)
	session := day.AddDate(0, 0, -1)
	if s.Fetcher == nil {
		return nil, nil, coded("source_unconfigured")
	}
	results := make(map[string]MarketResult, len(endpoints))
	for _, market := range []string{"kospi", "kosdaq"} {
		payload, err := s.Fetcher.Fetch(ctx, market, session)
		if err != nil {
			var codedErr interface{ Code() string }
			code := "fetch_failed"
			if errors.As(err, &codedErr) {
				code = codedErr.Code()
			}
			return nil, Summary{SessionDate: session.Format("2006-01-02"), Status: "failed", ErrorCode: code, Markets: summarizeMarkets(results)}, coded(code)
		}
		receivedAt := nowFn().UTC()
		parsed, err := Parse(payload, market, session)
		if err != nil {
			return nil, Summary{SessionDate: session.Format("2006-01-02"), Status: "failed", ErrorCode: "malformed", Markets: summarizeMarkets(results)}, coded("malformed")
		}
		parsed.ReceivedAt = receivedAt
		results[market] = parsed
	}
	for _, market := range []string{"kospi", "kosdaq"} {
		result := results[market]
		if len(result.Rows) == 0 && len(result.Rejected) > 0 {
			result.Status = "failed"
			results[market] = result
			return nil, Summary{SessionDate: session.Format("2006-01-02"), Status: "failed", ErrorCode: "all_rows_rejected", Markets: summarizeMarkets(results)}, coded("all_rows_rejected")
		}
	}
	for _, market := range []string{"kospi", "kosdaq"} {
		result := results[market]
		if len(result.Rows) == 0 {
			result.Status = "not_published_yet"
			results[market] = result
			return nil, Summary{SessionDate: session.Format("2006-01-02"), Status: "not_published_yet", ErrorCode: "not_published_yet", Markets: summarizeMarkets(results)}, coded("not_published_yet")
		}
	}
	summary := Summary{SessionDate: session.Format("2006-01-02"), Status: "ok", Markets: summarizeMarkets(results)}
	if s.Write {
		if s.Store == nil {
			summary.Status, summary.ErrorCode = "failed", "writer_unconfigured"
			return nil, summary, coded("writer_unconfigured")
		}
		inserted, err := s.Store.Save(ctx, session, results)
		if err != nil {
			summary.Status, summary.ErrorCode = "failed", "store_failed"
			return nil, summary, coded("store_failed")
		}
		summary.Inserted = &inserted
	}
	return json.RawMessage(`{}`), summary, nil
}

func summarizeMarkets(results map[string]MarketResult) map[string]MarketSummary {
	out := make(map[string]MarketSummary, len(results))
	for market, result := range results {
		rejected := make(map[string]int, len(result.Rejected))
		for reason, count := range result.Rejected {
			rejected[reason] = count
		}
		out[market] = MarketSummary{Status: result.Status, Rows: len(result.Rows), Rejected: rejected}
	}
	return out
}

var fieldMap = []struct{ api, field string }{
	{"TDD_OPNPRC", "open_price"}, {"TDD_HGPRC", "high_price"}, {"TDD_LWPRC", "low_price"}, {"TDD_CLSPRC", "close_price"},
	{"ACC_TRDVOL", "volume"}, {"ACC_TRDVAL", "trade_value"}, {"MKTCAP", "market_cap"}, {"LIST_SHRS", "listed_shares"},
}

func Parse(payload json.RawMessage, market string, session time.Time) (MarketResult, error) {
	if _, ok := endpoints[market]; !ok {
		return MarketResult{}, errors.New("invalid market")
	}
	var root map[string]json.RawMessage
	dec := json.NewDecoder(bytes.NewReader(payload))
	dec.UseNumber()
	if err := dec.Decode(&root); err != nil || root == nil {
		return MarketResult{}, errors.New("malformed payload")
	}
	block, ok := root["OutBlock_1"]
	if !ok {
		return MarketResult{}, errors.New("missing OutBlock_1")
	}
	var rawRows []json.RawMessage
	if err := json.Unmarshal(block, &rawRows); err != nil || rawRows == nil {
		return MarketResult{}, errors.New("malformed OutBlock_1")
	}
	result := MarketResult{Status: "ok", Rejected: map[string]int{}}
	seen := map[string]bool{}
	expect := session.Format("20060102")
	for _, encoded := range rawRows {
		var raw map[string]json.RawMessage
		if len(encoded) == 0 || encoded[0] != '{' || json.Unmarshal(encoded, &raw) != nil || raw == nil {
			return MarketResult{}, errors.New("malformed OutBlock_1 row")
		}
		date, exists := strictString(raw["BAS_DD"])
		if !exists || date == "" {
			result.Rejected["bas_dd_missing"]++
			continue
		}
		if date != expect {
			result.Rejected["bas_dd_mismatch"]++
			continue
		}
		symbol, _ := strictString(raw["ISU_CD"])
		if !shortCode.MatchString(symbol) {
			result.Rejected["symbol_not_short_code"]++
			continue
		}
		if seen[symbol] {
			result.Rejected["duplicate_symbol"]++
			continue
		}
		seen[symbol] = true
		row := Row{Symbol: symbol, SessionDate: session, Market: market, Source: sourceName, FieldReasons: map[string]string{}}
		if name, ok := strictString(raw["ISU_NM"]); ok && name != "" {
			row.Name = &name
		}
		for _, field := range fieldMap {
			value, reason := decimalValue(raw[field.api])
			setField(&row, field.field, value)
			if reason != "" {
				row.FieldReasons[field.field] = reason
			}
		}
		if row.Volume != nil {
			isZero := isZeroDecimal(*row.Volume)
			row.FullDayZero = &isZero
		}
		result.Rows = append(result.Rows, row)
	}
	return result, nil
}

func isZeroDecimal(value string) bool {
	value = strings.TrimLeft(value, "+-")
	if exponent := strings.IndexAny(value, "eE"); exponent >= 0 {
		value = value[:exponent]
	}
	value = strings.ReplaceAll(value, ".", "")
	if value == "" {
		return false
	}
	for _, digit := range value {
		if digit != '0' {
			return false
		}
	}
	return true
}

func stringValue(raw json.RawMessage) (string, bool) {
	if len(raw) == 0 || string(raw) == "null" {
		return "", false
	}
	var value string
	if json.Unmarshal(raw, &value) == nil {
		return strings.TrimSpace(value), true
	}
	var number json.Number
	if err := json.Unmarshal(raw, &number); err == nil {
		return number.String(), true
	}
	return "", false
}

func strictString(raw json.RawMessage) (string, bool) {
	if len(raw) == 0 || string(raw) == "null" {
		return "", false
	}
	var value string
	if json.Unmarshal(raw, &value) != nil {
		return "", false
	}
	return strings.TrimSpace(value), true
}

func decimalValue(raw json.RawMessage) (*string, string) {
	if len(raw) == 0 || string(raw) == "null" {
		return nil, "missing"
	}
	text, ok := stringValue(raw)
	if !ok {
		return nil, "unparsable"
	}
	text = strings.ReplaceAll(strings.TrimSpace(text), ",", "")
	if text == "" || text == "-" {
		return nil, "empty"
	}
	if !decimal.MatchString(text) {
		return nil, "unparsable"
	}
	value, _, err := big.ParseFloat(text, 10, 256, big.ToNearestEven)
	if err != nil {
		return nil, "unparsable"
	}
	if value.Sign() < 0 {
		return nil, "negative"
	}
	return &text, ""
}

func setField(row *Row, field string, value *string) {
	switch field {
	case "open_price":
		row.OpenPrice = value
	case "high_price":
		row.HighPrice = value
	case "low_price":
		row.LowPrice = value
	case "close_price":
		row.ClosePrice = value
	case "volume":
		row.Volume = value
	case "trade_value":
		row.TradeValue = value
	case "market_cap":
		row.MarketCap = value
	case "listed_shares":
		row.ListedShares = value
	}
}

type transaction interface {
	Exec(context.Context, string, ...any) (pgconn.CommandTag, error)
	Commit(context.Context) error
	Rollback(context.Context) error
}

type PGStore struct{ pool *pgxpool.Pool }

func NewPGStore(pool *pgxpool.Pool) *PGStore { return &PGStore{pool: pool} }

func OpenPG(ctx context.Context, dsn, role string) (*PGStore, error) {
	if strings.TrimSpace(dsn) == "" {
		return nil, coded("writer_dsn")
	}
	config, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, coded("writer_dsn")
	}
	conn := config.ConnConfig
	attempts := append([]*pgconn.FallbackConfig{{Host: conn.Host, Port: conn.Port, TLSConfig: conn.TLSConfig}}, conn.Fallbacks...)
	for _, attempt := range attempts {
		if strings.HasPrefix(attempt.Host, "/") || netpolicy.IsLoopbackHost(attempt.Host) {
			continue
		}
		if attempt.TLSConfig == nil {
			return nil, coded("writer_dsn")
		}
	}
	config.MaxConns = 2
	config.AfterConnect = func(ctx context.Context, conn *pgx.Conn) error {
		if _, err := conn.Exec(ctx, "SET ROLE "+pgx.Identifier{role}.Sanitize()); err != nil {
			return coded("wrong_role")
		}
		var current string
		if err := conn.QueryRow(ctx, "SELECT current_user").Scan(&current); err != nil || current != role {
			return coded("wrong_role")
		}
		return nil
	}
	pool, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		return nil, coded("database_connect")
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, coded(openPingErrorCode(err))
	}
	return NewPGStore(pool), nil
}

func (s *PGStore) Close() {
	if s.pool != nil {
		s.pool.Close()
	}
}

func (s *PGStore) Save(ctx context.Context, session time.Time, markets map[string]MarketResult) (int, error) {
	if s.pool == nil {
		return 0, errors.New("writer unavailable")
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return 0, err
	}
	return saveTx(ctx, tx, session, markets)
}

func saveTx(ctx context.Context, tx transaction, session time.Time, markets map[string]MarketResult) (int, error) {
	committed := false
	defer func() {
		if !committed {
			_ = tx.Rollback(context.Background())
		}
	}()
	inserted := 0
	for _, market := range []string{"kospi", "kosdaq"} {
		result := markets[market]
		for start := 0; start < len(result.Rows); start += 250 {
			end := min(start+250, len(result.Rows))
			var query strings.Builder
			query.WriteString(`INSERT INTO public.krx_official_daily
(symbol, session_date, market, name, open_price, high_price, low_price, close_price, volume, trade_value, market_cap, listed_shares, full_day_zero_volume, field_reasons, source, first_received_at) VALUES `)
			args := make([]any, 0, (end-start)*16)
			for index, row := range result.Rows[start:end] {
				if index > 0 {
					query.WriteByte(',')
				}
				query.WriteByte('(')
				base := len(args)
				for column := 1; column <= 16; column++ {
					if column > 1 {
						query.WriteByte(',')
					}
					query.WriteByte('$')
					query.WriteString(strconv.Itoa(base + column))
				}
				query.WriteByte(')')
				args = append(args, row.Symbol, session, row.Market, row.Name, row.OpenPrice, row.HighPrice, row.LowPrice, row.ClosePrice, row.Volume, row.TradeValue, row.MarketCap, row.ListedShares, row.FullDayZero, row.FieldReasons, row.Source, result.ReceivedAt)
			}
			query.WriteString(` ON CONFLICT (symbol, session_date) DO NOTHING`)
			tag, err := tx.Exec(ctx, query.String(), args...)
			if err != nil {
				return 0, err
			}
			inserted += int(tag.RowsAffected())
		}
		if result.ReceivedAt.In(kst.Zone).Format("2006-01-02") > session.In(kst.Zone).Format("2006-01-02") && len(result.Rows) > 0 {
			rejected := 0
			for _, n := range result.Rejected {
				rejected += n
			}
			_, err := tx.Exec(ctx, `INSERT INTO public.krx_official_daily_market_completions
(session_date, market, first_received_at, row_count, rejected_count)
VALUES ($1,$2,$3,$4,$5)
ON CONFLICT (session_date, market, first_received_at) DO NOTHING`, session, market, result.ReceivedAt, len(result.Rows), rejected)
			if err != nil {
				return 0, err
			}
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return 0, err
	}
	committed = true
	return inserted, nil
}
