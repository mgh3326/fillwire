package stratruncmd

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/big"
	"net/url"
	"os"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/mgh3326/fillwire/internal/exec"
	"github.com/mgh3326/fillwire/internal/jsonx"
	"github.com/mgh3326/fillwire/internal/kst"
)

// levelPlansPath is the auto_trader read API v2 (contracts/level-plans/v2).
// The token travels in levelPlansTokenHeader, never as a bearer credential.
// errNoBatch is a successful "nothing stored yet" answer. It is not evidence
// that a watched plan was withdrawn.
var errNoBatch = errors.New("level plans: no batch stored for the market")

const (
	levelPlansPath        = "/trading/api/level-plans/v2"
	levelPlansTokenHeader = "X-Level-Plans-Token"
	levelPlansSchema      = "level-plans/v2"
	levelPlansMarket      = "kr"
	upbitMarket           = "upbit"
	krxSession            = "krx_regular"
	upbitVenue            = "UPBIT"
	upbitSession          = "crypto_24h"
	binanceMarket         = "binance"
	binanceVenue          = "BINANCE"
	// binanceFeedVenue is the venue of the Spot Demo books the runner reads: the
	// plan's own venue BINANCE names the market data its trigger was written for.
	binanceFeedVenue = "BINANCE_SPOT_DEMO"
	binanceBookKey   = "book:binance_spot_demo:"
)

// planMarket defaults to KR for callers constructing options directly.
func (o options) planMarket() string {
	if o.market == upbitMarket || o.market == usMarket || o.market == binanceMarket {
		return o.market
	}
	return levelPlansMarket
}

// levelPlan is the executable subset of one level-plans/v2 row. Fillwire does
// not decide prices: the entry is the order price lower bound, never above the
// upper bound, and every exit price comes from the plan.
type levelPlan struct {
	Instrument
	ID           string        `json:"plan_id"`
	Version      int64         `json:"version"`
	Batch        int64         `json:"batch_id"`
	ScoringRun   string        `json:"scoring_run_id,omitempty"`
	Session      string        `json:"session"`
	Quantity     int64         `json:"quantity"`
	TriggerPrice int64         `json:"trigger_price_krw"`
	Buy          int64         `json:"buy_limit_krw"`
	BuyMax       int64         `json:"buy_max_krw"`
	Invalidation int64         `json:"invalidation_price_krw,omitempty"`
	Target       int64         `json:"sell_target_krw"`
	Stop         int64         `json:"stop_price_krw"`
	Expires      time.Time     `json:"expires_at"`
	MaxQuoteAge  time.Duration `json:"max_quote_age,omitempty"`
	Score        string        `json:"scoring_score,omitempty"`
	Rank         int64         `json:"scoring_rank,omitempty"`
}

func (p levelPlan) key() string {
	return fmt.Sprintf("level:%x", sha256.Sum256(fmt.Appendf(nil, "%s:%d", p.ID, p.Version)))
}

// notional is the committed entry exposure, against the account limit.
func (p levelPlan) notional() int64 { return p.Quantity * p.Buy }

type planRowV2 struct {
	PlanID         int64    `json:"plan_id"`
	BatchID        int64    `json:"batch_id"`
	PlanVersion    int64    `json:"plan_version"`
	ScoringRunID   *string  `json:"scoring_run_id"`
	ScoringBoard   *string  `json:"scoring_board"`
	ScoringRank    *int64   `json:"scoring_rank"`
	ScoringScore   *string  `json:"scoring_score"`
	Symbol         string   `json:"symbol"`
	State          string   `json:"state"`
	ReasonCode     *string  `json:"reason_code"`
	RationaleCodes []string `json:"rationale_codes"`
	QuoteCurrency  string   `json:"quote_currency"`
	Session        string   `json:"session"`
	Venue          string   `json:"venue"`
	AccountType    string   `json:"account_type"`
	Side           string   `json:"side"`
	RuleVersion    string   `json:"rule_version"`
	Horizon        string   `json:"horizon"`
	V2Source       string   `json:"v2_source"`
	Trigger        *struct {
		Kind   string            `json:"kind"`
		Params map[string]string `json:"params"`
	} `json:"trigger"`
	OrderPrice *struct {
		Method     string            `json:"method"`
		LowerBound string            `json:"lower_bound"`
		UpperBound string            `json:"upper_bound"`
		Params     map[string]string `json:"params"`
	} `json:"order_price"`
	Quantity          *string         `json:"quantity"`
	Notional          *string         `json:"notional"`
	Expiry            *time.Time      `json:"expiry"`
	InvalidationPrice *string         `json:"invalidation_price"`
	StopPrice         *string         `json:"stop_price"`
	SellTargetPrice   *string         `json:"sell_target_price"`
	Held              json.RawMessage `json:"held"`
	LongHorizon       json.RawMessage `json:"long_horizon"`
	MockOnly          bool            `json:"mock_only"`
	Budget            string          `json:"budget"`
	BudgetSource      string          `json:"budget_source"`
	DataCutoff        time.Time       `json:"data_cutoff"`
	LastBarAt         *time.Time      `json:"last_bar_at"`
	Atr               *string         `json:"atr"`
	SupportPrice      *string         `json:"support_price"`
	ResistancePrice   *string         `json:"resistance_price"`
	ReasonDetail      *string         `json:"reason_detail"`
	InputSHA256       string          `json:"input_sha256"`
}

type plansResponseV2 struct {
	Success        bool            `json:"success"`
	Error          string          `json:"error"`
	SchemaVersion  string          `json:"schema_version"`
	Market         string          `json:"market"`
	BatchID        int64           `json:"batch_id"`
	ScoringRunID   *string         `json:"scoring_run_id"`
	GeneratedAt    time.Time       `json:"generated_at"`
	CutoffAt       time.Time       `json:"cutoff_at"`
	SessionDate    string          `json:"session_date"`
	RulesVersion   string          `json:"rules_version"`
	Params         json.RawMessage `json:"params"`
	WatchlistState string          `json:"watchlist_state"`
	Warnings       []string        `json:"warnings"`
	PlanCount      int             `json:"plan_count"`
	Plans          []planRowV2     `json:"plans"`
}

var wholeWonPattern = regexp.MustCompile(`^[1-9][0-9]{0,8}$`)

func wholeWon(s *string) (int64, bool) {
	if s == nil || !wholeWonPattern.MatchString(*s) {
		return 0, false
	}
	n, err := strconv.ParseInt(*s, 10, 64)
	return n, err == nil && n <= 10_000_000_000
}

// toPlan converts one row; a row this executor cannot run is skipped with a
// reason, never run partially.
func (r planRowV2) toPlan() (levelPlan, string) {
	switch {
	case r.State != "active":
		return levelPlan{}, "state " + r.State
	case r.Side != "buy" || r.Horizon != "short":
		return levelPlan{}, "side " + r.Side + " horizon " + r.Horizon + " is not a short buy"
	case r.Venue != "KRX" || r.Session != "krx_regular" || r.QuoteCurrency != "KRW":
		return levelPlan{}, "venue " + r.Venue + " session " + r.Session + " is not KRX regular"
	case r.AccountType != "mock" || !r.MockOnly:
		return levelPlan{}, "account " + r.AccountType + " is not mock-only"
	case r.Trigger == nil || r.Trigger.Kind != "price_at_or_below":
		return levelPlan{}, "unsupported trigger"
	case r.OrderPrice == nil || r.OrderPrice.Method != "limit_zone":
		return levelPlan{}, "unsupported order price method"
	case r.Expiry == nil:
		return levelPlan{}, "no expiry"
	}
	p := levelPlan{
		Instrument: Instrument{Market: levelPlansMarket, Venue: r.Venue, Symbol: r.Symbol},
		ID:         strconv.FormatInt(r.PlanID, 10), Version: r.PlanVersion, Batch: r.BatchID,
		Session: r.Session, Expires: *r.Expiry,
	}
	if r.ScoringRunID != nil {
		p.ScoringRun = *r.ScoringRunID
	}
	var ok [7]bool
	trigger := r.Trigger.Params["price"]
	p.Quantity, ok[0] = wholeWon(r.Quantity)
	p.TriggerPrice, ok[1] = wholeWon(&trigger)
	p.Buy, ok[2] = wholeWon(&r.OrderPrice.LowerBound)
	p.BuyMax, ok[3] = wholeWon(&r.OrderPrice.UpperBound)
	p.Target, ok[4] = wholeWon(r.SellTargetPrice)
	p.Stop, ok[5] = wholeWon(r.StopPrice)
	ok[6] = true
	if r.InvalidationPrice != nil {
		p.Invalidation, ok[6] = wholeWon(r.InvalidationPrice)
	}
	if slices.Contains(ok[:], false) {
		return levelPlan{}, "a price or quantity is missing or not a whole number"
	}
	if age := r.Trigger.Params["max_quote_age_seconds"]; age != "" {
		seconds, err := strconv.ParseInt(age, 10, 32)
		if err != nil || seconds < 1 {
			return levelPlan{}, "invalid max_quote_age_seconds"
		}
		p.MaxQuoteAge = time.Duration(seconds) * time.Second
	}
	if score := r.Trigger.Params["scoring_score"]; score != "" {
		if _, ok := new(big.Rat).SetString(score); !ok {
			return levelPlan{}, "invalid scoring_score"
		}
		p.Score = score
	}
	if rank := r.Trigger.Params["scoring_rank"]; rank != "" {
		n, err := strconv.ParseInt(rank, 10, 32)
		if err != nil || n < 1 {
			return levelPlan{}, "invalid scoring_rank"
		}
		p.Rank = n
	}
	if p.Quantity < 1 || p.Quantity > 1_000_000 || p.Stop >= p.Buy || p.Buy > p.TriggerPrice ||
		p.TriggerPrice > p.BuyMax || p.BuyMax >= p.Target || p.Target > 10_000_000 ||
		(p.Invalidation != 0 && p.Invalidation > p.Stop) ||
		p.Buy != exec.FloorTick(p.Buy) || p.Target != exec.FloorTick(p.Target) || p.Stop != exec.FloorTick(p.Stop) ||
		p.Expires.IsZero() || !p.Instrument.valid() || r.PlanID <= 0 || p.Version < 1 || len(p.ID) > 128 {
		return levelPlan{}, "inconsistent prices, quantity or expiry"
	}
	return p, ""
}

// parseLevelPlans decodes one response strictly, keeps only the newest version
// per symbol (an older version never triggers, even when the newest row is a
// watch row), and reports each skipped row.
func parseLevelPlans(data []byte) (plans []levelPlan, skipped []string, err error) {
	resp, err := decodeLevelPlansResponse(data)
	if err != nil {
		return nil, nil, err
	}
	rows, skipped, err := planRowsFromResponse(resp, levelPlansMarket)
	if err != nil {
		return nil, nil, err
	}
	plans, skipped = parseLevelPlanRows(rows, skipped)
	return plans, skipped, nil
}

func parseLevelPlanRows(rows []planRowV2, skipped []string) ([]levelPlan, []string) {
	var plans []levelPlan
	for _, row := range rows {
		p, reason := row.toPlan()
		if reason != "" {
			skipped = append(skipped, fmt.Sprintf("%s version %d skipped: %s", row.Symbol, row.PlanVersion, reason))
			continue
		}
		plans = append(plans, p)
	}
	return plans, skipped
}

func decodeLevelPlansResponse(data []byte) (plansResponseV2, error) {
	var resp plansResponseV2
	if err := jsonx.DecodeStrict(data, &resp); err != nil {
		return plansResponseV2{}, errors.New("invalid level plans JSON")
	}
	normalizeLevelPlansResponse(&resp)
	return resp, nil
}

func normalizeLevelPlansResponse(resp *plansResponseV2) {
	resp.Params = normalizeParamsRaw(resp.Params)
	resp.GeneratedAt = resp.GeneratedAt.UTC()
	resp.CutoffAt = resp.CutoffAt.UTC()
	if resp.Warnings == nil {
		resp.Warnings = []string{}
	}
	if resp.Plans == nil {
		resp.Plans = []planRowV2{}
	}
	for i := range resp.Plans {
		p := &resp.Plans[i]
		if p.RationaleCodes == nil {
			p.RationaleCodes = []string{}
		}
		p.Held = canonicalJSON(p.Held)
		p.LongHorizon = canonicalJSON(p.LongHorizon)
		p.DataCutoff = p.DataCutoff.UTC()
		if p.Expiry != nil {
			t := p.Expiry.UTC()
			p.Expiry = &t
		}
		if p.LastBarAt != nil {
			t := p.LastBarAt.UTC()
			p.LastBarAt = &t
		}
	}
}

func canonicalJSON(raw []byte) json.RawMessage {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return nil
	}
	dec := json.NewDecoder(bytes.NewReader(trimmed))
	dec.UseNumber()
	var v any
	if err := dec.Decode(&v); err != nil {
		return json.RawMessage(trimmed)
	}
	out, err := json.Marshal(v)
	if err != nil {
		return json.RawMessage(trimmed)
	}
	return out
}

func normalizeParamsRaw(raw json.RawMessage) json.RawMessage {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return json.RawMessage("{}")
	}
	out := canonicalJSON(trimmed)
	if out == nil {
		return json.RawMessage("{}")
	}
	return out
}

func decodeLevelPlanRows(data []byte, market string) (rows []planRowV2, skipped []string, err error) {
	resp, err := decodeLevelPlansResponse(data)
	if err != nil {
		return nil, nil, err
	}
	return planRowsFromResponse(resp, market)
}

func planRowsFromResponse(resp plansResponseV2, market string) (rows []planRowV2, skipped []string, err error) {
	if !resp.Success {
		if resp.Error == "no_batch" && resp.Market == market {
			return nil, nil, errNoBatch
		}
		return nil, nil, errors.New("level plans response was not successful")
	}
	if resp.SchemaVersion != levelPlansSchema || resp.Market != market || resp.PlanCount != len(resp.Plans) {
		return nil, nil, errors.New("unexpected level plans schema, market or plan count")
	}
	newest := map[string]planRowV2{}
	ids := map[int64]bool{}
	for _, row := range resp.Plans {
		if row.PlanID <= 0 || row.PlanVersion < 1 || row.Symbol == "" || ids[row.PlanID] || row.BatchID != resp.BatchID {
			return nil, nil, errors.New("invalid level plan row identity")
		}
		ids[row.PlanID] = true
		old, seen := newest[row.Symbol]
		switch {
		case seen && old.PlanVersion == row.PlanVersion:
			return nil, nil, errors.New("duplicate level plan symbol and version")
		case !seen || row.PlanVersion > old.PlanVersion:
			if seen {
				skipped = append(skipped, fmt.Sprintf("%s version %d superseded", old.Symbol, old.PlanVersion))
			}
			newest[row.Symbol] = row
		default:
			skipped = append(skipped, fmt.Sprintf("%s version %d superseded", row.Symbol, row.PlanVersion))
		}
	}
	for _, row := range resp.Plans {
		if newest[row.Symbol].PlanID == row.PlanID {
			rows = append(rows, row)
		}
	}
	return rows, skipped, nil
}

func levelPlansEndpoint(raw, market string) (string, error) {
	u, err := url.Parse(raw)
	if err != nil || u.EscapedPath() != levelPlansPath || u.RawQuery != "" || u.ForceQuery {
		return "", errors.New("invalid level plans endpoint")
	}
	u.RawQuery = "market=" + market
	return u.String(), nil
}

func levelPlansResponse(ctx context.Context, opts options) (plansResponseV2, error) {
	if opts.planSource() == plansSourceDB {
		if opts.direct == nil {
			return plansResponseV2{}, errors.New("level plans database source is not configured")
		}
		return opts.direct.levelPlans(ctx, opts.planMarket())
	}
	data, err := readLevelPlanRows(ctx, opts)
	if err != nil {
		return plansResponseV2{}, err
	}
	return decodeLevelPlansResponse(data)
}

func loadLevelPlans(ctx context.Context, opts options) ([]levelPlan, []string, error) {
	resp, err := levelPlansResponse(ctx, opts)
	if err != nil {
		return nil, nil, err
	}
	rows, skipped, err := planRowsFromResponse(resp, levelPlansMarket)
	if err != nil {
		return nil, nil, err
	}
	plans, skipped := parseLevelPlanRows(rows, skipped)
	return plans, skipped, nil
}

func readLevelPlanRows(ctx context.Context, opts options) ([]byte, error) {
	endpoint, token := "", ""
	if opts.plansURL != "" {
		var err error
		if endpoint, err = levelPlansEndpoint(opts.plansURL, opts.planMarket()); err != nil {
			return nil, err
		}
		if opts.registryTokenEnv == "" {
			return nil, errors.New("level plans endpoint requires -registry-token-env")
		}
		if token = os.Getenv(opts.registryTokenEnv); token == "" {
			return nil, errors.New("registry token environment variable is unset")
		}
	}
	return readRegistry(ctx, endpoint, opts.plansFixture, token, levelPlansTokenHeader)
}

// inSession reports whether t falls inside the plan's session window.
func inSession(session string, t time.Time) bool {
	if session == upbitSession {
		return true // Upbit trades around the clock
	}
	if session != krxSession {
		return false
	}
	local := t.In(kst.Zone)
	if local.Weekday() == time.Saturday || local.Weekday() == time.Sunday {
		return false
	}
	minutes := local.Hour()*60 + local.Minute()
	return minutes >= 9*60 && minutes < 15*60+30
}

// quoteUsable is the only gate between a book and a trigger: the quote must be
// from the plan's venue, inside the plan's session, and younger than the
// operator's maximum age (tightened by the plan's own maximum age).
// `book:kis:<symbol>` carries the KRX H0STASP0 book and, from kis_book_tape,
// the NXT H0NXASP0 book under venue NXT. The instrument check rejects an NXT
// book for a KRX plan.
func quoteUsable(p levelPlan, book *Book, ref time.Time, flagMaxAge time.Duration) bool {
	return book != nil && inSession(p.Session, book.At) && quoteFresh(p, book, ref, flagMaxAge)
}

func quoteFresh(p levelPlan, book *Book, ref time.Time, flagMaxAge time.Duration) bool {
	if book == nil || book.Instrument != p.Instrument {
		return false
	}
	age := ref.Sub(book.At)
	return age >= 0 && age <= quoteMaxAge(p, flagMaxAge)
}

// quoteMaxAge is the operator's maximum quote age, tightened by the plan's own.
func quoteMaxAge(p levelPlan, flagMaxAge time.Duration) time.Duration {
	if p.MaxQuoteAge > 0 && p.MaxQuoteAge < flagMaxAge {
		return p.MaxQuoteAge
	}
	return flagMaxAge
}

// scoreOf orders candidates; a plan without a score ranks below any scored one.
func (p levelPlan) scoreOf() *big.Rat {
	if p.Score == "" {
		return nil
	}
	r, _ := new(big.Rat).SetString(p.Score)
	return r
}

func rankBefore(a, b levelPlan) bool {
	sa, sb := a.scoreOf(), b.scoreOf()
	switch {
	case sa != nil && sb != nil && sa.Cmp(sb) != 0:
		return sa.Cmp(sb) > 0
	case (sa == nil) != (sb == nil):
		return sa != nil
	}
	// An unranked plan sorts after every ranked one, keeping the order total.
	ra, rb := a.Rank, b.Rank
	if ra == 0 {
		ra = math.MaxInt64
	}
	if rb == 0 {
		rb = math.MaxInt64
	}
	if ra != rb {
		return ra < rb
	}
	ia, _ := strconv.ParseInt(a.ID, 10, 64)
	ib, _ := strconv.ParseInt(b.ID, 10, 64)
	if ia != ib {
		return ia < ib
	}
	return strings.Compare(a.Symbol, b.Symbol) < 0
}
