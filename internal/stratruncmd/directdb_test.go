package stratruncmd

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

type fakeDirectPool struct {
	tx     *fakeDirectTx
	begins []pgx.TxOptions
}

func (f *fakeDirectPool) BeginTx(_ context.Context, opts pgx.TxOptions) (directTx, error) {
	f.begins = append(f.begins, opts)
	return f.tx, nil
}

type fakeDirectTx struct {
	results map[string][][]any
	execs   []string
}

func (t *fakeDirectTx) Exec(_ context.Context, sql string, _ ...any) (pgconn.CommandTag, error) {
	t.execs = append(t.execs, sql)
	return pgconn.CommandTag{}, nil
}

func (t *fakeDirectTx) Query(_ context.Context, sql string, _ ...any) (directRows, error) {
	for needle, rows := range t.results {
		if strings.Contains(sql, needle) {
			return &fakeDirectRows{rows: rows}, nil
		}
	}
	return nil, fmt.Errorf("unexpected query: %s", sql)
}

func (t *fakeDirectTx) Rollback(context.Context) error { return nil }

type fakeDirectRows struct {
	rows [][]any
	i    int
}

func (r *fakeDirectRows) Next() bool {
	if r.i >= len(r.rows) {
		return false
	}
	r.i++
	return true
}

func (r *fakeDirectRows) Scan(dest ...any) error {
	row := r.rows[r.i-1]
	if len(dest) != len(row) {
		return fmt.Errorf("scan %d destinations into %d columns", len(dest), len(row))
	}
	for i := range dest {
		p, ok := dest[i].(*any)
		if !ok {
			return errors.New("destination is not *any")
		}
		*p = row[i]
	}
	return nil
}

func (r *fakeDirectRows) Err() error { return nil }
func (r *fakeDirectRows) Close()     {}

func optAnyString(p *string) any {
	if p == nil {
		return nil
	}
	return *p
}

func anyStrings(in []string) []any {
	out := make([]any, 0, len(in))
	for _, s := range in {
		out = append(out, s)
	}
	return out
}

// The seed is an independent capture of the Auto Trader table rows for the
// snapshot whose HTTP answers are testdata/strategy-registry-config.json and
// contracts/level-plans/v2/examples/active_kr.yaml. It is not derived from
// either HTTP response.
type directSeed struct {
	PlanBatch directSeedBatch  `json:"plan_batch"`
	PlanRows  []directSeedPlan `json:"plan_rows"`
	Registry  directSeedReg    `json:"registry"`
}

type directSeedBatch struct {
	ID             int64           `json:"id"`
	Market         string          `json:"market"`
	ObservedAt     string          `json:"observed_at"`
	CutoffAt       string          `json:"cutoff_at"`
	SessionDate    string          `json:"session_date"`
	RulesVersion   string          `json:"rules_version"`
	Params         json.RawMessage `json:"params"`
	WatchlistState string          `json:"watchlist_state"`
	Warnings       []string        `json:"warnings"`
	PlanCount      int             `json:"plan_count"`
}

type directSeedPlan struct {
	ID                 int64           `json:"id"`
	BatchID            int64           `json:"batch_id"`
	Symbol             string          `json:"symbol"`
	PlanVersion        int             `json:"plan_version"`
	State              string          `json:"state"`
	ReasonCode         *string         `json:"reason_code"`
	RationaleCodes     []string        `json:"rationale_codes"`
	QuoteCurrency      string          `json:"quote_currency"`
	Quantity           *string         `json:"quantity"`
	Notional           *string         `json:"notional"`
	SellTargetPrice    *string         `json:"sell_target_price"`
	StopPrice          *string         `json:"stop_price"`
	InvalidationPrice  *string         `json:"invalidation_price"`
	ValidUntil         *string         `json:"valid_until"`
	Budget             string          `json:"budget"`
	BudgetSource       string          `json:"budget_source"`
	DataCutoff         string          `json:"data_cutoff"`
	LastBarAt          *string         `json:"last_bar_at"`
	MockOnly           bool            `json:"mock_only"`
	Atr                *string         `json:"atr"`
	SupportPrice       *string         `json:"support_price"`
	ResistancePrice    *string         `json:"resistance_price"`
	ReasonDetail       *string         `json:"reason_detail"`
	InputSHA256        string          `json:"input_sha256"`
	BuyLimitPrice      *string         `json:"buy_limit_price"`
	BuyMaxPrice        *string         `json:"buy_max_price"`
	ScoringRunID       *string         `json:"scoring_run_id"`
	InputsScoringRunID *string         `json:"inputs_scoring_run_id"`
	Session            *string         `json:"session"`
	Venue              *string         `json:"venue"`
	AccountType        *string         `json:"account_type"`
	Side               *string         `json:"side"`
	RuleVersion        *string         `json:"rule_version"`
	Horizon            *string         `json:"horizon"`
	TriggerKind        *string         `json:"trigger_kind"`
	TriggerParams      json.RawMessage `json:"trigger_params"`
	PriceMethod        *string         `json:"price_method"`
	PriceLower         *string         `json:"price_lower"`
	PriceUpper         *string         `json:"price_upper"`
	PriceParams        json.RawMessage `json:"price_params"`
	Judgement          *string         `json:"judgement"`
	ThesisState        *string         `json:"thesis_state"`
	NextReviewDate     *string         `json:"next_review_date"`
	ScoringBoard       *string         `json:"scoring_board"`
	ScoringRank        *int64          `json:"scoring_rank"`
	ScoringScore       *string         `json:"scoring_score"`
	Held               json.RawMessage `json:"held"`
}

type directSeedReg struct {
	WatchlistRows  []seedWatchlistRow  `json:"watchlist_rows"`
	StrategyEvents []seedStrategyEvent `json:"strategy_events"`
}

type seedWatchlistRow struct {
	Market    string `json:"market"`
	BudgetKRW string `json:"budget_krw"`
}

type seedStrategyEvent struct {
	StrategyID     string   `json:"strategy_id"`
	CodeSHA        string   `json:"code_sha"`
	Markets        []string `json:"markets"`
	PriceInputs    []string `json:"price_inputs"`
	NonPriceInputs []string `json:"non_price_inputs"`
	Stage          string   `json:"stage"`
	Version        int64    `json:"version"`
}

func loadDirectSeed(t *testing.T) directSeed {
	t.Helper()
	data, err := os.ReadFile("testdata/directdb-seed.json")
	if err != nil {
		t.Fatal(err)
	}
	var seed directSeed
	if err := json.Unmarshal(data, &seed); err != nil {
		t.Fatal(err)
	}
	return seed
}

func seedTime(t *testing.T, s string) time.Time {
	t.Helper()
	tm, err := time.Parse(time.RFC3339, s)
	if err != nil {
		t.Fatal(err)
	}
	return tm
}

func seedDate(t *testing.T, s string) time.Time {
	t.Helper()
	tm, err := time.Parse("2006-01-02", s)
	if err != nil {
		t.Fatal(err)
	}
	return tm
}

func seedOptTime(t *testing.T, s *string) any {
	t.Helper()
	if s == nil {
		return nil
	}
	return seedTime(t, *s)
}

func seedOptDate(t *testing.T, s *string) any {
	t.Helper()
	if s == nil {
		return nil
	}
	return seedDate(t, *s)
}

func jsonRawText(raw json.RawMessage) string {
	trim := strings.TrimSpace(string(raw))
	if trim == "" || trim == "null" {
		return "null"
	}
	var v any
	if err := json.Unmarshal([]byte(trim), &v); err != nil {
		return trim
	}
	out, err := json.Marshal(v)
	if err != nil {
		return trim
	}
	return string(out)
}

func jsonRawValue(raw json.RawMessage) any {
	trim := strings.TrimSpace(string(raw))
	if trim == "" || trim == "null" {
		return nil
	}
	var v any
	if err := json.Unmarshal([]byte(trim), &v); err != nil {
		return nil
	}
	return v
}

func dbRowsFromSeed(t *testing.T, seed directSeed) ([]any, [][]any) {
	t.Helper()
	b := seed.PlanBatch
	batch := []any{
		b.ID, b.Market, seedTime(t, b.ObservedAt), seedTime(t, b.CutoffAt),
		seedDate(t, b.SessionDate), b.RulesVersion, jsonRawText(b.Params),
		b.WatchlistState, anyStrings(b.Warnings), int32(b.PlanCount),
	}
	rows := make([][]any, 0, len(seed.PlanRows))
	for _, p := range seed.PlanRows {
		raw := make([]any, dbPlanCols)
		raw[dbPlanID] = p.ID
		raw[dbPlanBatchID] = p.BatchID
		raw[dbPlanSymbol] = p.Symbol
		raw[dbPlanVersion] = int32(p.PlanVersion)
		raw[dbPlanState] = p.State
		raw[dbPlanReasonCode] = optAnyString(p.ReasonCode)
		raw[dbPlanRationaleCodes] = anyStrings(p.RationaleCodes)
		raw[dbPlanQuoteCurrency] = p.QuoteCurrency
		raw[dbPlanQuantity] = optAnyString(p.Quantity)
		raw[dbPlanNotional] = optAnyString(p.Notional)
		raw[dbPlanSellTargetPrice] = optAnyString(p.SellTargetPrice)
		raw[dbPlanStopPrice] = optAnyString(p.StopPrice)
		raw[dbPlanInvalidationPrice] = optAnyString(p.InvalidationPrice)
		raw[dbPlanValidUntil] = seedOptTime(t, p.ValidUntil)
		raw[dbPlanBudget] = p.Budget
		raw[dbPlanBudgetSource] = p.BudgetSource
		raw[dbPlanDataCutoff] = seedTime(t, p.DataCutoff)
		raw[dbPlanLastBarAt] = seedOptTime(t, p.LastBarAt)
		raw[dbPlanMockOnly] = p.MockOnly
		raw[dbPlanAtr] = optAnyString(p.Atr)
		raw[dbPlanSupportPrice] = optAnyString(p.SupportPrice)
		raw[dbPlanResistancePrice] = optAnyString(p.ResistancePrice)
		raw[dbPlanReasonDetail] = optAnyString(p.ReasonDetail)
		raw[dbPlanInputSHA256] = p.InputSHA256
		raw[dbPlanBuyLimitPrice] = optAnyString(p.BuyLimitPrice)
		raw[dbPlanBuyMaxPrice] = optAnyString(p.BuyMaxPrice)
		raw[dbPlanScoringRunID] = optAnyString(p.ScoringRunID)
		if p.ScoringRunID == nil {
			raw[dbPlanScoringRunID] = optAnyString(p.InputsScoringRunID)
		}
		raw[dbPlanSession] = optAnyString(p.Session)
		raw[dbPlanVenue] = optAnyString(p.Venue)
		raw[dbPlanAccountType] = optAnyString(p.AccountType)
		raw[dbPlanSide] = optAnyString(p.Side)
		raw[dbPlanRuleVersion] = optAnyString(p.RuleVersion)
		raw[dbPlanHorizon] = optAnyString(p.Horizon)
		raw[dbPlanTriggerKind] = optAnyString(p.TriggerKind)
		raw[dbPlanTriggerParams] = jsonRawText(p.TriggerParams)
		raw[dbPlanPriceMethod] = optAnyString(p.PriceMethod)
		raw[dbPlanPriceLower] = optAnyString(p.PriceLower)
		raw[dbPlanPriceUpper] = optAnyString(p.PriceUpper)
		raw[dbPlanPriceParams] = jsonRawText(p.PriceParams)
		raw[dbPlanJudgement] = optAnyString(p.Judgement)
		raw[dbPlanThesisState] = optAnyString(p.ThesisState)
		raw[dbPlanNextReviewDate] = seedOptDate(t, p.NextReviewDate)
		raw[dbPlanScoringBoard] = optAnyString(p.ScoringBoard)
		if p.ScoringRank != nil {
			raw[dbPlanScoringRank] = int32(*p.ScoringRank)
		}
		raw[dbPlanScoringScore] = optAnyString(p.ScoringScore)
		raw[dbPlanHeld] = jsonRawText(p.Held)
		rows = append(rows, raw)
	}
	return batch, rows
}

// registrySeedResults derives the final query rows the fake transaction
// returns; the Postgres CI test runs the actual SQL over the same seed.
func registrySeedResults(t *testing.T, seed directSeed, market string) (string, [][]any) {
	t.Helper()
	var budget int64
	for _, row := range seed.Registry.WatchlistRows {
		if row.Market != market {
			continue
		}
		n, err := strconv.ParseInt(row.BudgetKRW, 10, 64)
		if err != nil {
			t.Fatal(err)
		}
		budget += n
	}
	latest := map[string]seedStrategyEvent{}
	for _, ev := range seed.Registry.StrategyEvents {
		if cur, ok := latest[ev.StrategyID]; !ok || ev.Version > cur.Version {
			latest[ev.StrategyID] = ev
		}
	}
	ids := make([]string, 0, len(latest))
	for id := range latest {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	strategies := make([][]any, 0, len(ids))
	for _, id := range ids {
		ev := latest[id]
		if ev.Stage != "live" && ev.Stage != "mock_running" {
			continue
		}
		hasMarket := false
		for _, m := range ev.Markets {
			if m == market {
				hasMarket = true
			}
		}
		if !hasMarket {
			continue
		}
		strategies = append(strategies, []any{ev.StrategyID, ev.CodeSHA, anyStrings(ev.Markets), ev.Stage})
	}
	return strconv.FormatInt(budget, 10), strategies
}

func TestLevelPlansDBAndHTTPYieldIdenticalStructures(t *testing.T) {
	fixture := yamlToJSON(t, contractDir+"examples/active_kr.yaml")
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != levelPlansPath || r.URL.RawQuery != "market=kr" ||
			r.Header.Get(levelPlansTokenHeader) != "fixture-token" {
			t.Errorf("wrong plans request: %s %s %v", r.Method, r.URL, r.Header)
		}
		_, _ = w.Write(fixture)
	}))
	defer srv.Close()
	t.Setenv("STRATRUN_TEST_PLANS_TOKEN", "fixture-token")

	ctx := context.Background()
	httpOpts := options{plansURL: srv.URL + levelPlansPath, registryTokenEnv: "STRATRUN_TEST_PLANS_TOKEN"}
	httpResp, err := levelPlansResponse(ctx, httpOpts)
	if err != nil {
		t.Fatal(err)
	}
	seed := loadDirectSeed(t)
	batchRow, planRows := dbRowsFromSeed(t, seed)
	pool := &fakeDirectPool{tx: &fakeDirectTx{results: map[string][][]any{
		"FROM public.level_plan_batches": {batchRow},
		"FROM public.level_plans":        planRows,
	}}}
	db := newPGDirectDB(pool, directReadTimeout)
	dbOpts := options{plansSource: plansSourceDB, direct: db}
	dbResp, err := levelPlansResponse(ctx, dbOpts)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(httpResp, dbResp) {
		t.Fatalf("responses differ\nhttp=%+v\ndb=%+v", httpResp, dbResp)
	}
	httpRows, httpSkipped, err := planRowsFromResponse(httpResp, levelPlansMarket)
	if err != nil {
		t.Fatal(err)
	}
	dbRows, dbSkipped, err := planRowsFromResponse(dbResp, levelPlansMarket)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(httpRows, dbRows) || !reflect.DeepEqual(httpSkipped, dbSkipped) {
		t.Fatalf("rows differ\nhttp=%v %v\ndb=%v %v", httpRows, httpSkipped, dbRows, dbSkipped)
	}
	httpPlans, httpPlanSkipped, err := loadLevelPlans(ctx, httpOpts)
	if err != nil {
		t.Fatal(err)
	}
	dbPlans, dbPlanSkipped, err := loadLevelPlans(ctx, dbOpts)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(httpPlans, dbPlans) || !reflect.DeepEqual(httpPlanSkipped, dbPlanSkipped) {
		t.Fatalf("v1 plans differ\nhttp=%v %v\ndb=%v %v", httpPlans, httpPlanSkipped, dbPlans, dbPlanSkipped)
	}
	if len(pool.begins) == 0 {
		t.Fatal("db source did not begin a transaction")
	}
	for _, opts := range pool.begins {
		if opts.IsoLevel != pgx.RepeatableRead || opts.AccessMode != pgx.ReadOnly {
			t.Fatalf("db read transaction options = %+v", opts)
		}
	}
	if len(pool.tx.execs) != len(pool.begins) {
		t.Fatalf("statement timeout executions = %d, transactions = %d", len(pool.tx.execs), len(pool.begins))
	}
	for _, exec := range pool.tx.execs {
		if !strings.Contains(exec, "statement_timeout") {
			t.Fatalf("transaction did not set statement_timeout: %q", exec)
		}
	}
}

func assertStrategiesAbsent(t *testing.T, snap registrySnapshot, ids ...string) {
	t.Helper()
	for _, id := range ids {
		for _, s := range snap.Strategies {
			if s.ID == id {
				t.Fatalf("registry snapshot contains revoked strategy %q: %+v", id, s)
			}
		}
	}
}

func TestStrategyRegistryDBAndHTTPYieldIdenticalStructures(t *testing.T) {
	fixture, err := os.ReadFile("testdata/strategy-registry-config.json")
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != strategyRegistryPath || r.URL.RawQuery != "market=kr" ||
			r.Header.Get(strategyRegistryTokenHeader) != testRegistryToken {
			t.Errorf("wrong registry request: %s %s %v", r.Method, r.URL, r.Header)
		}
		_, _ = w.Write(fixture)
	}))
	defer srv.Close()
	oldSHA := strategyCodeSHA
	strategyCodeSHA = "0123456789abcdef0123456789abcdef01234567"
	t.Cleanup(func() { strategyCodeSHA = oldSHA })
	t.Setenv("STRATRUN_TEST_REGISTRY_TOKEN", testRegistryToken)

	httpGate, err := newRegistryGate(options{
		mode: "mock", strategyRegistry: srv.URL + strategyRegistryPath,
		strategyRegistryTokenEnv: "STRATRUN_TEST_REGISTRY_TOKEN", strategyID: testRegistryID,
	})
	if err != nil {
		t.Fatal(err)
	}
	seed := loadDirectSeed(t)
	budget, strategyRows := registrySeedResults(t, seed, "kr")
	pool := &fakeDirectPool{tx: &fakeDirectTx{results: map[string][][]any{
		"FROM public.operator_watchlist_current": {{budget}},
		"FROM public.strategy_stage_events":      strategyRows,
	}}}
	db := newPGDirectDB(pool, directReadTimeout)
	dbGate, err := newRegistryGate(options{plansSource: plansSourceDB, direct: db, mode: "mock", strategyID: testRegistryID})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	httpSnap, err := httpGate.read(ctx)
	if err != nil {
		t.Fatal(err)
	}
	dbSnap, err := dbGate.read(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(httpSnap, dbSnap) {
		t.Fatalf("registry snapshots differ\nhttp=%+v\ndb=%+v", httpSnap, dbSnap)
	}
	assertStrategiesAbsent(t, httpSnap, "live_then_paused", "retired_one")
	assertStrategiesAbsent(t, dbSnap, "live_then_paused", "retired_one")
	if got := dbGate.check(ctx); got != "" {
		t.Fatalf("db registry gate check = %q", got)
	}
	if got := dbGate.accountLimit(ctx, 0); got != 1000000 {
		t.Fatalf("db registry budget = %d", got)
	}
	if len(pool.begins) == 0 {
		t.Fatal("db registry did not begin a transaction")
	}
	for _, opts := range pool.begins {
		if opts.IsoLevel != pgx.RepeatableRead || opts.AccessMode != pgx.ReadOnly {
			t.Fatalf("db read transaction options = %+v", opts)
		}
	}
}

func TestDirectPoolConfigIsReadOnlyWithStatementTimeout(t *testing.T) {
	cfg, err := directPoolConfig("postgres://fillwire_marketdata_login@localhost:5432/auto_trader")
	if err != nil {
		t.Fatal(err)
	}
	if cfg.ConnConfig.RuntimeParams["default_transaction_read_only"] != "on" {
		t.Fatalf("default_transaction_read_only = %q", cfg.ConnConfig.RuntimeParams["default_transaction_read_only"])
	}
	if cfg.ConnConfig.RuntimeParams["statement_timeout"] != "5000" {
		t.Fatalf("statement_timeout = %q", cfg.ConnConfig.RuntimeParams["statement_timeout"])
	}
	if cfg.MaxConns != directMaxConns {
		t.Fatalf("MaxConns = %d", cfg.MaxConns)
	}
}

func TestLevelPlansDBNoBatchIsErrNoBatch(t *testing.T) {
	pool := &fakeDirectPool{tx: &fakeDirectTx{results: map[string][][]any{
		"FROM public.level_plan_batches": {},
	}}}
	db := newPGDirectDB(pool, directReadTimeout)
	plans, _, err := loadLevelPlans(context.Background(), options{plansSource: plansSourceDB, direct: db})
	if !errors.Is(err, errNoBatch) || len(plans) != 0 {
		t.Fatalf("no batch: plans=%v err=%v", plans, err)
	}
}

func TestLevelPlansDBRowChecks(t *testing.T) {
	seed := loadDirectSeed(t)
	batchRow, planRows := dbRowsFromSeed(t, seed)
	mutate := func(fn func(batch []any, rows [][]any)) ([]any, [][]any) {
		b := append([]any{}, batchRow...)
		rows := make([][]any, len(planRows))
		for i := range planRows {
			rows[i] = append([]any{}, planRows[i]...)
		}
		fn(b, rows)
		return b, rows
	}
	cases := map[string]struct {
		edit func(batch []any, rows [][]any)
		want string
	}{
		"non-string trigger param": {
			edit: func(_ []any, rows [][]any) { rows[0][dbPlanTriggerParams] = `{"price":1}` },
			want: "trigger_params",
		},
		"derived active without buy limit": {
			edit: func(_ []any, rows [][]any) {
				rows[1][dbPlanState] = "active"
				rows[1][dbPlanBuyLimitPrice] = nil
			},
			want: "buy_limit_price",
		},
		"stored row missing session": {
			edit: func(_ []any, rows [][]any) { rows[0][dbPlanSession] = nil },
			want: "v2 group",
		},
		"stored live account with mock_only": {
			edit: func(_ []any, rows [][]any) { rows[0][dbPlanAccountType] = "live" },
			want: "account_type",
		},
		"bad input sha": {
			edit: func(_ []any, rows [][]any) { rows[0][dbPlanInputSHA256] = "xyz" },
			want: "input_sha256",
		},
		"non-object params": {
			edit: func(batch []any, _ [][]any) { batch[6] = "[]" },
			want: "batch params",
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			batch, rows := mutate(tc.edit)
			pool := &fakeDirectPool{tx: &fakeDirectTx{results: map[string][][]any{
				"FROM public.level_plan_batches": {batch},
				"FROM public.level_plans":        rows,
			}}}
			db := newPGDirectDB(pool, directReadTimeout)
			_, err := levelPlansResponse(context.Background(), options{plansSource: plansSourceDB, direct: db})
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("err = %v, want %q", err, tc.want)
			}
		})
	}
}

func TestConfirmedModesRejectFixturePlanSource(t *testing.T) {
	ctx := context.Background()
	for _, mode := range []string{"mock", "live"} {
		opts := options{
			mode: mode, confirm: true, allowLive: false,
			plansFixture: "testdata/level-plans.json", plansRefresh: time.Hour,
			redisURL: "redis://127.0.0.1:1", journal: t.TempDir(),
		}
		err := runLevelPlan(ctx, opts, strings.NewReader(""), &strings.Builder{}, &strings.Builder{})
		if err == nil || !strings.Contains(err.Error(), "level plans URL") {
			t.Fatalf("%s accepted a fixture as the confirmed plan source: err=%v", mode, err)
		}
	}
	seed := loadDirectSeed(t)
	batchRow, planRows := dbRowsFromSeed(t, seed)
	pool := &fakeDirectPool{tx: &fakeDirectTx{results: map[string][][]any{
		"FROM public.level_plan_batches": {batchRow},
		"FROM public.level_plans":        planRows,
	}}}
	db := newPGDirectDB(pool, directReadTimeout)
	opts := options{
		mode: "live", confirm: true, allowLive: false, plansSource: plansSourceDB, direct: db,
		plansRefresh: time.Hour, redisURL: "redis://127.0.0.1:1", journal: t.TempDir(),
	}
	if err := runLevelPlan(ctx, opts, strings.NewReader(""), &strings.Builder{}, &strings.Builder{}); err == nil || strings.Contains(err.Error(), "level plans URL") {
		t.Fatalf("confirmed live DB source was refused as a plan source: err=%v", err)
	}
}

func TestPlanSourceCLIConfig(t *testing.T) {
	var out, errOut strings.Builder
	run := func(args ...string) (int, string) {
		out.Reset()
		errOut.Reset()
		code := Run(context.Background(), args, strings.NewReader(""), &out, &errOut)
		return code, errOut.String()
	}
	if code, msg := run("-strategy", "level", "-plans-source", "bogus", "-level-plans-fixture", "testdata/level-plans.json"); code != 1 || !strings.Contains(msg, "-plans-source takes http or db") {
		t.Fatalf("bogus source: code=%d msg=%q", code, msg)
	}
	if code, msg := run("-strategy", "level", "-plans-source", "db", "-level-plans-fixture", "testdata/level-plans.json"); code != 1 || !strings.Contains(msg, "cannot be combined") {
		t.Fatalf("db with fixture: code=%d msg=%q", code, msg)
	}
	if code, msg := run("-strategy", "level_plan", "-plans-source", "db", "-dsn-env", "STRATRUN_TEST_MISSING_DSN"); code != 1 || !strings.Contains(msg, "is unset") {
		t.Fatalf("db without dsn: code=%d msg=%q", code, msg)
	}
	if code, msg := run("-strategy", "trend-breakout", "-plans-source", "db"); code != 1 || !strings.Contains(msg, "applies to level and level_plan only") {
		t.Fatalf("db for breakout: code=%d msg=%q", code, msg)
	}
}

func TestRegistryGateDBRequiresStrategyID(t *testing.T) {
	pool := &fakeDirectPool{tx: &fakeDirectTx{results: map[string][][]any{}}}
	db := newPGDirectDB(pool, directReadTimeout)
	if _, err := newRegistryGate(options{plansSource: plansSourceDB, direct: db, mode: "mock"}); err == nil || !strings.Contains(err.Error(), "strategy registry requires") {
		t.Fatalf("err = %v", err)
	}
}

func TestPlainDecimalTextMatchesPlain(t *testing.T) {
	for in, want := range map[string]string{
		"150.000000000000000000":             "150",
		"1500000.000000000000":               "1500000",
		"10000.000000000000":                 "10000",
		"0.010000":                           "0.01",
		"0.001":                              "0.001",
		"0.000":                              "0",
		"-0.000":                             "-0",
		"-0.5000":                            "-0.5",
		"12345678901234567.123456789012":     "12345678901234567.12345678901",
		"1234567890123456789012345678.5":     "1234567890123456789012345678",
		"0.12345678901234567890123456789":    "0.1234567890123456789012345679",
		"9999999999999999999999999999.5":     "10000000000000000000000000000",
		"123456789012345678901234567890.000": "123456789012345678901234567900",
	} {
		if got := plainDecimalText(in); got != want {
			t.Errorf("plainDecimalText(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestDecimalParityAboveContextPrecision(t *testing.T) {
	raw := "12345678901234567.123456789012"
	// Python Decimal.normalize() at the default 28-digit context serializes this
	// numeric(38,12) value as the HTTP response below.
	httpValue := "12345678901234567.12345678901"
	if got := plainDecimalText(raw); got != httpValue {
		t.Fatalf("DB serialization %q != HTTP serialization %q", got, httpValue)
	}
}

func TestDirectDBTimerNormalizesToUTC(t *testing.T) {
	ts := time.Date(2026, 12, 2, 16, 52, 0, 0, time.FixedZone("KST", 9*3600))
	resp := plansResponseV2{Success: true, SchemaVersion: levelPlansSchema, Market: "kr", GeneratedAt: ts, CutoffAt: ts,
		Plans: []planRowV2{{DataCutoff: ts}}}
	normalizeLevelPlansResponse(&resp)
	if resp.GeneratedAt.Location() != time.UTC || resp.Plans[0].DataCutoff.Location() != time.UTC {
		t.Fatalf("times not normalized: %v %v", resp.GeneratedAt, resp.Plans[0].DataCutoff)
	}
}

func TestDSNInDatabaseScopesToScratchDatabase(t *testing.T) {
	dsn := dsnInDatabase(t, "postgres://admin:secret@127.0.0.1:5432/auto_trader?sslmode=disable&dbname=auto_trader", "stratrun_ci_123")
	u, err := url.Parse(dsn)
	if err != nil {
		t.Fatal(err)
	}
	if u.Path != "/stratrun_ci_123" || u.Query().Get("dbname") != "" || u.Query().Get("database") != "" {
		t.Fatalf("scratch DSN did not replace the target database: %s", dsn)
	}
	if u.Query().Get("sslmode") != "disable" {
		t.Fatalf("scratch DSN lost connection parameters: %s", dsn)
	}
}
