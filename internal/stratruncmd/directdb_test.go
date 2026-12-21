package stratruncmd

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"reflect"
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

// paddedNumeric mimics a PostgreSQL numeric column cast to text (fixed scale).
func paddedNumeric(s string) string {
	if strings.Contains(s, ".") {
		return s + "000000000000"
	}
	return s + ".000000000000"
}

func optPadded(p *string) any {
	if p == nil {
		return nil
	}
	return paddedNumeric(*p)
}

func dbRowsFromRecordedResponse(t *testing.T, resp plansResponseV2) ([]any, [][]any) {
	t.Helper()
	params := string(resp.Params)
	if params == "" {
		params = "{}"
	}
	observed := resp.GeneratedAt.UTC()
	cutoff := resp.CutoffAt.UTC()
	batch := []any{
		resp.BatchID, resp.Market, observed, cutoff, resp.SessionDate,
		resp.RulesVersion, params, resp.WatchlistState,
		anyStrings(resp.Warnings), int32(resp.PlanCount),
	}
	rows := make([][]any, 0, len(resp.Plans))
	for _, p := range resp.Plans {
		raw := make([]any, dbPlanCols)
		raw[dbPlanID] = p.PlanID
		raw[dbPlanBatchID] = p.BatchID
		raw[dbPlanSymbol] = p.Symbol
		raw[dbPlanVersion] = int32(p.PlanVersion)
		raw[dbPlanState] = p.State
		raw[dbPlanReasonCode] = optAnyString(p.ReasonCode)
		raw[dbPlanRationaleCodes] = anyStrings(p.RationaleCodes)
		raw[dbPlanQuoteCurrency] = p.QuoteCurrency
		raw[dbPlanQuantity] = optPadded(p.Quantity)
		raw[dbPlanNotional] = optPadded(p.Notional)
		raw[dbPlanSellTargetPrice] = optPadded(p.SellTargetPrice)
		raw[dbPlanStopPrice] = optPadded(p.StopPrice)
		raw[dbPlanInvalidationPrice] = optPadded(p.InvalidationPrice)
		if p.Expiry != nil {
			raw[dbPlanValidUntil] = *p.Expiry
		}
		raw[dbPlanBudget] = paddedNumeric(p.Budget)
		raw[dbPlanBudgetSource] = p.BudgetSource
		raw[dbPlanDataCutoff] = p.DataCutoff
		if p.LastBarAt != nil {
			raw[dbPlanLastBarAt] = *p.LastBarAt
		}
		raw[dbPlanMockOnly] = p.MockOnly
		raw[dbPlanAtr] = optPadded(p.Atr)
		raw[dbPlanSupportPrice] = optPadded(p.SupportPrice)
		raw[dbPlanResistancePrice] = optPadded(p.ResistancePrice)
		raw[dbPlanReasonDetail] = optAnyString(p.ReasonDetail)
		raw[dbPlanInputSHA256] = p.InputSHA256
		raw[dbPlanScoringRunID] = optAnyString(p.ScoringRunID)
		raw[dbPlanScoringBoard] = optAnyString(p.ScoringBoard)
		if p.ScoringRank != nil {
			raw[dbPlanScoringRank] = int32(*p.ScoringRank)
		}
		raw[dbPlanScoringScore] = optAnyString(p.ScoringScore)

		if p.V2Source == "derived" {
			// Derived rows store the v2 group and order fields NULL in the table;
			// AT derives them on read from market, state, mock_only and buy zone.
			raw[dbPlanTriggerParams] = "null"
			raw[dbPlanPriceParams] = "null"
			raw[dbPlanHeld] = "null"
		} else {
			raw[dbPlanSession] = p.Session
			raw[dbPlanVenue] = p.Venue
			raw[dbPlanAccountType] = p.AccountType
			raw[dbPlanSide] = p.Side
			raw[dbPlanRuleVersion] = p.RuleVersion
			raw[dbPlanHorizon] = p.Horizon
			if p.Trigger != nil {
				raw[dbPlanTriggerKind] = p.Trigger.Kind
				params, err := json.Marshal(p.Trigger.Params)
				if err != nil {
					t.Fatal(err)
				}
				raw[dbPlanTriggerParams] = string(params)
			} else {
				raw[dbPlanTriggerParams] = "null"
			}
			if p.OrderPrice != nil {
				raw[dbPlanPriceMethod] = p.OrderPrice.Method
				raw[dbPlanPriceLower] = paddedNumeric(p.OrderPrice.LowerBound)
				raw[dbPlanPriceUpper] = paddedNumeric(p.OrderPrice.UpperBound)
				raw[dbPlanBuyLimitPrice] = paddedNumeric(p.OrderPrice.LowerBound)
				raw[dbPlanBuyMaxPrice] = paddedNumeric(p.OrderPrice.UpperBound)
				if len(p.OrderPrice.Params) > 0 {
					params, err := json.Marshal(p.OrderPrice.Params)
					if err != nil {
						t.Fatal(err)
					}
					raw[dbPlanPriceParams] = string(params)
				} else {
					raw[dbPlanPriceParams] = "null"
				}
			} else {
				raw[dbPlanPriceParams] = "null"
			}
			if len(p.LongHorizon) > 0 {
				var lh struct {
					Judgement      *string `json:"judgement"`
					ThesisState    string  `json:"thesis_state"`
					NextReviewDate string  `json:"next_review_date"`
				}
				if err := json.Unmarshal(p.LongHorizon, &lh); err != nil {
					t.Fatal(err)
				}
				raw[dbPlanJudgement] = optAnyString(lh.Judgement)
				raw[dbPlanThesisState] = lh.ThesisState
				raw[dbPlanNextReviewDate] = lh.NextReviewDate
			}
			if len(p.Held) > 0 {
				raw[dbPlanHeld] = string(p.Held)
			} else {
				raw[dbPlanHeld] = "null"
			}
		}
		rows = append(rows, raw)
	}
	return batch, rows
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
	batchRow, planRows := dbRowsFromRecordedResponse(t, httpResp)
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
	pool := &fakeDirectPool{tx: &fakeDirectTx{results: map[string][][]any{
		"FROM public.operator_watchlist_current": {{"1000000"}},
		"FROM public.strategy_stage_events": {
			{"level_plan_v3", "0123456789abcdef0123456789abcdef01234567", []any{"kr", "us_day"}, "mock_running"},
			{"other", "ffffffffffffffffffffffffffffffffffffffff", []any{"kr"}, "live"},
		},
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
	fixture := yamlToJSON(t, contractDir+"examples/active_kr.yaml")
	resp, err := decodeLevelPlansResponse(fixture)
	if err != nil {
		t.Fatal(err)
	}
	batchRow, planRows := dbRowsFromRecordedResponse(t, resp)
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
		"150.000000000000000000": "150",
		"1500000.000000000000":   "1500000",
		"10000.000000000000":     "10000",
		"0.010000":               "0.01",
		"0.001":                  "0.001",
		"0.000":                  "0",
		"-0.5000":                "-0.5",
	} {
		if got := plainDecimalText(in); got != want {
			t.Errorf("plainDecimalText(%q) = %q, want %q", in, got, want)
		}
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
