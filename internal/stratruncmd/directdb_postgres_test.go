package stratruncmd

import (
	"context"
	"encoding/json"
	"fmt"
	"net/url"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

const (
	insertLevelPlanBatchSQL = `
INSERT INTO public.level_plan_batches
  (id, market, observed_at, cutoff_at, session_date, rules_version, params,
   watchlist_state, warnings, plan_count)
VALUES ($1, $2, $3::text::timestamptz, $4::text::timestamptz, $5::text::date,
        $6, $7::text::jsonb, $8, $9, $10)`

	insertLevelPlanSQL = `
INSERT INTO public.level_plans (
  id, batch_id, symbol, plan_version, state, reason_code, rationale_codes,
  quote_currency, quantity, notional, sell_target_price, stop_price,
  invalidation_price, valid_until, budget, budget_source, data_cutoff,
  last_bar_at, mock_only, atr, support_price, resistance_price, reason_detail,
  input_sha256, buy_limit_price, buy_max_price, scoring_run_id, session, venue,
  account_type, side, rule_version, horizon, trigger_kind, trigger_params,
  price_method, price_lower, price_upper, price_params, judgement, thesis_state,
  next_review_date, inputs
) VALUES (
  $1, $2, $3, $4, $5, $6, $7, $8,
  $9::text::numeric, $10::text::numeric, $11::text::numeric, $12::text::numeric,
  $13::text::numeric, $14::text::timestamptz, $15::text::numeric, $16,
  $17::text::timestamptz, $18::text::timestamptz, $19, $20::text::numeric,
  $21::text::numeric, $22::text::numeric, $23, $24,
  $25::text::numeric, $26::text::numeric, $27::text::uuid, $28, $29,
  $30, $31, $32, $33, $34, $35::text::jsonb, $36,
  $37::text::numeric, $38::text::numeric, $39::text::jsonb, $40, $41,
  $42::text::date, $43::text::jsonb)`
)

var directDBTableDDL = []string{
	`CREATE TABLE public.level_plan_batches (
		id bigint PRIMARY KEY,
		market text NOT NULL,
		observed_at timestamptz NOT NULL,
		cutoff_at timestamptz NOT NULL,
		session_date date NOT NULL,
		rules_version text NOT NULL,
		params jsonb NOT NULL,
		watchlist_state text NOT NULL,
		warnings text[] NOT NULL,
		plan_count integer NOT NULL)`,
	`CREATE TABLE public.level_plans (
		id bigint PRIMARY KEY,
		batch_id bigint NOT NULL,
		symbol text NOT NULL,
		plan_version integer NOT NULL,
		state text NOT NULL,
		reason_code text,
		rationale_codes text[] NOT NULL,
		quote_currency text NOT NULL,
		quantity numeric(38, 18),
		notional numeric(38, 12),
		sell_target_price numeric(38, 12),
		stop_price numeric(38, 12),
		invalidation_price numeric(38, 12),
		valid_until timestamptz,
		budget numeric(38, 12) NOT NULL,
		budget_source text NOT NULL,
		data_cutoff timestamptz NOT NULL,
		last_bar_at timestamptz,
		mock_only boolean NOT NULL,
		atr numeric(38, 12),
		support_price numeric(38, 12),
		resistance_price numeric(38, 12),
		reason_detail text,
		input_sha256 text NOT NULL,
		buy_limit_price numeric(38, 12),
		buy_max_price numeric(38, 12),
		scoring_run_id uuid,
		session text,
		venue text,
		account_type text,
		side text,
		rule_version text,
		horizon text,
		trigger_kind text,
		trigger_params jsonb,
		price_method text,
		price_lower numeric(38, 12),
		price_upper numeric(38, 12),
		price_params jsonb,
		judgement text,
		thesis_state text,
		next_review_date date,
		inputs jsonb NOT NULL)`,
	`CREATE TABLE public.operator_watchlist_current (
		market text NOT NULL,
		budget_krw numeric NOT NULL)`,
	`CREATE TABLE public.strategy_stage_events (
		strategy_id text NOT NULL,
		code_sha text NOT NULL,
		markets text[] NOT NULL,
		price_inputs text[] NOT NULL,
		non_price_inputs text[] NOT NULL,
		stage text NOT NULL,
		version bigint NOT NULL)`,
}

// dsnInDatabase points a postgres:// URL DSN at another database, dropping
// any dbname/database query parameter the way the CI fixture helpers do.
func dsnInDatabase(t *testing.T, dsn, database string) string {
	t.Helper()
	u, err := url.Parse(dsn)
	if err != nil || (u.Scheme != "postgres" && u.Scheme != "postgresql") {
		t.Fatal("STRATRUN_CI_DSN must be a postgres:// URL")
	}
	q := u.Query()
	q.Del("dbname")
	q.Del("database")
	u.RawQuery = q.Encode()
	u.Path = "/" + database
	return u.String()
}

// onlyIn fails the test unless the connection is in the scratch database.
func onlyIn(ctx context.Context, t *testing.T, conn interface {
	QueryRow(context.Context, string, ...any) pgx.Row
}, database string) {
	t.Helper()
	var current string
	if err := conn.QueryRow(ctx, "SELECT current_database()").Scan(&current); err != nil || current != database {
		t.Fatalf("fixture connection is in database %q, not the scratch database %q (err %v)", current, database, err)
	}
}

func argOptString(p *string) any {
	if p == nil {
		return nil
	}
	return *p
}

func argOptTime(t *testing.T, s *string) any {
	t.Helper()
	if s == nil {
		return nil
	}
	return *s
}

func argJSON(raw json.RawMessage) any {
	trim := strings.TrimSpace(string(raw))
	if trim == "" || trim == "null" {
		return nil
	}
	return trim
}

// connectTestAdmin opens the admin connection used to create and drop the
// scratch database. Connection errors can carry the DSN password, so failures
// return fixed text that names only the step.
func connectTestAdmin(ctx context.Context, dsn string) (*pgx.Conn, string) {
	conn, err := pgx.Connect(ctx, dsn)
	if err != nil {
		return nil, "postgres test: connect failed"
	}
	return conn, ""
}

// openTestPool parses the DSN, creates the pool, pings it and checks that a
// connection can be acquired. Each failure names its step and never formats
// the underlying error value.
func openTestPool(ctx context.Context, dsn string) (*pgxpool.Pool, string) {
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, "postgres test: DSN parse failed"
	}
	// Go formats the typed date columns; DateStyle must not change the answer.
	cfg.ConnConfig.RuntimeParams["DateStyle"] = "SQL, DMY"
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, "postgres test: pool creation failed"
	}
	pingCtx, cancelPing := context.WithTimeout(ctx, 15*time.Second)
	defer cancelPing()
	if err := pool.Ping(pingCtx); err != nil {
		pool.Close()
		return nil, "postgres test: ping failed"
	}
	conn, err := pool.Acquire(ctx)
	if err != nil {
		pool.Close()
		return nil, "postgres test: connection acquisition failed"
	}
	conn.Release()
	return pool, ""
}

func TestDirectConnectionHelpersHideDSN(t *testing.T) {
	const marker = "marker-password-9615"
	malformed := "postgres://user:" + marker + "@127.0.0.1:notaport/db"
	unreachable := "postgres://user:" + marker + "@127.0.0.1:1/db?sslmode=disable&connect_timeout=1"
	cases := []struct {
		name string
		dsn  string
		step string
	}{
		{name: "malformed", dsn: malformed, step: "DSN parse"},
		{name: "unreachable", dsn: unreachable, step: "ping"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			_, fail := openTestPool(ctx, tc.dsn)
			if fail == "" {
				t.Fatal("expected the connection helper to fail")
			}
			if !strings.Contains(fail, tc.step) {
				t.Fatalf("failure %q does not name the step %q", fail, tc.step)
			}
			if strings.Contains(fail, marker) || strings.Contains(fail, tc.dsn) {
				t.Fatalf("failure %q leaks the DSN", fail)
			}
		})
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	_, fail := connectTestAdmin(ctx, malformed)
	if fail == "" {
		t.Fatal("expected admin connect to fail")
	}
	if !strings.Contains(fail, "connect") || strings.Contains(fail, marker) || strings.Contains(fail, malformed) {
		t.Fatalf("admin connect failure %q leaks the DSN or omits the step", fail)
	}
}

// TestDirectReadsAgainstPostgres exercises the real queries over an
// independently seeded Auto Trader-shaped snapshot. It runs only when
// STRATRUN_CI_DSN points at the CI PostgreSQL service; local runs skip it.
// Every fixture object lives in a uniquely named scratch database this test
// creates and drops, and every connection verifies current_database() first,
// so it never touches an existing Auto Trader database or its relations.
func TestDirectReadsAgainstPostgres(t *testing.T) {
	adminDSN := os.Getenv("STRATRUN_CI_DSN")
	if adminDSN == "" {
		t.Skip("STRATRUN_CI_DSN is set only for the CI PostgreSQL fixture")
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	server, fail := connectTestAdmin(ctx, adminDSN)
	if fail != "" {
		t.Fatal(fail)
	}
	defer server.Close(context.Background())
	database := fmt.Sprintf("stratrun_ci_%d", time.Now().UnixNano())
	if _, err := server.Exec(ctx, "CREATE DATABASE "+pgx.Identifier{database}.Sanitize()); err != nil {
		t.Fatal(err)
	}
	defer func() {
		_, _ = server.Exec(context.Background(), "DROP DATABASE IF EXISTS "+pgx.Identifier{database}.Sanitize()+" WITH (FORCE)")
	}()
	dsn := dsnInDatabase(t, adminDSN, database)
	pool, fail := openTestPool(ctx, dsn)
	if fail != "" {
		t.Fatal(fail)
	}
	defer pool.Close()
	onlyIn(ctx, t, pool, database)
	var existing int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM (VALUES
		(to_regclass('public.level_plan_batches')),
		(to_regclass('public.level_plans')),
		(to_regclass('public.operator_watchlist_current')),
		(to_regclass('public.strategy_stage_events'))) AS r(oid) WHERE oid IS NOT NULL`).Scan(&existing); err != nil || existing != 0 {
		t.Fatalf("refusing to build fixtures: %d fixture relations already exist (err %v)", existing, err)
	}
	for _, stmt := range directDBTableDDL {
		if _, err := pool.Exec(ctx, stmt); err != nil {
			t.Fatal(err)
		}
	}

	seed := loadDirectSeed(t)
	b := seed.PlanBatch
	if _, err := pool.Exec(ctx, insertLevelPlanBatchSQL,
		b.ID, b.Market, b.ObservedAt, b.CutoffAt, b.SessionDate, b.RulesVersion,
		jsonRawText(b.Params), b.WatchlistState, b.Warnings, int32(b.PlanCount)); err != nil {
		t.Fatal(err)
	}
	for _, p := range seed.PlanRows {
		inputs := map[string]any{}
		if p.InputsScoringRunID != nil {
			inputs["scoring_run_id"] = *p.InputsScoringRunID
		}
		if p.ScoringBoard != nil {
			inputs["scoring_board"] = *p.ScoringBoard
		}
		if p.ScoringRank != nil {
			inputs["scoring_rank"] = *p.ScoringRank
		}
		if p.ScoringScore != nil {
			inputs["scoring_score"] = *p.ScoringScore
		}
		if held := jsonRawValue(p.Held); held != nil {
			inputs["held"] = held
		}
		inputsJSON, err := json.Marshal(inputs)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := pool.Exec(ctx, insertLevelPlanSQL,
			p.ID, p.BatchID, p.Symbol, int32(p.PlanVersion), p.State, argOptString(p.ReasonCode),
			p.RationaleCodes, p.QuoteCurrency, argOptString(p.Quantity), argOptString(p.Notional),
			argOptString(p.SellTargetPrice), argOptString(p.StopPrice), argOptString(p.InvalidationPrice),
			argOptTime(t, p.ValidUntil), p.Budget, p.BudgetSource, p.DataCutoff,
			argOptTime(t, p.LastBarAt), p.MockOnly, argOptString(p.Atr), argOptString(p.SupportPrice),
			argOptString(p.ResistancePrice), argOptString(p.ReasonDetail), p.InputSHA256,
			argOptString(p.BuyLimitPrice), argOptString(p.BuyMaxPrice), argOptString(p.ScoringRunID),
			argOptString(p.Session), argOptString(p.Venue), argOptString(p.AccountType),
			argOptString(p.Side), argOptString(p.RuleVersion), argOptString(p.Horizon),
			argOptString(p.TriggerKind), argJSON(p.TriggerParams), argOptString(p.PriceMethod),
			argOptString(p.PriceLower), argOptString(p.PriceUpper), argJSON(p.PriceParams),
			argOptString(p.Judgement), argOptString(p.ThesisState), argOptTime(t, p.NextReviewDate),
			string(inputsJSON)); err != nil {
			t.Fatal(err)
		}
	}
	for _, row := range seed.Registry.WatchlistRows {
		if _, err := pool.Exec(ctx,
			`INSERT INTO public.operator_watchlist_current (market, budget_krw) VALUES ($1, $2::text::numeric)`,
			row.Market, row.BudgetKRW); err != nil {
			t.Fatal(err)
		}
	}
	for _, ev := range seed.Registry.StrategyEvents {
		if _, err := pool.Exec(ctx,
			`INSERT INTO public.strategy_stage_events
				(strategy_id, code_sha, markets, price_inputs, non_price_inputs, stage, version)
			 VALUES ($1, $2, $3, $4, $5, $6, $7)`,
			ev.StrategyID, ev.CodeSHA, ev.Markets, ev.PriceInputs, ev.NonPriceInputs, ev.Stage, ev.Version); err != nil {
			t.Fatal(err)
		}
	}

	db := newPGDirectDB(pgxDirectPool{pool}, directReadTimeout)
	plansFixture := yamlToJSON(t, contractDir+"examples/active_kr.yaml")
	wantPlans, err := decodeLevelPlansResponse(plansFixture)
	if err != nil {
		t.Fatal(err)
	}
	gotPlans, err := db.levelPlans(ctx, "kr")
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(wantPlans, gotPlans) {
		t.Fatalf("plans read differs from the recorded HTTP fixture\nwant=%+v\ngot=%+v", wantPlans, gotPlans)
	}
	noBatch, err := db.levelPlans(ctx, "upbit")
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := planRowsFromResponse(noBatch, "upbit"); err == nil || !strings.Contains(err.Error(), "no batch") {
		t.Fatalf("missing batch err = %v", err)
	}

	registryFixture, err := os.ReadFile("testdata/strategy-registry-config.json")
	if err != nil {
		t.Fatal(err)
	}
	var wantRegistry registrySnapshot
	if err := json.Unmarshal(registryFixture, &wantRegistry); err != nil {
		t.Fatal(err)
	}
	wantRegistry = normalizeRegistrySnapshot(wantRegistry)
	gotRegistry, err := db.registryConfig(ctx, "kr")
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(wantRegistry, gotRegistry) {
		t.Fatalf("registry config differs from the recorded HTTP fixture\nwant=%+v\ngot=%+v", wantRegistry, gotRegistry)
	}
	assertStrategiesAbsent(t, gotRegistry, "live_then_paused", "retired_one")
}
