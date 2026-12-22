package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"math"
	"os"
	"reflect"
	"sort"
	"time"

	"github.com/mgh3326/fillwire/internal/eventscheduler"
	"github.com/mgh3326/fillwire/internal/investorflow"
	"github.com/mgh3326/fillwire/internal/krmovers"
	"github.com/mgh3326/fillwire/internal/kst"
	"github.com/mgh3326/fillwire/internal/naverbudget"
)

const investorFlowDryRunUsage = `usage: event-scheduler kr-investor-flow-dry-run [-config FILE]`
const compareInvestorFlowUsage = `usage: event-scheduler compare-investor-flow -from RFC3339 -to RFC3339 -dry-run-file FILE -python-dsn-env NAME -role READ_ONLY_ROLE`

func runInvestorFlowDryRun(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	flags := flag.NewFlagSet("event-scheduler kr-investor-flow-dry-run", flag.ContinueOnError)
	flags.SetOutput(stderr)
	configPath := flags.String("config", "event-scheduler.toml", "event-scheduler TOML configuration")
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return exitOK
		}
		return exitUsage
	}
	if flags.NArg() != 0 {
		fmt.Fprintln(stderr, investorFlowDryRunUsage)
		return exitUsage
	}
	contents, err := os.ReadFile(*configPath)
	if err != nil {
		fmt.Fprintln(stderr, "event-scheduler: configuration file unreadable")
		return exitConfiguration
	}
	cfg, err := eventscheduler.ParseConfig(contents)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return exitConfiguration
	}
	dsn := os.Getenv(cfg.WriterDSNEnv)
	if dsn == "" {
		fmt.Fprintf(stderr, "event-scheduler: %s is required for KR investor-flow dry run\n", cfg.WriterDSNEnv)
		return exitConfiguration
	}
	pool, err := krmovers.OpenPG(ctx, dsn, cfg.WriterRole)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return writerOpenExit(err)
	}
	defer pool.Close()
	store := investorflow.NewPGStore(pool)
	symbols, err := store.ActiveSymbols(ctx)
	if err != nil {
		fmt.Fprintln(stderr, "event-scheduler: KR investor-flow universe read failed")
		return exitFailed
	}
	client := investorflow.NewClient()
	client.Gate = naverbudget.Default()
	capturedAt := time.Now().UTC()
	rows, warnings := investorflow.BuildBatches(ctx, symbols, client, investorflow.SnapshotDays, capturedAt, 4, investorflow.SymbolBatchSize)
	result := struct {
		// captured_at is the provider capture time. Naver returns only the latest
		// five trading days, so a comparison window must be one this capture covers.
		CapturedAt time.Time          `json:"captured_at"`
		Symbols    int                `json:"symbols"`
		Rows       []investorflow.Row `json:"rows"`
		Missing    []string           `json:"missing_symbols"`
		Warnings   []string           `json:"warnings"`
	}{CapturedAt: capturedAt, Symbols: len(symbols), Rows: rows, Warnings: warnings}
	seen := map[string]bool{}
	for _, row := range rows {
		seen[row.Symbol] = true
	}
	for _, symbol := range symbols {
		if !seen[symbol] {
			result.Missing = append(result.Missing, symbol)
		}
	}
	sort.Strings(result.Missing)
	if err := json.NewEncoder(stdout).Encode(result); err != nil {
		fmt.Fprintln(stderr, "event-scheduler: KR investor-flow dry-run output failed")
		return exitFailed
	}
	return exitOK
}

type investorFlowCapture struct {
	Rows []investorflow.Row `json:"rows"`
}
type investorFlowCompareSummary struct {
	Coverage      string `json:"coverage"`
	ReferenceRows int    `json:"reference_rows"`
	CandidateRows int    `json:"candidate_rows"`
	Missing       int    `json:"missing"`
	Unexpected    int    `json:"unexpected"`
	Changed       int    `json:"changed"`
}

func runCompareInvestorFlow(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	flags := flag.NewFlagSet("event-scheduler compare-investor-flow", flag.ContinueOnError)
	flags.SetOutput(stderr)
	fromRaw := flags.String("from", "", "window start (RFC3339)")
	toRaw := flags.String("to", "", "window end (RFC3339)")
	capturePath := flags.String("dry-run-file", "", "candidate dry-run JSON")
	pythonEnv := flags.String("python-dsn-env", "", "environment variable containing AT read-only DSN")
	role := flags.String("role", "", "AT read-only role")
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return exitOK
		}
		return exitUsage
	}
	if flags.NArg() != 0 {
		fmt.Fprintln(stderr, compareInvestorFlowUsage)
		return exitUsage
	}
	startDate, endDate, windowErr := investorFlowDateWindow(*fromRaw, *toRaw)
	if windowErr != nil || *capturePath == "" || *pythonEnv == "" || *role == "" {
		fmt.Fprintln(stderr, compareInvestorFlowUsage)
		return exitUsage
	}
	captureBytes, err := os.ReadFile(*capturePath)
	if err != nil {
		fmt.Fprintln(stderr, "event-scheduler compare-investor-flow: dry-run file unreadable")
		return exitConfiguration
	}
	var capture investorFlowCapture
	if err := json.Unmarshal(captureBytes, &capture); err != nil {
		fmt.Fprintln(stderr, "event-scheduler compare-investor-flow: dry-run file invalid")
		return exitConfiguration
	}
	dsn := os.Getenv(*pythonEnv)
	if dsn == "" {
		fmt.Fprintf(stderr, "event-scheduler compare-investor-flow: %s is unset\n", *pythonEnv)
		return exitConfiguration
	}
	pool, err := krmovers.OpenPG(ctx, dsn, *role)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return writerOpenExit(err)
	}
	defer pool.Close()
	const query = `SELECT market,symbol,snapshot_date,foreign_net,institution_net,individual_net,foreign_net_buy_rank,foreign_net_sell_rank,institution_net_buy_rank,institution_net_sell_rank,double_buy,double_sell,close,change_rate,volume,foreign_holding_shares,foreign_holding_rate,foreign_consecutive_buy_days,foreign_consecutive_sell_days,institution_consecutive_buy_days,institution_consecutive_sell_days,individual_consecutive_buy_days,individual_consecutive_sell_days,source FROM public.investor_flow_snapshots WHERE market='kr' AND source='naver_finance' AND snapshot_date >= $1::date AND snapshot_date < $2::date ORDER BY symbol,snapshot_date`
	rows, err := pool.Query(ctx, query, startDate, endDate)
	if err != nil {
		fmt.Fprintln(stderr, "event-scheduler compare-investor-flow: reference read failed")
		return exitFailed
	}
	defer rows.Close()
	reference := map[string]investorflow.Row{}
	for rows.Next() {
		var row investorflow.Row
		err = rows.Scan(&row.Market, &row.Symbol, &row.SnapshotDate, &row.ForeignNet, &row.InstitutionNet, &row.IndividualNet, &row.ForeignNetBuyRank, &row.ForeignNetSellRank, &row.InstitutionNetBuyRank, &row.InstitutionNetSellRank, &row.DoubleBuy, &row.DoubleSell, &row.Close, &row.ChangeRate, &row.Volume, &row.ForeignHoldingShares, &row.ForeignHoldingRate, &row.ForeignConsecutiveBuyDays, &row.ForeignConsecutiveSellDays, &row.InstitutionConsecutiveBuyDays, &row.InstitutionConsecutiveSellDays, &row.IndividualConsecutiveBuyDays, &row.IndividualConsecutiveSellDays, &row.Source)
		if err != nil {
			fmt.Fprintln(stderr, "event-scheduler compare-investor-flow: reference row invalid")
			return exitFailed
		}
		reference[investorFlowKey(row)] = row
	}
	if err := rows.Err(); err != nil {
		fmt.Fprintln(stderr, "event-scheduler compare-investor-flow: reference read failed")
		return exitFailed
	}
	candidate := map[string]investorflow.Row{}
	for _, row := range capture.Rows {
		date := row.SnapshotDate.UTC().Format("2006-01-02")
		if date < startDate || date >= endDate {
			continue
		}
		candidate[investorFlowKey(row)] = row
	}
	summary := investorFlowCoverageSummary(len(reference), len(candidate))
	for key, row := range reference {
		other, ok := candidate[key]
		if !ok {
			summary.Missing++
			continue
		}
		if !sameInvestorFlowPayload(row, other) {
			summary.Changed++
		}
	}
	for key := range candidate {
		if _, ok := reference[key]; !ok {
			summary.Unexpected++
		}
	}
	if err := json.NewEncoder(stdout).Encode(summary); err != nil {
		fmt.Fprintln(stderr, "event-scheduler compare-investor-flow: output failed")
		return exitFailed
	}
	if summary.Coverage != "complete" || summary.Missing+summary.Unexpected+summary.Changed > 0 {
		return exitDifference
	}
	return exitOK
}

func investorFlowCoverageSummary(referenceRows, candidateRows int) investorFlowCompareSummary {
	coverage := "complete"
	if referenceRows == 0 || candidateRows == 0 {
		coverage = "inconclusive"
	}
	return investorFlowCompareSummary{Coverage: coverage, ReferenceRows: referenceRows, CandidateRows: candidateRows}
}

func investorFlowDateWindow(fromRaw, toRaw string) (string, string, error) {
	from, fromErr := time.Parse(time.RFC3339, fromRaw)
	to, toErr := time.Parse(time.RFC3339, toRaw)
	if fromErr != nil || toErr != nil || !to.After(from) {
		return "", "", errors.New("invalid comparison time range")
	}
	fromDate := from.In(kst.Zone).Format("2006-01-02")
	toDate := to.In(kst.Zone).Format("2006-01-02")
	if toDate <= fromDate {
		return "", "", errors.New("comparison bounds must span at least one KST trading date")
	}
	return fromDate, toDate, nil
}

func investorFlowKey(row investorflow.Row) string {
	return row.Market + "/" + row.Symbol + "/" + row.SnapshotDate.UTC().Format("2006-01-02") + "/" + row.Source
}
func sameInvestorFlowPayload(a, b investorflow.Row) bool {
	// collected_at is a run timestamp and differs between independent captures;
	// all row values and derived fields remain part of the comparison.
	a.CollectedAt = time.Time{}
	b.CollectedAt = time.Time{}
	if a.Close != nil {
		*a.Close = math.Round(*a.Close*1e6) / 1e6
	}
	if b.Close != nil {
		*b.Close = math.Round(*b.Close*1e6) / 1e6
	}
	if a.ChangeRate != nil {
		*a.ChangeRate = math.Round(*a.ChangeRate*1e4) / 1e4
	}
	if b.ChangeRate != nil {
		*b.ChangeRate = math.Round(*b.ChangeRate*1e4) / 1e4
	}
	if a.ForeignHoldingRate != nil {
		*a.ForeignHoldingRate = math.Round(*a.ForeignHoldingRate*1e4) / 1e4
	}
	if b.ForeignHoldingRate != nil {
		*b.ForeignHoldingRate = math.Round(*b.ForeignHoldingRate*1e4) / 1e4
	}
	return reflect.DeepEqual(a, b)
}
