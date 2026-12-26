package markettapcmd

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/mgh3326/fillwire/internal/exitcode"
	"github.com/mgh3326/fillwire/internal/jsonl"
	"github.com/mgh3326/fillwire/internal/marketminute"
	"github.com/mgh3326/fillwire/internal/minutepg"
	"github.com/mgh3326/fillwire/internal/usminute"
)

// checkWriterFlags refuses writer and targets-API flag combinations that would
// do something other than what was asked.
func checkWriterFlags(opts *options, mode usminute.Mode, stderr io.Writer) int {
	refuse := func(message string) int {
		fmt.Fprintf(stderr, "market-tap: %s\n", message)
		return exitcode.Usage
	}
	if mode == usminute.ModeWrite && strings.TrimSpace(opts.dbRole) == "" {
		fmt.Fprintln(stderr, "market-tap: -db-writer write needs a non-empty -db-role")
		return ExitConfiguration
	}
	switch mode {
	case usminute.ModeShadow:
		if opts.dbShadowOut == "" {
			return refuse("-db-writer shadow needs -db-shadow-out")
		}
	case usminute.ModeOff, usminute.ModeDry:
		if opts.dbShadowOut != "" {
			return refuse("-db-shadow-out applies only to -db-writer shadow or write")
		}
	}
	if opts.targetsURL == "" {
		if opts.targetsToken != "" || opts.usVenues != "" || opts.usVenuesDB {
			return refuse("-targets-token-env, -us-venues and -us-venues-db apply only with -targets-url")
		}
		return 0
	}
	if opts.targetsToken == "" {
		return refuse("-targets-url needs -targets-token-env (the research-minutes ingest token's variable)")
	}
	if (opts.usVenues == "") == !opts.usVenuesDB {
		return refuse("-targets-url needs exactly one of -us-venues or -us-venues-db")
	}
	if err := usminute.ValidateTargetsURL(opts.targetsURL); err != nil {
		fmt.Fprintf(stderr, "market-tap: %v\n", err)
		return ExitConfiguration
	}
	return 0
}

// onceUSFailures explains one-shot US reads and retry rows that could not be
// retained. Continuous runs keep these outcomes for their next poll.
func onceUSFailures(report marketminute.Report, retryDropped int) []string {
	readErrors := 0
	for _, targetErr := range report.Errors {
		if targetErr.Market == "us" && targetErr.Class != marketminute.ClassBackfillWriteFailed {
			readErrors++
		}
	}
	var reasons []string
	if readErrors > 0 {
		reasons = append(reasons, fmt.Sprintf("미국 종목 읽기 실패 %d건", readErrors))
	}
	if retryDropped > 0 {
		reasons = append(reasons, fmt.Sprintf("미국 분봉 재시도 대기열에서 %d건이 유실되었습니다", retryDropped))
	}
	return reasons
}

func onceUSExit(report marketminute.Report, retryDropped int) (int, []string) {
	reasons := onceUSFailures(report, retryDropped)
	if len(reasons) > 0 {
		return 1, reasons
	}
	return 0, nil
}

// writerRuntime holds the writer sink and the targets-API reader.
type writerRuntime struct {
	sink     *usminute.Sink
	resolver usminute.VenueResolver
	opts     *options
	logger   *slog.Logger
	http     *http.Client
	// privileges is set in write mode only.
	privileges *minutepg.Monitor
}

// openUSWriterStore connects the write-mode store. Tests replace it with a
// fake store and no pool.
var openUSWriterStore = func(ctx context.Context, dsn, role string) (usminute.Store, *pgxpool.Pool, error) {
	store, pool, err := usminute.OpenPGStore(ctx, dsn, role)
	if err != nil {
		return nil, nil, err
	}
	return store, pool, nil
}

// newWriter opens what the flags ask for: a database pool when the mode is
// write or venues come from us_symbol_universe, the shadow file, and the
// venue resolver. Off mode with no targets URL opens nothing.
func newWriter(ctx context.Context, opts *options, mode usminute.Mode, logger *slog.Logger) (*writerRuntime, func(), error) {
	runtime := &writerRuntime{opts: opts, logger: logger}
	var closers []func()
	closeAll := func() {
		for index := len(closers) - 1; index >= 0; index-- {
			closers[index]()
		}
	}
	fail := func(err error) (*writerRuntime, func(), error) {
		closeAll()
		return nil, func() {}, err
	}
	var store usminute.Store
	var pool *pgxpool.Pool
	if mode == usminute.ModeWrite || opts.usVenuesDB {
		dsn := os.Getenv(opts.dbDSNEnv)
		if dsn == "" {
			return fail(fmt.Errorf("database DSN variable %s is unset", opts.dbDSNEnv))
		}
		connectCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
		opened, openedPool, err := openUSWriterStore(connectCtx, dsn, opts.dbRole)
		cancel()
		if err != nil {
			return fail(err)
		}
		store, pool = opened, openedPool
		if pool != nil {
			closers = append(closers, pool.Close)
		}
	}
	if mode == usminute.ModeWrite && pool != nil {
		runtime.privileges = &minutepg.Monitor{Logger: logger, Check: func(ctx context.Context) ([]string, error) {
			return usminute.MissingPrivileges(ctx, pool)
		}}
		runtime.privileges.Poll(ctx)
	}
	if mode != usminute.ModeOff {
		var shadow io.Writer
		if opts.dbShadowOut != "" {
			file, err := openRotatingShadow(opts.dbShadowOut, time.Now)
			if err != nil {
				return fail(errors.New("writer shadow output is not writable"))
			}
			closers = append(closers, func() { file.Close() })
			shadow = file
		}
		config := usminute.Config{Mode: mode, Shadow: shadow, Logf: func(format string, args ...any) {
			logger.Warn(fmt.Sprintf(format, args...))
		}}
		if store != nil && mode == usminute.ModeWrite {
			config.Store = store
		}
		sink, err := usminute.NewSink(config)
		if err != nil {
			return fail(err)
		}
		runtime.sink = sink
	}
	switch {
	case opts.usVenues != "":
		venues, err := usminute.LoadStaticVenues(opts.usVenues)
		if err != nil {
			return fail(err)
		}
		runtime.resolver = venues
	case opts.usVenuesDB:
		runtime.resolver = usminute.UniverseVenues{DB: pool}
	}
	return runtime, closeAll, nil
}

// onceFailure is why a one-shot run must not exit 0, or "". The writer's
// retry queue lives in memory, so rows still pending when the process exits
// were never committed; a failed targets refresh means the poll did not cover
// the target list. A continuous run keeps both for its next poll instead.
func onceFailure(refreshFailed bool, pending int) string {
	switch {
	case pending > 0:
		return fmt.Sprintf("%d rows were not written to %s", pending, usminute.Table)
	case refreshFailed:
		return "the targets refresh failed; the one-shot poll did not cover the target list"
	default:
		return ""
	}
}

// onceRefusal is why a one-shot run that dropped a bar must not exit 0, or "".
func onceRefusal(refused int, table string) string {
	if refused == 0 {
		return ""
	}
	return fmt.Sprintf("분봉 %d건이 거부되어 %s 에 저장되지 않았습니다", refused, table)
}

// refreshTargets reads auto_trader's US targets and replaces the poller's
// list. A failure keeps the previous list.
func (w *writerRuntime) refreshTargets(ctx context.Context, poller *marketminute.Poller) error {
	set, err := usminute.FetchUSTargets(ctx, w.http, w.opts.targetsURL, w.opts.targetsHdr, os.Getenv(w.opts.targetsToken))
	if err != nil {
		return err
	}
	fetchedAt := time.Now().UTC()
	resolveCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	plan, err := usminute.PlanTargets(resolveCtx, set.Symbols, w.resolver)
	cancel()
	if err != nil {
		return err
	}
	if len(plan.Unresolved) > 0 {
		// resolve_us_exchanges reports these as UnresolvedSymbol; they are
		// never put on a guessed venue.
		w.logger.Warn("market-tap US symbols without a venue are skipped", "count", len(plan.Unresolved), "symbols", plan.Unresolved)
	}
	snapshot := marketminute.NewTargetSnapshot(set.ComputedAt, set.AgeSeconds, set.Symbols, fetchedAt)
	return poller.SetTargetPlan(plan.Targets, snapshot, set.Backfill)
}

// runCompare is "market-tap compare": fillwire rows (the shadow JSONL, plus
// any fillwire-batch rows already in the table) against the Python
// collector's rows of the same symbols and minutes.
func runCompare(args []string, stdout, stderr io.Writer) int {
	flags := flag.NewFlagSet("market-tap compare", flag.ContinueOnError)
	flags.SetOutput(stderr)
	shadow := flags.String("shadow", "", "fillwire writer shadow JSONL (-db-shadow-out)")
	pythonFile := flags.String("python", "", "Python rows as JSONL in the shadow shape, instead of reading the table")
	dsnEnv := flags.String("db-dsn-env", "", "environment variable holding a DSN that can SELECT public.us_candles_1m")
	role := flags.String("db-role", usminute.DefaultRole, "database role the DSN must connect as (empty: any)")
	fromRaw := flags.String("from", "", "window start, RFC3339 (default: first fillwire minute)")
	toRaw := flags.String("to", "", "window end, RFC3339, exclusive (default: after the last fillwire minute)")
	examples := flags.Int("examples", 20, "example keys listed per finding")
	if err := flags.Parse(args); err != nil {
		return exitcode.Usage
	}
	if *shadow == "" || (*pythonFile == "") == (*dsnEnv == "") {
		fmt.Fprint(stderr, "usage: market-tap compare -shadow FILE (-db-dsn-env NAME | -python FILE) [-from RFC3339 -to RFC3339]\n")
		return exitcode.Usage
	}
	var from, to time.Time
	for _, item := range []struct {
		raw    string
		target *time.Time
	}{{*fromRaw, &from}, {*toRaw, &to}} {
		if item.raw == "" {
			continue
		}
		parsed, err := time.Parse(time.RFC3339, item.raw)
		if err != nil {
			fmt.Fprintf(stderr, "market-tap compare: %q is not RFC3339\n", item.raw)
			return exitcode.Usage
		}
		*item.target = parsed
	}
	fillwire, shadowTail, err := readRowsFile(*shadow)
	if err != nil {
		fmt.Fprintf(stderr, "market-tap compare: %v\n", err)
		return exitcode.Failure
	}
	if len(fillwire) == 0 {
		fmt.Fprintln(stderr, "market-tap compare: the shadow file has no rows")
		return exitcode.Failure
	}
	// Resolved once and used for both the query and the comparison; an empty
	// or reversed window would compare nothing and report ok.
	from, to, err = usminute.Window(fillwire, from, to)
	if err != nil {
		fmt.Fprintf(stderr, "market-tap compare: %v\n", err)
		return exitcode.Usage
	}
	var python []Row
	var pythonTail int
	if *pythonFile != "" {
		python, pythonTail, err = readRowsFile(*pythonFile)
		if err != nil {
			fmt.Fprintf(stderr, "market-tap compare: %v\n", err)
			return exitcode.Failure
		}
	} else {
		dsn := os.Getenv(*dsnEnv)
		if dsn == "" {
			fmt.Fprintf(stderr, "market-tap compare: DSN variable %s is unset\n", *dsnEnv)
			return ExitConfiguration
		}
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer cancel()
		_, pool, err := usminute.OpenPGStore(ctx, dsn, *role)
		if err != nil {
			fmt.Fprintf(stderr, "market-tap compare: %v\n", err)
			return ExitConfiguration
		}
		defer pool.Close()
		stored, pythonRows, other, err := usminute.LoadStoredRows(ctx, pool, rowSymbols(fillwire), from, to)
		if err != nil {
			fmt.Fprintf(stderr, "market-tap compare: %v\n", err)
			return exitcode.Failure
		}
		if other > 0 {
			fmt.Fprintf(stderr, "market-tap compare: %d stored rows from other writers are not compared\n", other)
		}
		fillwire = append(fillwire, stored...)
		python = pythonRows
	}
	report := usminute.Compare(fillwire, python, usminute.CompareOptions{From: from, To: to, Examples: *examples})
	report.TruncatedTail = shadowTail + pythonTail
	encoder := json.NewEncoder(stdout)
	encoder.SetIndent("", "  ")
	if err := encoder.Encode(report); err != nil {
		return exitcode.Failure
	}
	if !report.OK {
		return exitcode.Attention
	}
	return 0
}

// Row is the writer's row, aliased for the compare helpers.
type Row = usminute.Row

func readRowsFile(path string) ([]Row, int, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, 0, fmt.Errorf("%s unreadable", path)
	}
	defer file.Close()
	reader, err := jsonl.Snapshot(file)
	if err != nil {
		return nil, 0, fmt.Errorf("%s unreadable", path)
	}
	return usminute.ReadRowsWithTail(reader)
}

func rowSymbols(rows []Row) []string {
	seen := map[string]bool{}
	var out []string
	for _, row := range rows {
		if !seen[row.Symbol] {
			seen[row.Symbol] = true
			out = append(out, row.Symbol)
		}
	}
	return out
}
