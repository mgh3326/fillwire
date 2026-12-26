package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"slices"
	"strings"
	"syscall"
	"time"

	"github.com/mgh3326/fillwire/internal/exitcode"
	"github.com/mgh3326/fillwire/internal/kst"
	"github.com/mgh3326/fillwire/internal/marketminute"
	"github.com/mgh3326/fillwire/internal/minutebackfill"
	"github.com/mgh3326/fillwire/internal/upbitminute"
)

const usage = `Usage:
  minute-backfill run --calendar FILE --symbols LIST --from YYYY-MM-DD --to YYYY-MM-DD [options]
  minute-backfill probe --calendar FILE [--market kr|us] [--sources LIST] [options]
  minute-backfill run --market crypto (--symbols LIST | --top N) --from YYYY-MM-DD --to YYYY-MM-DD [options]
  minute-backfill probe --market crypto [--symbols LIST | --top N] [--days LIST] [options]
  minute-backfill gate --calendar FILE --source KIWOOM|KB|NH|TOSS --pool POOL --symbols LIST --out FILE [options]
  minute-backfill gaps --symbols LIST --from YYYY-MM-DD --to YYYY-MM-DD
  minute-backfill fill --symbols LIST --from YYYY-MM-DD --to YYYY-MM-DD [--batch-id ID]

Run store writes against the desktop research schema. Probe reports JSON Lines.
Gaps lists Upbit minutes missing from public.crypto_candles_1m (read-only) and
fill inserts only those; both read UPBIT_MINUTE_WRITER_DSN and use UTC dates.
Gate writes a sourcepool equivalence report during the live session.
`

type options struct {
	calendar, market, venues, symbols   string
	from, to, days, sources, batch      string
	nhTimeField, nhUSTimeField, kbClass string
	verified, recheck                   []string
	crossCheck, top                     int
	allowDaytime, nhLive, skipPresentPi bool
	rates                               map[string]*float64
}

func parse(command string, args []string, output io.Writer) (options, error) {
	fs := flag.NewFlagSet(command, flag.ContinueOnError)
	fs.SetOutput(output)
	fs.Usage = func() {
		fmt.Fprint(output, usage)
		fs.PrintDefaults()
	}
	o := options{rates: make(map[string]*float64)}
	fs.StringVar(&o.calendar, "calendar", "", "exchange calendar JSON")
	fs.StringVar(&o.market, "market", "kr", "kr, us or crypto")
	fs.StringVar(&o.venues, "venues", "", "comma-separated venues (kr: KRX,NXT; us: COMBINED; crypto: UPBIT)")
	fs.StringVar(&o.symbols, "symbols", "", "comma-separated symbols")
	fs.IntVar(&o.top, "top", 0, "crypto: instead of --symbols, the N KRW markets with the largest 24h trade value now")
	fs.BoolVar(&o.allowDaytime, "allow-daytime", false, "allow KIS on XKRX sessions from 08:00 to 20:00 KST")
	fs.StringVar(&o.nhTimeField, "nh-minute-time-field", "", "NH KR response field verified to hold the minute")
	fs.StringVar(&o.kbClass, "kb-class", "kospi", "KB symbols' market class (kospi or kosdaq)")
	for _, source := range brokerOrder {
		o.rates[source] = fs.Float64(strings.ToLower(source)+"-rate", brokerCaps[source], source+" request cap per second")
	}
	switch command {
	case "probe":
		fs.BoolVar(&o.nhLive, "nh-live", false, "use the NH live data host (default: mock host)")
		fs.StringVar(&o.nhUSTimeField, "nh-us-minute-time-field", "", "NH US response field verified to hold the minute")
		fs.StringVar(&o.sources, "sources", "", "comma-separated brokers to probe (kr default: KIS; us default: TOSS)")
		fs.StringVar(&o.days, "days", "", "comma-separated sample dates (default: 1, 3, 6, 11 months ago, on open days)")
	case "run":
		fs.BoolVar(&o.skipPresentPi, "skip-present-in-pi", false, "pi에 해당 날짜의 전체 분봉이 있으면 가져오지 않음 (PI_READ_DSN 필요)")
		fs.StringVar(&o.from, "from", "", "first trading date, inclusive")
		fs.StringVar(&o.to, "to", "", "last trading date, inclusive")
		fs.StringVar(&o.batch, "batch-id", "", "batch identifier containing backfill")
		fs.IntVar(&o.crossCheck, "cross-check-days", 2, "number of sample symbol-days per KR broker and venue")
		fs.Func("verified", "repeatable SOURCE:VENUE:OLDEST_DAY=EVIDENCE from probe", func(value string) error {
			o.verified = append(o.verified, value)
			return nil
		})
		fs.Func("recheck", "repeatable SOURCE:VENUE to cross-check again after a recorded mismatch", func(value string) error {
			o.recheck = append(o.recheck, value)
			return nil
		})
	}
	if err := fs.Parse(args); err != nil {
		return o, err
	}
	// Crypto trades every day, so it needs no exchange calendar.
	if fs.NArg() != 0 || o.calendar == "" && o.market != "crypto" {
		return o, errors.New("provide --calendar and use named flags")
	}
	if o.market != "kr" && o.market != "us" && o.market != "crypto" {
		return o, errors.New("--market must be kr, us or crypto")
	}
	if o.top < 0 || o.top > 0 && (o.market != "crypto" || o.symbols != "") {
		return o, errors.New("--top must be positive, with --market crypto and without --symbols")
	}
	defaultVenues, defaultSymbol := "KRX,NXT", "005930"
	switch o.market {
	case "us":
		defaultVenues, defaultSymbol = "COMBINED", "AAPL"
	case "crypto":
		defaultVenues, defaultSymbol = "UPBIT", "KRW-BTC"
	}
	if o.venues == "" {
		o.venues = defaultVenues
	}
	if o.symbols == "" && o.top == 0 && command == "probe" {
		o.symbols = defaultSymbol
	}
	if o.symbols == "" && o.top == 0 {
		return o, errors.New("--symbols is required")
	}
	if o.batch == "" {
		o.batch = "minute-backfill-" + time.Now().UTC().Format("20060102T150405.000000000Z")
	}
	if command == "run" && (!strings.Contains(o.batch, "backfill") || o.crossCheck < 1) {
		return o, errors.New("--batch-id must include backfill and --cross-check-days must be positive")
	}
	return o, nil
}

func list(raw string) []string {
	fields := strings.Split(raw, ",")
	for i := range fields {
		fields[i] = strings.TrimSpace(fields[i])
	}
	slices.Sort(fields)
	return slices.Compact(fields)
}

func tradingDay(calendar *marketminute.Calendar, market string, day time.Time) bool {
	switch market {
	case "crypto":
		return true
	case "kr":
		return calendar.KRTradingDay(day)
	}
	_, open := calendar.USRegularClose(day.Format(time.DateOnly))
	return open
}

func jobsFor(command string, o options, calendar *marketminute.Calendar, now time.Time) ([]minutebackfill.Job, error) {
	zone := kst.Zone
	switch o.market {
	case "us":
		zone = marketminute.Eastern
	case "crypto":
		zone = time.UTC
	}
	var days []string
	switch {
	case command == "run":
		from, a := time.ParseInLocation(time.DateOnly, o.from, zone)
		to, b := time.ParseInLocation(time.DateOnly, o.to, zone)
		if a != nil || b != nil || to.Before(from) {
			return nil, errors.New("--from and --to must be an ordered date range")
		}
		for day := from; !day.After(to); day = day.AddDate(0, 0, 1) {
			if tradingDay(calendar, o.market, day) {
				days = append(days, day.Format(time.DateOnly))
			}
		}
	case o.days != "":
		days = list(o.days)
	default:
		local := now.In(zone)
		for _, months := range []int{1, 3, 6, 11} {
			day := local.AddDate(0, -months, 0)
			for !tradingDay(calendar, o.market, day) {
				day = day.AddDate(0, 0, -1)
			}
			days = append(days, day.Format(time.DateOnly))
		}
	}
	var jobs []minutebackfill.Job
	for _, day := range days {
		for _, venue := range list(o.venues) {
			for _, symbol := range list(o.symbols) {
				job := minutebackfill.Job{Scope: minutebackfill.Scope{Market: o.market, Venue: venue}, Symbol: symbol, Day: day}
				if _, _, err := job.Bounds(); err != nil {
					return nil, err
				}
				jobs = append(jobs, job)
			}
		}
	}
	if len(jobs) == 0 {
		return nil, errors.New("no trading days in the requested window")
	}
	return jobs, nil
}

func run(ctx context.Context, args []string, stdout, stderr io.Writer, now func() time.Time) error {
	if len(args) == 0 || slices.Contains([]string{"-h", "--help", "help"}, args[0]) {
		fmt.Fprint(stdout, usage)
		return nil
	}
	command := args[0]
	if command == "gate" {
		return runGate(ctx, args[1:], stdout, stderr, now)
	}
	if command == "gaps" || command == "fill" {
		return upbitminute.RunBackfill(ctx, command, args[1:], os.Getenv("UPBIT_MINUTE_WRITER_DSN"), upbitHTTP(), stdout, stderr, now())
	}
	if command != "run" && command != "probe" {
		return errors.New("expected subcommand run, probe, gate, gaps or fill")
	}
	o, err := parse(command, args[1:], stderr)
	if errors.Is(err, flag.ErrHelp) {
		return nil
	}
	if err != nil {
		return err
	}
	raw := []byte("{}")
	if o.calendar != "" {
		if raw, err = os.ReadFile(o.calendar); err != nil {
			return errors.New("cannot read exchange calendar")
		}
	}
	calendar, err := marketminute.LoadCalendar(raw)
	if err != nil {
		return err
	}
	if o.top > 0 {
		markets, err := upbitminute.TopMarkets(ctx, upbitHTTP(), o.top)
		if err != nil {
			return err
		}
		o.symbols = strings.Join(markets, ",")
		fmt.Fprintf(stderr, "top %d KRW markets by 24h trade value: %s\n", len(markets), o.symbols)
	}
	jobs, err := jobsFor(command, o, calendar, now())
	if err != nil {
		return err
	}
	names, evidence, err := selected(command, o)
	if err != nil {
		return err
	}
	recheck, err := rechecks(o, evidence)
	if err != nil {
		return err
	}
	env := minutebackfill.Environment{Calendar: calendar, Clock: clockFunc(now), AllowDaytime: o.allowDaytime}
	if slices.Contains(names, "KIS") {
		if err := env.CheckDaytime(); err != nil {
			return err
		}
	}
	sources, err := openSources(o, names, evidence, calendar, now)
	if err != nil {
		return err
	}
	if command == "probe" {
		return printProbe(ctx, stdout, env, sources, jobs)
	}
	store, closeStore, err := minutebackfill.OpenPostgres(ctx, os.Getenv("RESEARCH_PG_DSN"))
	if err != nil {
		return err
	}
	defer closeStore()
	var pi minutebackfill.PiReader
	if o.skipPresentPi {
		piStore, closePi, openErr := minutebackfill.OpenPiPostgres(ctx, os.Getenv("PI_READ_DSN"))
		if openErr != nil {
			return openErr
		}
		defer closePi()
		pi = piStore
	}
	summary, err := env.Run(ctx, store, minutebackfill.RunOptions{Jobs: jobs, Sources: sources, Batch: o.batch,
		CrossCheck: o.crossCheck, Recheck: recheck, SkipPresentInPi: o.skipPresentPi, Pi: pi})
	lines := make([]string, 0, len(summary.Excluded)+len(summary.Dropped)+len(summary.ClosingMismatches))
	for key, why := range summary.Excluded {
		lines = append(lines, fmt.Sprintf("excluded %s %s/%s (%s)", key.Source, key.Market, key.Venue, why))
	}
	for key, count := range summary.Dropped {
		lines = append(lines, fmt.Sprintf("dropped %s %s/%s candles=%d", key.Source, key.Market, key.Venue, count))
	}
	for key, count := range summary.ClosingMismatches {
		lines = append(lines, fmt.Sprintf("closing_mismatch %s %s/%s candles=%d", key.Source, key.Market, key.Venue, count))
	}
	slices.Sort(lines)
	for _, line := range lines {
		fmt.Fprintln(stdout, line)
	}
	fmt.Fprintf(stdout, "batch=%s completed=%d skipped=%d failed=%d\n", o.batch, summary.Completed, summary.Skipped, summary.Failed)
	if err == nil && summary.Failed > 0 {
		err = errors.New("some jobs failed; see backfill_manifest")
	}
	return err
}

type clockFunc func() time.Time

func (f clockFunc) Now() time.Time { return f() }

type probeRow struct {
	Source     string         `json:"source"`
	Market     string         `json:"market"`
	Venue      string         `json:"venue"`
	Symbol     string         `json:"symbol"`
	Day        string         `json:"day"`
	Status     string         `json:"status"`
	Reason     string         `json:"reason,omitempty"`
	Oldest     string         `json:"oldest_date_returned,omitempty"`
	Segments   map[string]int `json:"segments"`
	Calls      int            `json:"calls"`
	Rows       int            `json:"rows"`
	End        string         `json:"end_reason,omitempty"`
	Stage      string         `json:"failure_stage,omitempty"`
	ErrorClass string         `json:"error_class,omitempty"`
}

func printProbe(ctx context.Context, out io.Writer, env minutebackfill.Environment, sources []minutebackfill.Source, jobs []minutebackfill.Job) error {
	enc := json.NewEncoder(out)
	failed := false
	for _, source := range sources {
		var sample []minutebackfill.Job
		for _, job := range jobs {
			if _, ok := source.Evidence[job.Scope]; ok {
				sample = append(sample, job)
			}
		}
		result, err := env.Probe(ctx, source, sample)
		for _, m := range result {
			if err := enc.Encode(probeRow{m.Source, m.Market, m.Venue, m.Symbol, m.Day, m.Status, m.Reason,
				m.Oldest, m.Coverage(), m.Calls, len(m.Bars), m.End, m.Stage, m.ErrorClass}); err != nil {
				return err
			}
			failed = failed || m.Status == "error"
		}
		if err != nil {
			return err
		}
	}
	if failed {
		return errors.New("some broker probe samples failed")
	}
	return nil
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, os.Args[1:], os.Stdout, os.Stderr, time.Now); err != nil {
		fmt.Fprintln(os.Stderr, "minute-backfill:", err)
		os.Exit(exitcode.Failure)
	}
}
