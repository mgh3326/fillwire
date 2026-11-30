// Package binancebarscmd is the binance-bars command (hk 7494): closed
// Binance 1-minute bars for spot and USD-M futures from the public kline_1m
// websockets, with REST klines filling missed minutes, written to auto_trader's
// public.crypto_candles_1m.
//
//	binance-bars run -enabled -mode dry|shadow|write [options]
//	binance-bars compare -shadow FILE (-ref FILE | -dsn-env NAME) (-day DATE | -from T -to T)
//
// The command is off unless -enabled is given, and the mode defaults to dry.
// shadow appends rows to a JSONL file; only write opens the database, with the
// DSN read from the environment variable -dsn-env names, and it refuses a
// login that is not an insert-only member of at_marketdata_writer.
package binancebarscmd

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"slices"
	"strings"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/mgh3326/fillwire/internal/binancebars"
)

const (
	usage = `usage: binance-bars run -enabled [-mode dry|shadow|write] [-out FILE] [options]
       binance-bars compare -shadow FILE (-ref FILE | -dsn-env NAME) (-day YYYY-MM-DD | -from RFC3339 -to RFC3339)
`
	// ExitConfiguration matches fillwire's configuration refusal.
	ExitConfiguration = 78
	// DefaultDSNEnv names the variable holding the at_marketdata_writer DSN.
	DefaultDSNEnv = "AT_MARKETDATA_WRITER_DSN"
)

// Run executes the command and returns the process exit code.
func Run(args []string, stdout, stderr io.Writer) int {
	return run(args, stdout, stderr, os.Getenv)
}

func run(args []string, stdout, stderr io.Writer, getenv func(string) string) int {
	if len(args) == 0 {
		fmt.Fprint(stderr, usage)
		return 2
	}
	switch args[0] {
	case "run":
		return runWriter(args[1:], stdout, stderr, getenv)
	case "compare":
		return runCompare(args[1:], stdout, stderr, getenv)
	case "-h", "-help", "--help":
		fmt.Fprint(stdout, usage)
		return 0
	}
	fmt.Fprint(stderr, usage)
	return 2
}

func parseVenues(raw string) ([]binancebars.Venue, error) {
	var out []binancebars.Venue
	for _, part := range strings.Split(raw, ",") {
		v, err := binancebars.ParseVenue(strings.TrimSpace(part))
		if err != nil {
			return nil, err
		}
		if !slices.Contains(out, v) {
			out = append(out, v)
		}
	}
	return out, nil
}

func parseSymbols(raw string) ([]string, error) {
	var out []string
	for _, part := range strings.Split(raw, ",") {
		s := strings.ToUpper(strings.TrimSpace(part))
		if s == "" {
			continue
		}
		if !binancebars.ValidSymbol(s) {
			return nil, fmt.Errorf("invalid symbol %q", part)
		}
		if !slices.Contains(out, s) {
			out = append(out, s)
		}
	}
	if len(out) == 0 {
		return nil, errors.New("no symbols")
	}
	return out, nil
}

type writerOptions struct {
	enabled   bool
	mode      string
	venues    string
	symbols   string
	watchlist bool
	out       string
	dsnEnv    string
	backfill  time.Duration
	sweep     time.Duration
	once      bool
}

func runWriter(args []string, stdout, stderr io.Writer, getenv func(string) string) int {
	opts := writerOptions{}
	flags := flag.NewFlagSet("binance-bars run", flag.ContinueOnError)
	flags.SetOutput(stderr)
	flags.BoolVar(&opts.enabled, "enabled", false, "run the writer (default off)")
	flags.StringVar(&opts.mode, "mode", "dry", "dry (count only), shadow (JSONL to -out) or write (insert into crypto_candles_1m)")
	flags.StringVar(&opts.venues, "venues", "spot,usdm_futures", "comma-separated venues: spot, usdm_futures")
	flags.StringVar(&opts.symbols, "symbols", strings.Join(binancebars.DefaultSymbols, ","), "USDT symbols watched on every venue")
	flags.BoolVar(&opts.watchlist, "watchlist", false, "add the operator watchlist's binance rows (spot) read from the DSN")
	flags.StringVar(&opts.out, "out", "", "shadow JSONL output file (appended)")
	flags.StringVar(&opts.dsnEnv, "dsn-env", DefaultDSNEnv, "environment variable holding the PostgreSQL DSN")
	flags.DurationVar(&opts.backfill, "backfill", time.Hour, "how far back to fill at start when nothing newer is stored")
	flags.DurationVar(&opts.sweep, "sweep", 30*time.Second, "how often every series is checked for missing minutes")
	flags.BoolVar(&opts.once, "once", false, "fill from REST up to the newest closed bar and exit (no websocket)")
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	if !opts.enabled {
		fmt.Fprintln(stdout, "binance-bars: disabled (default off); nothing read or written")
		return 0
	}
	venues, err := parseVenues(opts.venues)
	if err != nil {
		fmt.Fprintln(stderr, "binance-bars:", err)
		return 2
	}
	symbols, err := parseSymbols(opts.symbols)
	if err != nil {
		fmt.Fprintln(stderr, "binance-bars:", err)
		return 2
	}
	if opts.backfill <= 0 || opts.backfill > 7*24*time.Hour || opts.sweep < 5*time.Second {
		fmt.Fprintln(stderr, "binance-bars: -backfill must be in (0, 168h] and -sweep at least 5s")
		return 2
	}
	switch opts.mode {
	case "dry":
	case "shadow":
		if opts.out == "" {
			fmt.Fprintln(stderr, "binance-bars: shadow mode needs -out")
			return 2
		}
	case "write":
	default:
		fmt.Fprintln(stderr, "binance-bars: -mode must be dry, shadow or write")
		return 2
	}

	logger := slog.New(slog.NewTextHandler(stderr, nil))
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	var pool *pgxpool.Pool
	if opts.mode == "write" || opts.watchlist {
		dsn := getenv(opts.dsnEnv)
		if dsn == "" {
			fmt.Fprintf(stderr, "binance-bars: %s is not set\n", opts.dsnEnv)
			return ExitConfiguration
		}
		pool, err = pgxpool.New(ctx, dsn)
		if err != nil {
			// pgx errors can echo the DSN; never print them.
			fmt.Fprintln(stderr, "binance-bars: invalid DSN")
			return ExitConfiguration
		}
		defer pool.Close()
	}
	q := binancebars.PoolQuerier{Pool: pool}

	perVenue := map[binancebars.Venue][]string{}
	for _, v := range venues {
		perVenue[v] = slices.Clone(symbols)
	}
	if opts.watchlist {
		if extra, err := binancebars.WatchlistSymbols(ctx, q); err != nil {
			logger.Warn("watchlist unreadable; continuing with the fixed symbols", "err", err)
		} else if spot, ok := perVenue[binancebars.Spot]; ok {
			for _, s := range extra {
				if binancebars.ValidSymbol(s) && !slices.Contains(spot, s) {
					spot = append(spot, s)
				}
			}
			perVenue[binancebars.Spot] = spot
		}
	}

	var sink binancebars.Sink
	var start func(context.Context, binancebars.Venue, string) (time.Time, bool, error)
	var dry *binancebars.DrySink
	switch opts.mode {
	case "dry":
		dry = &binancebars.DrySink{}
		sink = dry
	case "shadow":
		f, err := os.OpenFile(opts.out, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
		if err != nil {
			fmt.Fprintln(stderr, "binance-bars: cannot open -out:", err)
			return ExitConfiguration
		}
		defer f.Close()
		sink = binancebars.NewJSONLSink(f)
	case "write":
		if err := binancebars.CheckWriterRole(ctx, q); err != nil {
			fmt.Fprintln(stderr, err)
			return ExitConfiguration
		}
		ids := map[binancebars.Venue]map[string]int64{}
		for _, v := range venues {
			found, missing, err := binancebars.Instruments(ctx, q, v, perVenue[v])
			if err != nil {
				fmt.Fprintln(stderr, err)
				return 1
			}
			if len(missing) > 0 {
				logger.Warn("no crypto_instruments row; symbols skipped", "venue", v, "product", v.Product(), "symbols", missing)
			}
			kept := perVenue[v][:0]
			for _, s := range perVenue[v] {
				if _, ok := found[s]; ok {
					kept = append(kept, s)
				}
			}
			if len(kept) == 0 {
				delete(perVenue, v)
				continue
			}
			perVenue[v], ids[v] = kept, found
		}
		if len(perVenue) == 0 {
			fmt.Fprintln(stderr, "binance-bars: no watched symbol has a crypto_instruments row")
			return ExitConfiguration
		}
		sink = binancebars.NewPGSink(q, ids)
		start = func(ctx context.Context, v binancebars.Venue, s string) (time.Time, bool, error) {
			return binancebars.LastTime(ctx, q, ids[v][s])
		}
	}

	rest := map[binancebars.Venue]*binancebars.RESTClient{}
	for v := range perVenue {
		c, err := binancebars.NewRESTClient(v, v.RESTBase(), false)
		if err != nil {
			fmt.Fprintln(stderr, err)
			return ExitConfiguration
		}
		rest[v] = c
	}
	runner, err := binancebars.NewRunner(binancebars.Config{
		Symbols: perVenue, Sink: sink, REST: rest, Start: start,
		Backfill: opts.backfill, Sweep: opts.sweep, Logger: logger,
	})
	if err != nil {
		fmt.Fprintln(stderr, err)
		return ExitConfiguration
	}
	logger.Info("binance-bars starting", "mode", opts.mode, "symbols", perVenue, "once", opts.once)
	if opts.once {
		err = runner.RunOnce(ctx)
	} else {
		err = runner.Run(ctx)
	}
	stats := runner.Stats()
	summary, _ := json.Marshal(map[string]any{"mode": opts.mode, "stats": stats})
	fmt.Fprintln(stdout, string(summary))
	if err != nil {
		fmt.Fprintln(stderr, "binance-bars:", err)
		return 1
	}
	return 0
}

type compareReport struct {
	From   string                     `json:"from"`
	To     string                     `json:"to"`
	OK     bool                       `json:"ohlcv_equal"`
	Series []binancebars.SeriesReport `json:"series"`
}

func runCompare(args []string, stdout, stderr io.Writer, getenv func(string) string) int {
	flags := flag.NewFlagSet("binance-bars compare", flag.ContinueOnError)
	flags.SetOutput(stderr)
	shadow := flags.String("shadow", "", "fillwire shadow JSONL file")
	refFile := flags.String("ref", "", "reference rows as shadow JSONL (instead of the database)")
	dsnEnv := flags.String("dsn-env", "", "environment variable holding a read DSN for the reference rows")
	refSources := flags.String("ref-sources", "", "only reference rows with these comma-separated sources")
	day := flags.String("day", "", "UTC day YYYY-MM-DD")
	fromRaw := flags.String("from", "", "window start, RFC3339")
	toRaw := flags.String("to", "", "window end (exclusive), RFC3339")
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	if *shadow == "" || (*refFile == "") == (*dsnEnv == "") {
		fmt.Fprint(stderr, usage)
		return 2
	}
	from, to, err := window(*day, *fromRaw, *toRaw)
	if err != nil {
		fmt.Fprintln(stderr, "binance-bars:", err)
		return 2
	}
	fill, err := readShadowFile(*shadow)
	if err != nil {
		fmt.Fprintln(stderr, "binance-bars: shadow file:", err)
		return 1
	}
	type sk struct {
		v binancebars.Venue
		s string
	}
	var order []sk
	fillBy := map[sk][]binancebars.Bar{}
	for _, b := range fill {
		k := sk{b.Venue, b.Symbol}
		if _, ok := fillBy[k]; !ok {
			order = append(order, k)
		}
		fillBy[k] = append(fillBy[k], b)
	}
	slices.SortFunc(order, func(a, b sk) int { return strings.Compare(string(a.v)+a.s, string(b.v)+b.s) })
	refBy := map[sk][]binancebars.RefRow{}
	var sources []string
	if *refSources != "" {
		sources = strings.Split(*refSources, ",")
	}
	if *refFile != "" {
		ref, err := readShadowFile(*refFile)
		if err != nil {
			fmt.Fprintln(stderr, "binance-bars: reference file:", err)
			return 1
		}
		for _, b := range ref {
			if len(sources) == 0 || slices.Contains(sources, b.Source) {
				refBy[sk{b.Venue, b.Symbol}] = append(refBy[sk{b.Venue, b.Symbol}], binancebars.RefFromBar(b))
			}
		}
	} else {
		dsn := getenv(*dsnEnv)
		if dsn == "" {
			fmt.Fprintf(stderr, "binance-bars: %s is not set\n", *dsnEnv)
			return ExitConfiguration
		}
		ctx := context.Background()
		pool, err := pgxpool.New(ctx, dsn)
		if err != nil {
			fmt.Fprintln(stderr, "binance-bars: invalid DSN")
			return ExitConfiguration
		}
		defer pool.Close()
		q := binancebars.PoolQuerier{Pool: pool}
		for _, k := range order {
			ids, _, err := binancebars.Instruments(ctx, q, k.v, []string{k.s})
			if err != nil {
				fmt.Fprintln(stderr, err)
				return 1
			}
			id, ok := ids[k.s]
			if !ok {
				continue
			}
			rows, err := binancebars.RefRows(ctx, q, id, from, to, sources)
			if err != nil {
				fmt.Fprintln(stderr, "binance-bars: reference rows:", err)
				return 1
			}
			refBy[k] = rows
		}
	}
	rep := compareReport{From: from.Format(time.RFC3339), To: to.Format(time.RFC3339), OK: true}
	for _, k := range order {
		sr := binancebars.CompareSeries(k.v, k.s, fillBy[k], refBy[k], from, to)
		rep.OK = rep.OK && sr.OHLCVEqual
		rep.Series = append(rep.Series, sr)
	}
	enc := json.NewEncoder(stdout)
	enc.SetIndent("", "  ")
	if err := enc.Encode(rep); err != nil {
		return 1
	}
	if !rep.OK {
		return 1
	}
	return 0
}

func window(day, fromRaw, toRaw string) (time.Time, time.Time, error) {
	if day != "" {
		if fromRaw != "" || toRaw != "" {
			return time.Time{}, time.Time{}, errors.New("use -day or -from/-to, not both")
		}
		d, err := time.Parse(time.DateOnly, day)
		if err != nil {
			return time.Time{}, time.Time{}, errors.New("invalid -day")
		}
		return d, d.AddDate(0, 0, 1), nil
	}
	from, err1 := time.Parse(time.RFC3339, fromRaw)
	to, err2 := time.Parse(time.RFC3339, toRaw)
	if err1 != nil || err2 != nil || !from.Before(to) {
		return time.Time{}, time.Time{}, errors.New("need -day, or -from before -to in RFC3339")
	}
	return from.UTC(), to.UTC(), nil
}

func readShadowFile(path string) ([]binancebars.Bar, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	return binancebars.ReadShadow(f)
}
