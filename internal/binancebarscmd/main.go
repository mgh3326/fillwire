// Package binancebarscmd is the binance-bars command (hk 7494): closed
// Binance 1-minute bars for spot and USD-M futures from the public kline_1m
// websockets, written to auto_trader's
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
	retry     time.Duration
	drain     time.Duration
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
	flags.DurationVar(&opts.retry, "retry", 30*time.Second, "how often bars whose write failed are written again")
	flags.DurationVar(&opts.drain, "drain-timeout", 8*time.Second, "deadline of the final write at shutdown; with 1s for connection teardown it must stay below the supervisor's stop grace")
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
	if opts.retry < 5*time.Second || opts.drain < time.Second {
		fmt.Fprintln(stderr, "binance-bars: -retry must be at least 5s and -drain-timeout at least 1s")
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
		defer closeBounded(pool.Close, poolCloseWait)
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
	var skipped map[string][]string // venue -> symbols without an instrument row
	var dry *binancebars.DrySink
	switch opts.mode {
	case "dry":
		dry = &binancebars.DrySink{}
		sink = dry
	case "shadow":
		f, err := os.OpenFile(opts.out, os.O_CREATE|os.O_APPEND|os.O_RDWR, 0o644)
		if err != nil {
			fmt.Fprintln(stderr, "binance-bars: cannot open -out:", err)
			return ExitConfiguration
		}
		defer f.Close()
		// One writer per file: tail repair and appends from a second
		// process could otherwise truncate rows the first one wrote. The
		// lock is held until the file closes.
		if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
			fmt.Fprintln(stderr, "binance-bars: -out is in use by another writer")
			return ExitConfiguration
		}
		// Only a file this writer produced may be repaired and appended
		// to; any other existing file is refused untouched.
		if err := binancebars.CheckShadowOwned(f); err != nil {
			fmt.Fprintln(stderr, "binance-bars: refusing -out:", err)
			return ExitConfiguration
		}
		// A crash or full disk can leave a torn last line; cut it so new
		// rows start at a record boundary.
		if cut, err := binancebars.RepairShadowTail(f); err != nil {
			fmt.Fprintln(stderr, "binance-bars: cannot repair -out tail:", err)
			return 1
		} else if cut > 0 {
			logger.Warn("shadow file had a torn last record; truncated", "bytes", cut)
		}
		sink = binancebars.NewJSONLSink(f)
	case "write":
		if err := binancebars.CheckWriterRole(ctx, q); err != nil {
			fmt.Fprintln(stderr, err)
			return ExitConfiguration
		}
		ids := map[binancebars.Venue]map[string]int64{}
		skipped = map[string][]string{}
		for _, v := range venues {
			found, missing, err := binancebars.Instruments(ctx, q, v, perVenue[v])
			if err != nil {
				fmt.Fprintln(stderr, err)
				return 1
			}
			if len(missing) > 0 {
				// Instruments are read once at startup: seeding them later
				// needs a restart to cover these symbols.
				logger.Warn("no crypto_instruments row; symbols skipped until restart", "venue", v, "product", v.Product(), "symbols", missing)
				skipped[string(v)] = missing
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
	}

	runner, err := binancebars.NewRunner(binancebars.Config{
		Symbols: perVenue, Sink: sink, Retry: opts.retry, DrainTimeout: opts.drain, Logger: logger,
	})
	if err != nil {
		fmt.Fprintln(stderr, err)
		return ExitConfiguration
	}
	logger.Info("binance-bars starting", "mode", opts.mode, "symbols", perVenue)
	err = runner.Run(ctx)
	stats := runner.Stats()
	summary, _ := json.Marshal(map[string]any{"mode": opts.mode, "stats": stats, "skipped_symbols": skipped})
	fmt.Fprintln(stdout, string(summary))
	if err != nil {
		fmt.Fprintln(stderr, "binance-bars:", err)
		return 1
	}
	return 0
}

type compareReport struct {
	From string `json:"from"`
	To   string `json:"to"`
	OK   bool   `json:"ohlcv_equal"`
	// MissingRequired lists expected (-venues x -symbols) series with no
	// minute on both sides; any makes the run fail.
	MissingRequired []string `json:"missing_required_series"`
	// Compared counts series with at least one minute on both sides.
	Compared     int                        `json:"compared_series"`
	Inconclusive bool                       `json:"inconclusive"`
	Series       []binancebars.SeriesReport `json:"series"`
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
	venuesRaw := flags.String("venues", "spot,usdm_futures", "venues of the expected watch set, always reported")
	symbolsRaw := flags.String("symbols", strings.Join(binancebars.DefaultSymbols, ","), "symbols of the expected watch set, always reported")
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
	watchVenues, err := parseVenues(*venuesRaw)
	if err != nil {
		fmt.Fprintln(stderr, "binance-bars:", err)
		return 2
	}
	watchSymbols, err := parseSymbols(*symbolsRaw)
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
	// The report covers the union of the expected watch set, the shadow
	// file's series and (for a file reference) the reference's series, so
	// a series missing from the shadow file is reported, not dropped.
	var order []sk
	add := func(k sk) {
		if !slices.Contains(order, k) {
			order = append(order, k)
		}
	}
	for _, v := range watchVenues {
		for _, s := range watchSymbols {
			add(sk{v, s})
		}
	}
	fillBy := map[sk][]binancebars.Bar{}
	for _, b := range fill {
		if b.OpenTime.Before(from) || !b.OpenTime.Before(to) {
			continue // series are discovered only from rows in the window
		}
		k := sk{b.Venue, b.Symbol}
		add(k)
		fillBy[k] = append(fillBy[k], b)
	}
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
			if (len(sources) == 0 || slices.Contains(sources, b.Source)) && !b.OpenTime.Before(from) && b.OpenTime.Before(to) {
				add(sk{b.Venue, b.Symbol})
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
		slices.SortFunc(order, func(a, b sk) int { return strings.Compare(string(a.v)+a.s, string(b.v)+b.s) })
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
	slices.SortFunc(order, func(a, b sk) int { return strings.Compare(string(a.v)+a.s, string(b.v)+b.s) })
	rep := compareReport{From: from.Format(time.RFC3339Nano), To: to.Format(time.RFC3339Nano), OK: true}
	for _, k := range order {
		sr := binancebars.CompareSeries(k.v, k.s, fillBy[k], refBy[k], from, to)
		rep.OK = rep.OK && sr.OHLCVEqual
		if !sr.Inconclusive {
			rep.Compared++
		} else if slices.Contains(watchVenues, k.v) && slices.Contains(watchSymbols, k.s) {
			rep.MissingRequired = append(rep.MissingRequired, string(k.v)+" "+k.s)
		}
		rep.Series = append(rep.Series, sr)
	}
	// With no minute present on both sides the run proves nothing.
	rep.Inconclusive = rep.Compared == 0
	// Every expected series must be compared: one matching venue cannot
	// stand in for another that has no reference or no capture.
	rep.OK = rep.OK && !rep.Inconclusive && len(rep.MissingRequired) == 0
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

// poolCloseWait bounds the wait for database connection teardown at exit.
// Cancelling a stuck INSERT makes pgx close the connection and send a
// CancelRequest that can take up to 15 s on a silent network; the process
// must still report its status before the supervisor's stop grace ends, so
// the whole shutdown is -drain-timeout plus this wait.
const poolCloseWait = time.Second

// closeBounded runs fn and waits for it at most wait. It reports whether
// fn finished; one still running is abandoned and ends with the process.
func closeBounded(fn func(), wait time.Duration) bool {
	done := make(chan struct{})
	go func() {
		fn()
		close(done)
	}()
	timer := time.NewTimer(wait)
	defer timer.Stop()
	select {
	case <-done:
		return true
	case <-timer.C:
		return false
	}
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
