package upbitminute

// Filling holes in the stored 1m candles (hk 9366). A minute is missing when
// public.crypto_candles_1m holds no row for it and no coverage receipt says it
// was searched. The fill only inserts: it never updates or deletes a row.

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/mgh3326/fillwire/internal/dbconn"
)

const (
	// backfillBatchPrefix starts the default batch id. The candle table has no
	// batch column, so the batch id is the inserted rows' source.
	backfillBatchPrefix = "upbit_rest_backfill_1m"
	// backfillSettle is how long a minute has been closed, by this host's
	// clock, before it can count as missing. Each REST page separately has to
	// prove from Upbit's clock that its window is closed.
	backfillSettle   = time.Minute
	backfillAttempts = 6
	// backfillMaxWait is the longest cooldown worth waiting out in the process.
	backfillMaxWait = 5 * time.Minute
)

const (
	storedMinutesSQL = `
SELECT time FROM public.crypto_candles_1m
WHERE instrument_id = $1 AND time >= $2 AND time < $3
ORDER BY time`
	storedCoverageSQL = `
SELECT covered_from, covered_until FROM public.upbit_minute_collection_coverage
WHERE market = $1 AND covered_until > $2 AND covered_from < $3`
)

var (
	batchID           = regexp.MustCompile(`^[A-Za-z0-9._:-]{1,128}$`)
	errUpbitBlocked   = errors.New("Upbit returned 418; wait before running again")
	errNoInstrument   = errors.New("no registered Upbit instrument")
	errBackfillFailed = errors.New("some markets failed")
)

type backfillOptions struct {
	// fill inserts; otherwise the gaps are only listed.
	fill    bool
	markets []string
	window  minuteWindow
	batch   string
}

func parseBackfill(command string, args []string, output io.Writer, now time.Time) (backfillOptions, error) {
	o := backfillOptions{fill: command == "fill"}
	fs := flag.NewFlagSet(command, flag.ContinueOnError)
	fs.SetOutput(output)
	symbols := fs.String("symbols", "", "comma-separated KRW markets, such as KRW-BTC,KRW-XRP")
	from := fs.String("from", "", "first UTC date, inclusive")
	to := fs.String("to", "", "last UTC date, inclusive")
	if o.fill {
		fs.StringVar(&o.batch, "batch-id", "", "stored as the source of inserted rows; must include backfill")
	}
	if err := fs.Parse(args); err != nil {
		return o, err
	}
	if fs.NArg() != 0 {
		return o, errors.New("use named flags")
	}
	for _, market := range strings.Split(*symbols, ",") {
		market = strings.TrimSpace(market)
		if !validMarket(market) {
			return o, errors.New("--symbols must list KRW markets, such as KRW-BTC,KRW-XRP")
		}
		o.markets = append(o.markets, market)
	}
	slices.Sort(o.markets)
	o.markets = slices.Compact(o.markets)
	first, a := time.Parse(time.DateOnly, *from)
	last, b := time.Parse(time.DateOnly, *to)
	if a != nil || b != nil || last.Before(first) {
		return o, errors.New("--from and --to must be an ordered UTC date range")
	}
	o.window = minuteWindow{first, last.AddDate(0, 0, 1)}
	if closed := now.UTC().Add(-backfillSettle).Truncate(time.Minute); o.window.until.After(closed) {
		o.window.until = closed
	}
	if !o.window.from.Before(o.window.until) {
		return o, errors.New("the range holds no closed minute yet")
	}
	if o.fill {
		if o.batch == "" {
			o.batch = backfillBatchPrefix + "-" + now.UTC().Format("20060102T150405Z")
		}
		if !strings.Contains(o.batch, "backfill") || !batchID.MatchString(o.batch) {
			return o, errors.New("--batch-id must include backfill and use only letters, digits and . _ : -")
		}
	}
	return o, nil
}

// RunBackfill is minute-backfill's gaps and fill commands against
// public.crypto_candles_1m. dsn must be an at_marketdata_writer login to fill;
// gaps only reads. client reaches Upbit's public host.
func RunBackfill(ctx context.Context, command string, args []string, dsn string, client *http.Client,
	stdout, stderr io.Writer, now time.Time,
) error {
	o, err := parseBackfill(command, args, stderr, now)
	if errors.Is(err, flag.ErrHelp) {
		return nil
	}
	if err != nil {
		return err
	}
	if dsn == "" {
		return errors.New("UPBIT_MINUTE_WRITER_DSN is required")
	}
	db, err := dbconn.OpenSQL(dsn, dbconn.AllowPlaintext)
	if err != nil {
		return err
	}
	defer db.Close()
	if o.fill {
		if err := dbconn.CheckInheritsRole(ctx, db, writerRole); err != nil {
			return err
		}
	}
	b := backfiller{db: db, public: &publicClient{base: restBase, http: client}, retryDelay: time.Second}
	return b.run(ctx, o, stdout, stderr)
}

type backfiller struct {
	db     *sql.DB
	public *publicClient
	// retryDelay grows with each failed attempt at a page.
	retryDelay time.Duration
}

type gapLine struct {
	Market  string    `json:"market"`
	From    time.Time `json:"from"`
	Until   time.Time `json:"until"`
	Minutes int       `json:"minutes"`
}

type fillLine struct {
	Market         string `json:"market"`
	BatchID        string `json:"batch_id"`
	Gaps           int    `json:"gaps"`
	MissingMinutes int    `json:"missing_minutes"`
	Requests       int    `json:"requests"`
	Inserted       int64  `json:"inserted"`
	// Receipts is false for a market the coverage table does not accept.
	Receipts      bool  `json:"coverage_receipts"`
	CoverageSpans int64 `json:"coverage_spans"`
	// UnprovenMinutes were requested, but the page did not show that it
	// reached them, so they got no receipt.
	UnprovenMinutes int    `json:"unproven_minutes"`
	Error           string `json:"error,omitempty"`
}

func spanMinutes(spans []minuteWindow) int {
	n := 0
	for _, span := range spans {
		n += int(span.until.Sub(span.from) / time.Minute)
	}
	return n
}

// run handles one market at a time. A failed market does not stop the rest,
// except when Upbit blocks this IP or the run is cancelled.
func (b backfiller) run(ctx context.Context, o backfillOptions, stdout, stderr io.Writer) error {
	out := json.NewEncoder(stdout)
	failed := false
	for _, market := range o.markets {
		id, gaps, err := b.findGaps(ctx, market, o.window)
		if o.fill {
			line := fillLine{Market: market, BatchID: o.batch, Gaps: len(gaps), MissingMinutes: spanMinutes(gaps),
				Receipts: slices.Contains(fixedMarkets, market)}
			if err == nil {
				err = b.fill(ctx, id, gaps, &line)
			}
			if err != nil {
				line.Error = err.Error()
			}
			if encodeErr := out.Encode(line); encodeErr != nil {
				return encodeErr
			}
		} else if err == nil {
			for _, gap := range gaps {
				if err := out.Encode(gapLine{market, gap.from, gap.until, spanMinutes([]minuteWindow{gap})}); err != nil {
					return err
				}
			}
			fmt.Fprintf(stderr, "%s: %d gaps, %d missing minutes in [%s, %s)\n", market, len(gaps), spanMinutes(gaps),
				o.window.from.Format(time.RFC3339), o.window.until.Format(time.RFC3339))
		}
		if err != nil {
			fmt.Fprintf(stderr, "%s: %v\n", market, err)
			if ctx.Err() != nil || errors.Is(err, errUpbitBlocked) {
				return err
			}
			failed = true
		}
	}
	if failed {
		return errBackfillFailed
	}
	return nil
}

// findGaps reads the instrument, the stored minutes and the receipts from one
// read-only snapshot, so a concurrent writer's commit is seen whole or not.
func (b backfiller) findGaps(ctx context.Context, market string, window minuteWindow) (int64, []minuteWindow, error) {
	ctx, stop := context.WithTimeout(ctx, 2*time.Minute)
	defer stop()
	tx, err := b.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return 0, nil, dbconn.OpError("start gap read", err)
	}
	defer tx.Rollback()
	var id int64
	err = tx.QueryRowContext(ctx, instrumentSQL, market).Scan(&id)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, nil, errNoInstrument
	}
	if err != nil {
		return 0, nil, dbconn.OpError("resolve Upbit instrument", err)
	}
	var present []minuteWindow
	read := func(op, query string, key any, scan func(*sql.Rows) (minuteWindow, error)) error {
		rows, err := tx.QueryContext(ctx, query, key, window.from, window.until)
		if err != nil {
			return dbconn.OpError(op, err)
		}
		defer rows.Close()
		for rows.Next() {
			span, err := scan(rows)
			if err != nil {
				return dbconn.OpError(op, err)
			}
			present = append(present, span)
		}
		if err := rows.Err(); err != nil {
			return dbconn.OpError(op, err)
		}
		return nil
	}
	err = read("read stored minutes", storedMinutesSQL, id, func(rows *sql.Rows) (minuteWindow, error) {
		var at time.Time
		err := rows.Scan(&at)
		return minuteWindow{at.UTC(), at.UTC().Add(time.Minute)}, err
	})
	if err != nil {
		return 0, nil, err
	}
	err = read("read minute coverage", storedCoverageSQL, market, func(rows *sql.Rows) (minuteWindow, error) {
		var span minuteWindow
		err := rows.Scan(&span.from, &span.until)
		return minuteWindow{span.from.UTC(), span.until.UTC()}, err
	})
	if err != nil {
		return 0, nil, err
	}
	return id, missingSpans(window, present), nil
}

// missingSpans returns the parts of window that no present span holds.
func missingSpans(window minuteWindow, present []minuteWindow) []minuteWindow {
	slices.SortFunc(present, func(a, b minuteWindow) int { return a.from.Compare(b.from) })
	var gaps []minuteWindow
	cursor := window.from
	for _, span := range present {
		if !span.from.Before(window.until) {
			break
		}
		if span.from.After(cursor) {
			gaps = append(gaps, minuteWindow{cursor, span.from})
		}
		if span.until.After(cursor) {
			cursor = span.until
		}
	}
	if cursor.Before(window.until) {
		gaps = append(gaps, minuteWindow{cursor, window.until})
	}
	return gaps
}

// backfillRequest is one REST page and the missing spans it answers.
type backfillRequest struct {
	window minuteWindow
	gaps   []minuteWindow
}

// planRequests packs the gaps, oldest first, into windows of at most pageSize
// minutes, so that close gaps share a request.
func planRequests(gaps []minuteWindow) []backfillRequest {
	var out []backfillRequest
	for _, gap := range gaps {
		for gap.from.Before(gap.until) {
			last := len(out) - 1
			if last < 0 || !gap.from.Before(out[last].window.from.Add(pageSize*time.Minute)) {
				out = append(out, backfillRequest{window: minuteWindow{gap.from, gap.from}})
				last++
			}
			part := gap
			if limit := out[last].window.from.Add(pageSize * time.Minute); part.until.After(limit) {
				part.until = limit
			}
			out[last].window.until = part.until
			out[last].gaps = append(out[last].gaps, part)
			gap.from = part.until
		}
	}
	return out
}

func (b backfiller) fill(ctx context.Context, id int64, gaps []minuteWindow, line *fillLine) error {
	for _, request := range planRequests(gaps) {
		rows, reached, err := b.page(ctx, line.Market, request.window)
		line.Requests++
		if err != nil {
			return err
		}
		var bars []Bar
		for _, gap := range request.gaps {
			for at := gap.from; at.Before(gap.until); at = at.Add(time.Minute) {
				if bar, ok := rows[at]; ok {
					bar.Source = line.BatchID
					bars = append(bars, bar)
				}
			}
		}
		// A receipt cannot be taken back, so an unproven page records none.
		var spans []minuteWindow
		if !reached {
			line.UnprovenMinutes += spanMinutes(request.gaps) - len(bars)
		} else if line.Receipts {
			spans = request.gaps
		}
		inserted, recorded, err := b.write(ctx, line.Market, id, bars, spans)
		if err != nil {
			return err
		}
		line.Inserted += inserted
		line.CoverageSpans += recorded
	}
	return nil
}

// page reads one candle window, waiting out rate limits and retrying other
// failures a bounded number of times.
func (b backfiller) page(ctx context.Context, market string, window minuteWindow) (map[time.Time]Bar, bool, error) {
	for attempt := 1; ; attempt++ {
		// The client refuses, rather than sleeps through, a long cooldown.
		if wait := time.Until(b.public.next); wait > backfillMaxWait {
			return nil, false, errors.New("Upbit asked for a long cooldown; run again later")
		} else if wait > 0 {
			select {
			case <-ctx.Done():
				return nil, false, ctx.Err()
			case <-time.After(wait):
			}
		}
		rows, reached, err := b.public.candlePage(ctx, market, window.from, window.until)
		if err == nil {
			return rows, reached, nil
		}
		var status *statusError
		if errors.As(err, &status) && status.status == http.StatusTeapot {
			return nil, false, errUpbitBlocked
		}
		if attempt >= backfillAttempts || ctx.Err() != nil {
			return nil, false, err
		}
		if until := time.Now().Add(time.Duration(attempt) * b.retryDelay); until.After(b.public.next) {
			b.public.next = until
		}
	}
}

// write commits one page's candles and receipts together. Unlike the live
// writer it keeps neither when the receipts are refused: the minutes stay
// missing and the next run records both.
func (b backfiller) write(ctx context.Context, market string, id int64, bars []Bar, spans []minuteWindow) (int64, int64, error) {
	if len(bars) == 0 && len(spans) == 0 {
		return 0, 0, nil
	}
	// Old chunks are compressed, so allow more than the live write's deadline.
	ctx, stop := context.WithTimeout(ctx, 30*time.Second)
	defer stop()
	tx, err := b.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, 0, dbconn.OpError("start backfill write", err)
	}
	defer tx.Rollback()
	exec := func(op, query string, args []any) (int64, error) {
		result, err := tx.ExecContext(ctx, query, args...)
		if err != nil {
			return 0, dbconn.OpError(op, err)
		}
		n, err := result.RowsAffected()
		if err != nil {
			return 0, dbconn.OpError(op, err)
		}
		return n, nil
	}
	var inserted, recorded int64
	if len(bars) > 0 {
		query, args := insertCandles(id, bars)
		if inserted, err = exec("insert backfilled candles", query, args); err != nil {
			return 0, 0, err
		}
	}
	if len(spans) > 0 {
		query, args := insertSpans(market, spans)
		if recorded, err = exec("insert backfill coverage", query, args); err != nil {
			return 0, 0, err
		}
	}
	if err := tx.Commit(); err != nil {
		return 0, 0, dbconn.OpError("commit backfill", err)
	}
	return inserted, recorded, nil
}
