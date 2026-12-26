// Package krcomparecmd is kr-minute-compare (hk 7492): a quality report of
// fillwire's KR minute rows (decision/2026-11-30/at-market-data-to-fillwire
// §9): coverage of the expected labelled minutes (-calendar), receipt latency
// after close, accuracy against a KIS REST-confirmed reference, and gap
// recovery. The reference ("python" side) is auto_trader's collector rows by
// default, or fillwire's own REST rows (-python-batch-prefix
// fillwire-minutes-kr-) when the subject is the websocket writer
// (-fillwire-batch-prefix fillwire-ws-kr-). A difference from the reference
// is reported, not a failure.
//
//	kr-minute-compare -from 2026-11-30 [-to 2026-11-30] [-symbols 005930,000660] \
//	    (-fillwire-jsonl SHADOW.jsonl | -fillwire-db) (-python-jsonl FILE | -python-db) \
//	    [-dsn-env NAME]
//
// The fillwire side is normally the market-tap -kr-writer shadow file: while
// both writers run against one table, only one first receipt per minute is
// kept, so the table alone cannot hold both versions of a minute.
// The Python side is normally the table, rows whose batch_id starts with
// session-minutes-kr-. Database reads run in one READ ONLY transaction.
//
// Exit 0 REPORTED, 4 INCONCLUSIVE (no subject rows, or neither an overlap
// with the reference nor a calendar), 1 read failure, 2 usage.
package krcomparecmd

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/mgh3326/fillwire/internal/dbconn"
	"github.com/mgh3326/fillwire/internal/exitcode"
	"github.com/mgh3326/fillwire/internal/jsonl"
	"github.com/mgh3326/fillwire/internal/krcompare"
	"github.com/mgh3326/fillwire/internal/marketminute"
)

// Exit codes.
const (
	ExitReported     = exitcode.OK
	ExitReadFailed   = exitcode.Failure
	ExitUsage        = exitcode.Usage
	ExitInconclusive = exitcode.Inconclusive
)

// Default batch prefixes: the Python collector as reference, every fillwire
// writer as subject.
const (
	PythonBatchPrefix   = "session-minutes-kr-"
	FillwireBatchPrefix = "fillwire-"
)

const usage = "usage: kr-minute-compare -from YYYY-MM-DD [-to YYYY-MM-DD] [-symbols A,B] [-venues KRX,NTX] [-calendar FILE] [-late-after DURATION] [-fillwire-batch-prefix P] [-python-batch-prefix P] (-fillwire-jsonl FILE | -fillwire-db) (-python-jsonl FILE | -python-db) [-dsn-env NAME]\n"

// selectSQL reads the public base table, not its _evidence view: the writer
// role can SELECT only the former. Rows without a receipt (cache and legacy
// rows) have NULL metadata and are not read.
const selectSQL = `SELECT time, session_date_kst::text, symbol, venue, session_segment, source,
       open::text, high::text, low::text, close::text, volume::text, value::text, retrieved_at, batch_id
FROM public.kr_candles_1m
WHERE session_date_kst BETWEEN $1::date AND $2::date
  AND retrieved_at IS NOT NULL
  AND starts_with(batch_id, $3::text)
  AND (cardinality($4::text[]) = 0 OR symbol = ANY($4::text[]))
ORDER BY symbol, venue, time`

type options struct {
	from, to      string
	symbols       string
	venues        string
	calendar      string
	lateAfter     time.Duration
	fwPrefix      string
	pyPrefix      string
	fillwireJSONL string
	fillwireDB    bool
	pythonJSONL   string
	pythonDB      bool
	dsnEnv        string
}

// Run is the command body.
func Run(args []string, stdout, stderr io.Writer) int {
	opts := options{}
	flags := flag.NewFlagSet("kr-minute-compare", flag.ContinueOnError)
	flags.SetOutput(stderr)
	flags.StringVar(&opts.from, "from", "", "first KST session date (YYYY-MM-DD)")
	flags.StringVar(&opts.to, "to", "", "last KST session date (default -from)")
	flags.StringVar(&opts.symbols, "symbols", "", "comma-separated KR symbols (default all)")
	flags.StringVar(&opts.venues, "venues", "", "comma-separated venues, KRX and/or NTX (default both); use KRX when the fillwire run had no nxt_eligible source")
	flags.StringVar(&opts.fillwireJSONL, "fillwire-jsonl", "", "fillwire rows: the -kr-writer shadow JSONL")
	flags.BoolVar(&opts.fillwireDB, "fillwire-db", false, "fillwire rows: public.kr_candles_1m rows with a fillwire- batch")
	flags.StringVar(&opts.pythonJSONL, "python-jsonl", "", "Python rows exported as JSONL in the same shape")
	flags.BoolVar(&opts.pythonDB, "python-db", false, "Python rows: public.kr_candles_1m rows with a session-minutes-kr- batch")
	flags.StringVar(&opts.dsnEnv, "dsn-env", "", "environment variable holding the Postgres DSN for -*-db")
	flags.StringVar(&opts.calendar, "calendar", "", "market-tap calendar JSON: report coverage of the expected labelled minutes")
	flags.DurationVar(&opts.lateAfter, "late-after", krcompare.DefaultLateAfter, "post-close latency past which a first receipt counts as a recovered gap")
	flags.StringVar(&opts.fwPrefix, "fillwire-batch-prefix", FillwireBatchPrefix, "subject rows: batch_id prefix (DB and JSONL), e.g. fillwire-ws-kr- for websocket bars")
	flags.StringVar(&opts.pyPrefix, "python-batch-prefix", PythonBatchPrefix, "reference rows: batch_id prefix (DB and JSONL), e.g. fillwire-minutes-kr- for fillwire REST rows")
	if err := flags.Parse(args); err != nil {
		fmt.Fprint(stderr, usage)
		return ExitUsage
	}
	if opts.to == "" {
		opts.to = opts.from
	}
	if !validDate(opts.from) || !validDate(opts.to) || opts.to < opts.from ||
		(opts.fillwireJSONL == "") == !opts.fillwireDB || (opts.pythonJSONL == "") == !opts.pythonDB {
		fmt.Fprint(stderr, usage)
		return ExitUsage
	}
	if (opts.fillwireDB || opts.pythonDB) && (opts.dsnEnv == "" || os.Getenv(opts.dsnEnv) == "") {
		fmt.Fprintln(stderr, "kr-minute-compare: a -*-db side needs -dsn-env naming a set variable")
		return ExitUsage
	}
	if opts.lateAfter <= 0 || opts.fwPrefix == "" || opts.pyPrefix == "" {
		fmt.Fprint(stderr, usage)
		return ExitUsage
	}
	compareOptions := krcompare.Options{LateAfter: opts.lateAfter, From: opts.from, To: opts.to}
	if opts.calendar != "" {
		data, err := os.ReadFile(opts.calendar)
		if err != nil {
			fmt.Fprintln(stderr, "kr-minute-compare: calendar unreadable")
			return ExitUsage
		}
		calendar, err := marketminute.LoadCalendar(data)
		if err != nil {
			fmt.Fprintf(stderr, "kr-minute-compare: %v\n", err)
			return ExitUsage
		}
		compareOptions.Calendar = calendar
	}
	symbols := map[string]bool{}
	var symbolList []string
	for _, symbol := range strings.Split(opts.symbols, ",") {
		if symbol = strings.TrimSpace(symbol); symbol != "" && !symbols[symbol] {
			symbols[symbol] = true
			symbolList = append(symbolList, symbol)
		}
	}
	compareOptions.Symbols = symbolList

	venues := map[string]bool{}
	for _, venue := range strings.Split(opts.venues, ",") {
		switch venue = strings.TrimSpace(venue); venue {
		case "":
		case "KRX", "NTX":
			if !venues[venue] {
				compareOptions.Venues = append(compareOptions.Venues, venue)
			}
			venues[venue] = true
		default:
			fmt.Fprint(stderr, usage)
			return ExitUsage
		}
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	var conn *pgx.Conn
	if opts.fillwireDB || opts.pythonDB {
		config, err := dbconn.ParseConn(os.Getenv(opts.dsnEnv), dbconn.AllowPlaintext)
		if err == nil {
			conn, err = pgx.ConnectConfig(ctx, config)
		}
		if err != nil {
			fmt.Fprintln(stderr, "kr-minute-compare: database connection failed")
			return ExitReadFailed
		}
		defer conn.Close(context.WithoutCancel(ctx))
	}
	load := func(path string, fromDB bool, prefix string) ([]krcompare.Row, int, error) {
		if fromDB {
			rows, err := readDB(ctx, conn, opts.from, opts.to, prefix, symbolList)
			if err != nil {
				return nil, 0, err
			}
			return krcompare.Filter(rows, opts.from, opts.to, symbols, venues), 0, nil
		}
		file, err := os.Open(path)
		if err != nil {
			return nil, 0, errors.New("kr-minute-compare: JSONL file unreadable")
		}
		defer file.Close()
		reader, err := jsonl.Snapshot(file)
		if err != nil {
			return nil, 0, errors.New("kr-minute-compare: JSONL file unreadable")
		}
		rows, tail, err := krcompare.ReadRows(reader)
		if err != nil {
			return nil, 0, err
		}
		return krcompare.FilterBatch(krcompare.Filter(rows, opts.from, opts.to, symbols, venues), prefix), tail, nil
	}
	fillwire, fillwireTail, err := load(opts.fillwireJSONL, opts.fillwireDB, opts.fwPrefix)
	if err != nil {
		fmt.Fprintf(stderr, "kr-minute-compare: fillwire side: %v\n", err)
		return ExitReadFailed
	}
	python, pythonTail, err := load(opts.pythonJSONL, opts.pythonDB, opts.pyPrefix)
	if err != nil {
		fmt.Fprintf(stderr, "kr-minute-compare: python side: %v\n", err)
		return ExitReadFailed
	}
	report := krcompare.Compare(fillwire, python, compareOptions)
	report.TruncatedTail = fillwireTail + pythonTail
	encoder := json.NewEncoder(stdout)
	encoder.SetIndent("", "  ")
	if err := encoder.Encode(report); err != nil {
		return ExitReadFailed
	}
	if report.Verdict == krcompare.Reported {
		return ExitReported
	}
	return ExitInconclusive
}

func validDate(raw string) bool {
	_, err := time.Parse("2006-01-02", raw)
	return err == nil
}

// readDB reads one writer's rows in a READ ONLY transaction. Errors carry no
// driver text (it can echo parameters).
func readDB(ctx context.Context, conn *pgx.Conn, from, to, prefix string, symbols []string) ([]krcompare.Row, error) {
	tx, err := conn.BeginTx(ctx, pgx.TxOptions{AccessMode: pgx.ReadOnly})
	if err != nil {
		return nil, errors.New("read-only transaction refused")
	}
	defer tx.Rollback(context.WithoutCancel(ctx))
	if symbols == nil {
		symbols = []string{}
	}
	rows, err := tx.Query(ctx, selectSQL, from, to, prefix, symbols)
	if err != nil {
		return nil, errors.New("select failed")
	}
	out, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (krcompare.Row, error) {
		var r krcompare.Row
		err := row.Scan(&r.TimeUTC, &r.SessionDateKST, &r.Symbol, &r.Venue, &r.SessionSegment, &r.Source,
			&r.Open, &r.High, &r.Low, &r.Close, &r.Volume, &r.Value, &r.RetrievedAt, &r.BatchID)
		return r, err
	})
	if err != nil {
		return nil, errors.New("row read failed")
	}
	return out, nil
}
