// Package krcomparecmd is kr-minute-compare (hk 7492): fillwire's KR minute
// rows against the rows auto_trader's Python session-minutes collector wrote
// for the same days.
//
//	kr-minute-compare -from 2026-11-30 [-to 2026-11-30] [-symbols 005930,000660] \
//	    (-fillwire-jsonl SHADOW.jsonl | -fillwire-db) (-python-jsonl FILE | -python-db) \
//	    [-dsn-env NAME]
//
// The fillwire side is normally the market-tap -kr-writer shadow file: while
// both writers run against one table, ON CONFLICT DO NOTHING keeps only one
// row per minute, so the table alone cannot hold both versions of a minute.
// The Python side is normally the table, rows whose batch_id starts with
// session-minutes-kr-. Database reads run in one READ ONLY transaction.
//
// Exit 0 PASS, 3 BLOCK (a matched minute differs, or a session is one-sided),
// 4 INCONCLUSIVE (a side is empty or nothing matched), 1 read failure,
// 2 usage.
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
	"github.com/mgh3326/fillwire/internal/krcompare"
)

// Exit codes.
const (
	ExitPass         = 0
	ExitReadFailed   = 1
	ExitUsage        = 2
	ExitBlock        = 3
	ExitInconclusive = 4
)

// Batch prefixes of the two writers.
const (
	PythonBatchPrefix   = "session-minutes-kr-"
	FillwireBatchPrefix = "fillwire-"
)

const usage = "usage: kr-minute-compare -from YYYY-MM-DD [-to YYYY-MM-DD] [-symbols A,B] [-venues KRX,NTX] (-fillwire-jsonl FILE | -fillwire-db) (-python-jsonl FILE | -python-db) [-dsn-env NAME]\n"

const selectSQL = `SELECT time_utc, session_date_kst::text, symbol, venue, session_segment, source,
       open::text, high::text, low::text, close::text, volume::text, value::text, retrieved_at, batch_id
FROM research.kr_candles_1m
WHERE session_date_kst BETWEEN $1::date AND $2::date
  AND starts_with(batch_id, $3::text)
  AND (cardinality($4::text[]) = 0 OR symbol = ANY($4::text[]))
ORDER BY symbol, venue, time_utc`

type options struct {
	from, to      string
	symbols       string
	venues        string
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
	flags.BoolVar(&opts.fillwireDB, "fillwire-db", false, "fillwire rows: research.kr_candles_1m rows with a fillwire- batch")
	flags.StringVar(&opts.pythonJSONL, "python-jsonl", "", "Python rows exported as JSONL in the same shape")
	flags.BoolVar(&opts.pythonDB, "python-db", false, "Python rows: research.kr_candles_1m rows with a session-minutes-kr- batch")
	flags.StringVar(&opts.dsnEnv, "dsn-env", "", "environment variable holding the Postgres DSN for -*-db")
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
	symbols := map[string]bool{}
	var symbolList []string
	for _, symbol := range strings.Split(opts.symbols, ",") {
		if symbol = strings.TrimSpace(symbol); symbol != "" && !symbols[symbol] {
			symbols[symbol] = true
			symbolList = append(symbolList, symbol)
		}
	}

	venues := map[string]bool{}
	for _, venue := range strings.Split(opts.venues, ",") {
		switch venue = strings.TrimSpace(venue); venue {
		case "":
		case "KRX", "NTX":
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
		var err error
		conn, err = pgx.Connect(ctx, os.Getenv(opts.dsnEnv))
		if err != nil {
			fmt.Fprintln(stderr, "kr-minute-compare: database connection failed")
			return ExitReadFailed
		}
		defer conn.Close(context.WithoutCancel(ctx))
	}
	load := func(path string, fromDB bool, prefix string) ([]krcompare.Row, error) {
		if fromDB {
			rows, err := readDB(ctx, conn, opts.from, opts.to, prefix, symbolList)
			if err != nil {
				return nil, err
			}
			return krcompare.Filter(rows, opts.from, opts.to, symbols, venues), nil
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return nil, errors.New("kr-minute-compare: JSONL file unreadable")
		}
		rows, err := krcompare.DecodeJSONL(data)
		if err != nil {
			return nil, err
		}
		return krcompare.Filter(rows, opts.from, opts.to, symbols, venues), nil
	}
	fillwire, err := load(opts.fillwireJSONL, opts.fillwireDB, FillwireBatchPrefix)
	if err != nil {
		fmt.Fprintf(stderr, "kr-minute-compare: fillwire side: %v\n", err)
		return ExitReadFailed
	}
	python, err := load(opts.pythonJSONL, opts.pythonDB, PythonBatchPrefix)
	if err != nil {
		fmt.Fprintf(stderr, "kr-minute-compare: python side: %v\n", err)
		return ExitReadFailed
	}
	report := krcompare.Compare(fillwire, python)
	encoder := json.NewEncoder(stdout)
	encoder.SetIndent("", "  ")
	if err := encoder.Encode(report); err != nil {
		return ExitReadFailed
	}
	switch report.Verdict {
	case krcompare.Pass:
		return ExitPass
	case krcompare.Block:
		return ExitBlock
	default:
		return ExitInconclusive
	}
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
