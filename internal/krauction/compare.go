package krauction

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"sort"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/mgh3326/fillwire/internal/exitcode"
	"github.com/mgh3326/fillwire/internal/krcandles"
	"github.com/mgh3326/fillwire/internal/kst"
	"github.com/mgh3326/fillwire/internal/marketminute"
)

// Compare exit codes, as kr-minute-compare.
const (
	ExitReported     = exitcode.OK
	ExitReadFailed   = exitcode.Failure
	ExitUsage        = exitcode.Usage
	ExitInconclusive = exitcode.Inconclusive
)

const compareUsage = "usage: fillwire kr-auction-compare -from YYYY-MM-DD [-to YYYY-MM-DD] [-calendar FILE] [-shadow FILE] [-db -dsn-env NAME [-role ROLE]]\n"

// WindowReport summarises one (session_date, phase, venue) group.
type WindowReport struct {
	SessionDate string `json:"session_date"`
	Phase       Phase  `json:"phase"`
	Venue       string `json:"venue"`
	Rows        int    `json:"rows"`
	Symbols     int    `json:"symbols"`
	// FirstReceived and LastReceived bound the group's receipts.
	FirstReceived time.Time `json:"first_received"`
	LastReceived  time.Time `json:"last_received"`
	// LastBeforeEnd counts symbols with a row the auto_trader reader would
	// pick as last_before_end (KRX H0STANC0, received inside the window);
	// MaxGapSeconds is the largest window end minus that row's receipt.
	LastBeforeEnd int     `json:"last_before_end,omitempty"`
	MaxGapSeconds float64 `json:"max_gap_seconds,omitempty"`
	// NullReasons counts field_reasons per column and reason.
	NullReasons map[string]map[string]int `json:"null_reasons"`
}

// SourceReport is the quality view of one source.
type SourceReport struct {
	Rows int `json:"rows"`
	// Duplicates counts shadow lines whose key was already seen (a replay
	// the table would have ignored).
	Duplicates int `json:"duplicates"`
	// MalformedLines counts shadow lines that are not a valid row (a line
	// torn by a failed write); they are skipped, not fatal.
	MalformedLines int            `json:"malformed_lines,omitempty"`
	Windows        []WindowReport `json:"windows"`
}

// DiffReport compares two sources key by key. Receipt time and batch differ
// between two collectors by design; only the provider values are compared.
type DiffReport struct {
	Matched       int      `json:"matched"`
	OnlyShadow    int      `json:"only_shadow"`
	OnlyDB        int      `json:"only_db"`
	ValueMismatch int      `json:"value_mismatch"`
	Examples      []string `json:"examples,omitempty"`
	// ReceiptDeltaMaxMS is the largest |shadow - db| first_received_at.
	ReceiptDeltaMaxMS float64 `json:"receipt_delta_max_ms"`
}

// CompareReport is the tool's JSON output.
type CompareReport struct {
	Verdict string                  `json:"verdict"`
	From    string                  `json:"from"`
	To      string                  `json:"to"`
	Sources map[string]SourceReport `json:"sources"`
	Diff    *DiffReport             `json:"diff,omitempty"`
	Reasons []string                `json:"reasons,omitempty"`
}

// RunCompare is kr-auction-compare: a quality report of the auction rows of a
// shadow file and/or the table, and a key-by-key comparison when both are
// given. A difference is reported, never a failure. Exit 0 REPORTED,
// 4 INCONCLUSIVE (no rows), 1 read failure, 2 usage.
func RunCompare(args []string, stdout, stderr io.Writer) int {
	flags := flag.NewFlagSet("kr-auction-compare", flag.ContinueOnError)
	flags.SetOutput(stderr)
	from := flags.String("from", "", "first session date (YYYY-MM-DD)")
	to := flags.String("to", "", "last session date (default -from)")
	shadow := flags.String("shadow", "", "auction shadow JSONL file")
	useDB := flags.Bool("db", false, "read public.kr_auction_observations")
	dsnEnv := flags.String("dsn-env", "", "environment variable holding the DSN (with -db)")
	role := flags.String("role", krcandles.DefaultRole, "role every connection runs as (with -db)")
	calendarPath := flags.String("calendar", "", "exchange calendar JSON (market-tap format) for the dated auction windows; without it the fixed 09:00/15:30 bounds are used")
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return ExitReported
		}
		return ExitUsage
	}
	if *to == "" {
		*to = *from
	}
	first, err1 := time.Parse("2006-01-02", *from)
	last, err2 := time.Parse("2006-01-02", *to)
	if err1 != nil || err2 != nil || last.Before(first) || flags.NArg() != 0 ||
		(*shadow == "" && !*useDB) || (*useDB != (*dsnEnv != "")) {
		fmt.Fprint(stderr, compareUsage)
		return ExitUsage
	}
	inRange := func(date string) bool { return *from <= date && date <= *to }
	report := CompareReport{From: *from, To: *to, Sources: map[string]SourceReport{}}
	var calendar *marketminute.Calendar
	if *calendarPath != "" {
		data, err := os.ReadFile(*calendarPath)
		if err != nil {
			fmt.Fprintln(stderr, "kr-auction-compare: calendar unreadable")
			return ExitReadFailed
		}
		if calendar, err = marketminute.LoadCalendar(data); err != nil {
			fmt.Fprintln(stderr, "kr-auction-compare:", err)
			return ExitUsage
		}
	} else {
		report.Reasons = append(report.Reasons, "no -calendar: last_before_end uses fixed 09:00/15:30 bounds")
	}
	var shadowRows, dbRows []Row
	if *shadow != "" {
		rows, malformed, err := readShadow(*shadow, inRange)
		if err != nil {
			fmt.Fprintln(stderr, "kr-auction-compare:", err)
			return ExitReadFailed
		}
		shadowRows = rows
		summary := summarise(rows, calendar)
		summary.MalformedLines = malformed
		report.Sources["shadow"] = summary
	}
	if *useDB {
		dsn := os.Getenv(*dsnEnv)
		if dsn == "" {
			fmt.Fprintf(stderr, "kr-auction-compare: environment variable %s is unset\n", *dsnEnv)
			return ExitUsage
		}
		rows, err := readTable(context.Background(), dsn, *role, *from, *to)
		if err != nil {
			fmt.Fprintln(stderr, "kr-auction-compare:", err)
			return ExitReadFailed
		}
		dbRows = rows
		report.Sources["db"] = summarise(rows, calendar)
	}
	if *shadow != "" && *useDB {
		diff := compareRows(shadowRows, dbRows)
		report.Diff = &diff
	}
	report.Verdict = "REPORTED"
	if len(shadowRows)+len(dbRows) == 0 {
		report.Verdict = "INCONCLUSIVE"
		report.Reasons = append(report.Reasons, "no rows in range")
	}
	for name, source := range report.Sources {
		if source.Rows == 0 {
			report.Reasons = append(report.Reasons, name+": no rows")
		}
		if source.MalformedLines > 0 {
			report.Reasons = append(report.Reasons, fmt.Sprintf("%s: %d malformed lines skipped", name, source.MalformedLines))
		}
		if source.Duplicates > 0 {
			report.Reasons = append(report.Reasons, fmt.Sprintf("%s: %d replayed keys", name, source.Duplicates))
		}
	}
	if report.Diff != nil && (report.Diff.OnlyShadow+report.Diff.OnlyDB+report.Diff.ValueMismatch) > 0 {
		report.Reasons = append(report.Reasons, "shadow and table differ")
	}
	sort.Strings(report.Reasons)
	encoder := json.NewEncoder(stdout)
	encoder.SetIndent("", "  ")
	if err := encoder.Encode(report); err != nil {
		return ExitReadFailed
	}
	if report.Verdict == "INCONCLUSIVE" {
		return ExitInconclusive
	}
	return ExitReported
}

// readShadow reads the in-range rows. A line that is not a valid row (a
// partial line a failed write left) is counted and skipped.
func readShadow(path string, inRange func(string) bool) ([]Row, int, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, 0, errors.New("shadow file unreadable")
	}
	defer file.Close()
	scanner := bufio.NewScanner(file)
	scanner.Buffer(make([]byte, 1<<20), 1<<20)
	var rows []Row
	malformed := 0
	for scanner.Scan() {
		if strings.TrimSpace(scanner.Text()) == "" {
			continue
		}
		var row Row
		if json.Unmarshal(scanner.Bytes(), &row) != nil || ValidateRow(row) != nil {
			malformed++
			continue
		}
		if inRange(row.SessionDate) {
			rows = append(rows, row)
		}
	}
	if err := scanner.Err(); err != nil {
		return nil, 0, errors.New("shadow file unreadable")
	}
	return rows, malformed, nil
}

const selectSQL = `SELECT symbol, session_date::text, phase, venue, source, tr_id, frame_sha256,
       provider_time_raw, provider_time_utc, first_received_at,
       expected_price::text, expected_qty::text, expected_change_pct::text,
       best_bid_price::text, best_bid_qty::text, best_ask_price::text, best_ask_qty::text,
       batch_id, field_reasons::text
FROM public.kr_auction_observations
WHERE session_date BETWEEN $1::date AND $2::date
ORDER BY first_received_at, symbol, venue, tr_id, frame_sha256`

func readTable(ctx context.Context, dsn, role, from, to string) ([]Row, error) {
	pool, err := krcandles.OpenPool(ctx, dsn, role)
	if err != nil {
		return nil, err
	}
	defer pool.Close()
	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	tx, err := pool.Raw().BeginTx(ctx, pgx.TxOptions{AccessMode: pgx.ReadOnly})
	if err != nil {
		return nil, errors.New("database read failed")
	}
	defer tx.Rollback(context.WithoutCancel(ctx))
	result, err := tx.Query(ctx, selectSQL, from, to)
	if err != nil {
		return nil, errors.New("database read failed")
	}
	rows, err := pgx.CollectRows(result, func(r pgx.CollectableRow) (Row, error) {
		var row Row
		var phase, reasons string
		err := r.Scan(&row.Symbol, &row.SessionDate, &phase, &row.Venue, &row.Source, &row.TRID, &row.FrameSHA256,
			&row.ProviderTimeRaw, &row.ProviderTimeUTC, &row.FirstReceivedAt,
			&row.ExpectedPrice, &row.ExpectedQty, &row.ExpectedChangePct,
			&row.BestBidPrice, &row.BestBidQty, &row.BestAskPrice, &row.BestAskQty,
			&row.BatchID, &reasons)
		if err != nil {
			return row, err
		}
		row.Phase = Phase(phase)
		row.FirstReceivedAt = row.FirstReceivedAt.UTC()
		if row.ProviderTimeUTC != nil {
			at := row.ProviderTimeUTC.UTC()
			row.ProviderTimeUTC = &at
		}
		return row, json.Unmarshal([]byte(reasons), &row.FieldReasons)
	})
	if err != nil {
		return nil, errors.New("database read failed")
	}
	return rows, nil
}

type windowKey struct {
	date  string
	phase Phase
	venue string
}

// windowEnd is the dated auction window of phase, from the calendar's
// session bounds; without a calendar, from the fixed 09:00/15:30 bounds.
func windowEnd(date string, phase Phase, calendar *marketminute.Calendar) (start, end time.Time, ok bool) {
	day, err := time.ParseInLocation("2006-01-02", date, kst.Zone)
	if err != nil {
		return time.Time{}, time.Time{}, false
	}
	var windows [2]Window
	if calendar != nil {
		if windows, ok = Windows(day, calendar); !ok {
			return time.Time{}, time.Time{}, false
		}
	} else {
		open, close := day.Add(9*time.Hour), day.Add(15*time.Hour+30*time.Minute)
		windows = [2]Window{
			{Phase: PhaseOpen, Start: open.Add(-openAuctionLength), End: open},
			{Phase: PhaseClose, Start: close.Add(-closeAuctionLength), End: close},
		}
	}
	for _, w := range windows {
		if w.Phase == phase {
			return w.Start, w.End, true
		}
	}
	return time.Time{}, time.Time{}, false
}

func summarise(rows []Row, calendar *marketminute.Calendar) SourceReport {
	report := SourceReport{Rows: len(rows), Windows: []WindowReport{}}
	seen := make(map[Key]bool, len(rows))
	groups := map[windowKey]*WindowReport{}
	symbols := map[windowKey]map[string]bool{}
	last := map[windowKey]map[string]time.Time{}
	for _, row := range rows {
		if seen[row.Key()] {
			report.Duplicates++
			continue
		}
		seen[row.Key()] = true
		key := windowKey{row.SessionDate, row.Phase, row.Venue}
		group := groups[key]
		if group == nil {
			group = &WindowReport{SessionDate: row.SessionDate, Phase: row.Phase, Venue: row.Venue,
				FirstReceived: row.FirstReceivedAt, LastReceived: row.FirstReceivedAt, NullReasons: map[string]map[string]int{}}
			groups[key] = group
			symbols[key] = map[string]bool{}
			last[key] = map[string]time.Time{}
		}
		group.Rows++
		symbols[key][row.Symbol] = true
		if row.FirstReceivedAt.Before(group.FirstReceived) {
			group.FirstReceived = row.FirstReceivedAt
		}
		if row.FirstReceivedAt.After(group.LastReceived) {
			group.LastReceived = row.FirstReceivedAt
		}
		for column, why := range row.FieldReasons {
			if group.NullReasons[column] == nil {
				group.NullReasons[column] = map[string]int{}
			}
			group.NullReasons[column][why]++
		}
		start, end, ok := windowEnd(row.SessionDate, row.Phase, calendar)
		if ok && row.TRID == TRKRX && !row.FirstReceivedAt.Before(start) && row.FirstReceivedAt.Before(end) &&
			(row.ProviderTimeUTC == nil || (!row.ProviderTimeUTC.Before(start) && row.ProviderTimeUTC.Before(end))) {
			if row.FirstReceivedAt.After(last[key][row.Symbol]) {
				last[key][row.Symbol] = row.FirstReceivedAt
			}
		}
	}
	for key, group := range groups {
		group.Symbols = len(symbols[key])
		group.LastBeforeEnd = len(last[key])
		_, end, _ := windowEnd(key.date, key.phase, calendar)
		for _, at := range last[key] {
			if gap := end.Sub(at).Seconds(); gap > group.MaxGapSeconds {
				group.MaxGapSeconds = gap
			}
		}
		report.Windows = append(report.Windows, *group)
	}
	sort.Slice(report.Windows, func(i, j int) bool {
		a, b := report.Windows[i], report.Windows[j]
		if a.SessionDate != b.SessionDate {
			return a.SessionDate < b.SessionDate
		}
		if a.Phase != b.Phase {
			return a.Phase < b.Phase
		}
		return a.Venue < b.Venue
	})
	return report
}

// providerValues is what two collectors of the same KIS record must agree
// on: everything but the receipt time and the batch.
func providerValues(row Row) string {
	text := func(p *string) string {
		if p == nil {
			return "NULL"
		}
		return *p
	}
	utc := "NULL"
	if row.ProviderTimeUTC != nil {
		utc = row.ProviderTimeUTC.UTC().Format(time.RFC3339Nano)
	}
	keys := sorted(row.FieldReasons)
	reasons := make([]string, 0, len(keys))
	for _, k := range keys {
		reasons = append(reasons, k+"="+row.FieldReasons[k])
	}
	return strings.Join([]string{text(row.ProviderTimeRaw), utc,
		text(row.ExpectedPrice), text(row.ExpectedQty), text(row.ExpectedChangePct),
		text(row.BestBidPrice), text(row.BestBidQty), text(row.BestAskPrice), text(row.BestAskQty),
		strings.Join(reasons, ",")}, "|")
}

func sorted(m map[string]string) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

func compareRows(shadow, db []Row) DiffReport {
	index := make(map[Key]Row, len(db))
	for _, row := range db {
		index[row.Key()] = row
	}
	var diff DiffReport
	matched := map[Key]bool{}
	for _, row := range shadow {
		if matched[row.Key()] {
			continue
		}
		other, ok := index[row.Key()]
		if !ok {
			diff.OnlyShadow++
			continue
		}
		matched[row.Key()] = true
		diff.Matched++
		if delta := row.FirstReceivedAt.Sub(other.FirstReceivedAt).Abs().Seconds() * 1000; delta > diff.ReceiptDeltaMaxMS {
			diff.ReceiptDeltaMaxMS = delta
		}
		if providerValues(row) != providerValues(other) {
			diff.ValueMismatch++
			if len(diff.Examples) < 10 {
				diff.Examples = append(diff.Examples, fmt.Sprintf("%s %s %s %s %s", row.Symbol, row.SessionDate, row.Phase, row.TRID, row.FrameSHA256[:12]))
			}
		}
	}
	diff.OnlyDB = len(index) - diff.Matched
	return diff
}
