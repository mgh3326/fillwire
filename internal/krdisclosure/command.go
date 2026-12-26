// Package krdisclosure is the intraday, market-wide KR DART disclosure
// collector (hk 7714). Every minute it reads the newest part of the day's
// public dsac001 list (receipt number, HH:MM, filer code), looks up the
// official OpenDART list.json row of each new receipt, and inserts the row into
// auto_trader public.market_events once, never updating a stored row. See
// docs/kr-disclosures.md.
package krdisclosure

import (
	"context"
	"crypto/sha256"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"path/filepath"
	"regexp"
	"syscall"
	"time"

	"github.com/mgh3326/fillwire/internal/dbconn"
	"github.com/mgh3326/fillwire/internal/exitcode"
	"github.com/mgh3326/fillwire/internal/recording"
)

const (
	keyEnv = "OPENDART_API_KEY"
	dsnEnv = "KR_DISCLOSURES_WRITER_DSN"
)

var windowRE = regexp.MustCompile(`^([01][0-9]|2[0-3]):([0-5][0-9])-([01][0-9]|2[0-4]):([0-5][0-9])$`)

func parseWindow(s string) (from, to time.Duration, ok bool) {
	m := windowRE.FindStringSubmatch(s)
	if m == nil {
		return 0, 0, false
	}
	at := func(h, mm string) time.Duration {
		var hv, mv int
		fmt.Sscanf(h, "%d", &hv)
		fmt.Sscanf(mm, "%d", &mv)
		return time.Duration(hv)*time.Hour + time.Duration(mv)*time.Minute
	}
	from, to = at(m[1], m[2]), at(m[3], m[4])
	return from, to, to > from && to <= 24*time.Hour
}

// RunCLI is the opt-in fillwire kr-disclosures command.
func RunCLI(args []string, getenv func(string) string, stdout, stderr io.Writer) int {
	logger := slog.New(slog.NewJSONHandler(stderr, nil))
	flags := flag.NewFlagSet("kr-disclosures", flag.ContinueOnError)
	flags.SetOutput(stderr)
	mode := flags.String("mode", "off", "off, dry, shadow, or write")
	out := flags.String("out", "", "append-only shadow JSONL file")
	interval := flags.Duration("interval", time.Minute, "cycle interval (at least 30s)")
	window := flags.String("active", "07:00-20:00", "active KST window HH:MM-HH:MM")
	backlog := flags.Duration("startup-backlog", time.Hour, "on start, receipts timed earlier than start minus this are left to the auto_trader daily run")
	corpCalls := flags.Int("corp-lookups", 10, "filer list.json lookups per cycle (1-50)")
	misses := flags.Int("max-misses", 10, "cycles a receipt may be missing from the official list before it is dropped (1-60)")
	daily := flags.Int("daily-calls", 3000, "OpenDART list.json HTTP attempts per KST day (1-10000)")
	budgetFile := flags.String("budget-file", "", "file that keeps the KST-day attempt count across restarts and processes (required)")
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return exitcode.Usage
	}
	if flags.NArg() != 0 {
		fmt.Fprintln(stderr, "kr-disclosures: unexpected positional arguments")
		return exitcode.Usage
	}
	switch *mode {
	case "off":
		fmt.Fprintln(stdout, "kr-disclosures: disabled")
		return 0
	case "dry", "shadow", "write":
	default:
		fmt.Fprintln(stderr, "kr-disclosures: invalid mode")
		return exitcode.Usage
	}
	from, to, ok := parseWindow(*window)
	if !ok || (*mode == "shadow") != (*out != "") || *interval < 30*time.Second || *backlog < 0 ||
		*corpCalls < 1 || *corpCalls > 50 || *misses < 1 || *misses > 60 || *daily < 1 || *daily > 10000 {
		fmt.Fprintln(stderr, "kr-disclosures: shadow requires -out (and only shadow takes it); interval at least 30s; active HH:MM-HH:MM; backlog not negative; corp-lookups 1-50; max-misses 1-60; daily-calls 1-10000")
		return exitcode.Usage
	}
	if *budgetFile == "" {
		fmt.Fprintln(stderr, "kr-disclosures: -budget-file is required")
		return exitcode.Usage
	}
	if *out != "" && aliases(*out, *budgetFile, *budgetFile+".lock") {
		fmt.Fprintln(stderr, "kr-disclosures: -out must not be the budget file or its lock")
		return exitcode.Usage
	}
	key := getenv(keyEnv)
	if key == "" {
		fmt.Fprintln(stderr, "kr-disclosures: "+keyEnv+" is required")
		return exitcode.Usage
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	var target sink
	switch *mode {
	case "dry":
		target = logSink{logger: logger}
	case "shadow":
		lockKey := sha256.Sum256([]byte(filepath.Base(*out)))
		lock, err := recording.AcquireStreamLock(filepath.Dir(*out), fmt.Sprintf("kr-disclosures-%x", lockKey[:8]))
		if err != nil {
			fmt.Fprintln(stderr, "kr-disclosures shadow:", err)
			return exitcode.Failure
		}
		defer lock.Close()
		f, err := recording.OpenJSONL(*out)
		if err != nil {
			fmt.Fprintln(stderr, "kr-disclosures shadow:", err)
			return exitcode.Failure
		}
		defer f.Close()
		target = shadowSink{file: f}
	case "write":
		db, err := dbconn.OpenSQL(getenv(dsnEnv), dbconn.AllowPlaintext)
		if err != nil {
			fmt.Fprintln(stderr, "kr-disclosures writer:", err)
			return exitcode.Usage
		}
		defer db.Close()
		if err := dbconn.CheckInheritsRole(ctx, db, writerRole); err != nil {
			fmt.Fprintln(stderr, "kr-disclosures writer:", err)
			return exitcode.Failure
		}
		target = pgSink{db: db}
	}

	p := &poller{
		receipts:       newReceiptReader(),
		out:            target,
		logger:         logger,
		now:            time.Now,
		budget:         newFileBudget(*budgetFile, key, *daily),
		startCutoff:    time.Now().Add(-*backlog),
		corpCallsCycle: *corpCalls,
		maxMisses:      *misses,
	}
	p.filings = newListClient(key, p.spend)
	if err := p.run(ctx, *interval, from, to); err != nil && !errors.Is(err, context.Canceled) {
		fmt.Fprintln(stderr, "kr-disclosures:", err)
		return exitcode.Failure
	}
	return 0
}

// aliases reports whether path names any of others: the same cleaned absolute
// path, or the same existing file (a link or another spelling).
func aliases(path string, others ...string) bool {
	abs, err := filepath.Abs(path)
	if err != nil {
		return true
	}
	info, statErr := os.Stat(path)
	for _, other := range others {
		o, err := filepath.Abs(other)
		if err != nil || o == abs {
			return true
		}
		if statErr == nil {
			if oi, err := os.Stat(other); err == nil && os.SameFile(info, oi) {
				return true
			}
		}
	}
	return false
}
