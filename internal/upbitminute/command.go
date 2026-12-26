package upbitminute

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/mgh3326/fillwire/internal/dbconn"
	"github.com/mgh3326/fillwire/internal/exitcode"
	"github.com/mgh3326/fillwire/internal/recording"
)

// RunCLI is the opt-in fillwire upbit-minute command.
func RunCLI(args []string, getenv func(string) string, stdout, stderr io.Writer) int {
	logger := slog.New(slog.NewJSONHandler(stderr, nil))
	flags := flag.NewFlagSet("upbit-minute", flag.ContinueOnError)
	flags.SetOutput(stderr)
	mode := flags.String("mode", "off", "off, dry, shadow, or write")
	out := flags.String("out", "", "append-only shadow JSONL file")
	top := flags.String("top-n", "", "top KRW markets by 24h turnover (default UPBIT_MINUTE_CANDLE_TOP_N or 20)")
	refresh := flags.Duration("target-refresh", 5*time.Minute, "refresh holdings and turnover ranking at this interval")
	lookback := flags.Int("startup-lookback", 5, "calendar minutes to recover when a market is added or the process starts")
	verify := flags.Bool("verify", true, "compare a rotating sample of websocket minutes to REST")
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return exitcode.Usage
	}
	if flags.NArg() != 0 {
		fmt.Fprintln(stderr, "upbit-minute: unexpected positional arguments")
		return exitcode.Usage
	}
	switch *mode {
	case "off":
		fmt.Fprintln(stdout, "upbit-minute: disabled")
		return 0
	case "dry", "shadow", "write":
	default:
		fmt.Fprintln(stderr, "upbit-minute: invalid mode")
		return exitcode.Usage
	}
	if (*mode == "shadow") != (*out != "") || *refresh < time.Minute || *lookback < 0 || *lookback > 1440 {
		fmt.Fprintln(stderr, "upbit-minute: shadow requires -out, target refresh is at least 1m, startup lookback is 0–1440")
		return exitcode.Usage
	}
	rawTop := *top
	if rawTop == "" {
		rawTop = getenv("UPBIT_MINUTE_CANDLE_TOP_N")
	}
	topN := 20
	if rawTop != "" {
		value, err := strconv.Atoi(rawTop)
		if err != nil || value < 0 {
			fmt.Fprintln(stderr, "upbit-minute: top-n must be a non-negative integer")
			return exitcode.Usage
		}
		topN = min(value, 100)
	}
	account := getenv("UPBIT_MINUTE_HOLDINGS_ACCOUNT")
	fingerprint := strings.TrimPrefix(account, "upbit:upbit:")
	if _, err := hex.DecodeString(fingerprint); err != nil || len(fingerprint) != 64 || fingerprint == account {
		fmt.Fprintln(stderr, "upbit-minute: UPBIT_MINUTE_HOLDINGS_ACCOUNT must identify an Auto Trader Upbit account snapshot")
		return exitcode.Usage
	}
	holdings, err := dbconn.OpenSQL(getenv("UPBIT_MINUTE_HOLDINGS_DSN"), dbconn.AllowPlaintext)
	if err != nil {
		fmt.Fprintln(stderr, "upbit-minute holdings:", err)
		return exitcode.Usage
	}
	defer holdings.Close()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	var write marketSink
	switch *mode {
	case "dry":
		write = eachBar(func(_ context.Context, bar Bar) error {
			logger.Info("closed Upbit minute", "bar", bar)
			return nil
		})
	case "shadow":
		key := sha256.Sum256([]byte(filepath.Base(*out)))
		lock, err := recording.AcquireStreamLock(filepath.Dir(*out), fmt.Sprintf("upbit-minute-%x", key[:8]))
		if err != nil {
			fmt.Fprintln(stderr, "upbit-minute shadow:", err)
			return exitcode.Failure
		}
		defer lock.Close()
		f, err := recording.OpenJSONL(*out)
		if err != nil {
			fmt.Fprintln(stderr, "upbit-minute shadow:", err)
			return exitcode.Failure
		}
		defer f.Close()
		write = eachBar(func(_ context.Context, bar Bar) error { return f.Append(bar) })
	case "write":
		db, err := dbconn.OpenSQL(getenv("UPBIT_MINUTE_WRITER_DSN"), dbconn.AllowPlaintext)
		if err != nil {
			fmt.Fprintln(stderr, "upbit-minute writer:", err)
			return exitcode.Usage
		}
		defer db.Close()
		if err := dbconn.CheckInheritsRole(ctx, db, writerRole); err != nil {
			fmt.Fprintln(stderr, "upbit-minute writer:", err)
			return exitcode.Failure
		}
		write = postgresSink(db, logger)
	}
	c := collector{
		public: &publicClient{base: restBase, http: &http.Client{Timeout: 8 * time.Second}},
		held:   snapshotHoldings(holdings, account), write: write, logger: logger, endpoint: defaultWS,
		topN: topN, lookback: time.Duration(*lookback) * time.Minute, refresh: *refresh, verify: *verify,
	}
	if err := c.run(ctx); err != nil && !errors.Is(err, context.Canceled) {
		fmt.Fprintln(stderr, "upbit-minute:", err)
		return exitcode.Failure
	}
	return 0
}
