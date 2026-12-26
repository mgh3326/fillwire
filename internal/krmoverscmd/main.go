// Package krmoverscmd wires the KR intraday movers collector command.
package krmoverscmd

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/mgh3326/fillwire/internal/exitcode"
	"github.com/mgh3326/fillwire/internal/gokis/kis"
	"github.com/mgh3326/fillwire/internal/krmovers"
	"github.com/mgh3326/fillwire/internal/marketminute"
	"github.com/mgh3326/fillwire/internal/tokenfetch"
)

const (
	ExitConfiguration = exitcode.Config
	defaultDSNEnv     = "FILLWIRE_MARKETDATA_DSN"
)

type options struct {
	mode             string
	calendarPath     string
	shadowDir        string
	shadowRetention  time.Duration
	shadowMaxBytes   int64
	dsnEnv           string
	role             string
	gatewaydURL      string
	gatewaydTokenEnv string
	gatewaydProvider string
	appKeyEnv        string
	appSecretEnv     string
	now              string
	timeout          time.Duration
}

func collectFlags(args []string, stderr io.Writer) (options, error) {
	var o options
	flags := flag.NewFlagSet("kr-movers collect", flag.ContinueOnError)
	flags.SetOutput(stderr)
	flags.StringVar(&o.mode, "mode", "dry", "dry, shadow or write")
	flags.StringVar(&o.calendarPath, "calendar", "", "market-minute calendar JSON (required)")
	flags.StringVar(&o.shadowDir, "shadow-dir", "", "existing/new shadow root (required in shadow mode)")
	flags.DurationVar(&o.shadowRetention, "shadow-retention", 14*24*time.Hour, "shadow retention")
	flags.Int64Var(&o.shadowMaxBytes, "shadow-max-bytes", 64<<20, "shadow byte cap")
	flags.StringVar(&o.dsnEnv, "dsn-env", defaultDSNEnv, "environment variable holding the at_marketdata_writer DSN")
	flags.StringVar(&o.role, "role", krmovers.DefaultRole, "database writer role")
	flags.StringVar(&o.gatewaydURL, "gatewayd-url", "", "gatewayd base URL for the optional KIS fallback token")
	flags.StringVar(&o.gatewaydTokenEnv, "gatewayd-token-env", "", "environment variable holding the gatewayd bearer credential")
	flags.StringVar(&o.gatewaydProvider, "gatewayd-provider", "kis-live", "gatewayd provider: kis-live or kis-mock")
	flags.StringVar(&o.appKeyEnv, "kis-app-key-env", "KIS_APP_KEY", "environment variable holding the KIS app key")
	flags.StringVar(&o.appSecretEnv, "kis-app-secret-env", "KIS_APP_SECRET", "environment variable holding the KIS app secret")
	flags.StringVar(&o.now, "now", "", "RFC3339 observation time (default: current UTC time)")
	flags.DurationVar(&o.timeout, "timeout", 60*time.Second, "one collection run timeout")
	if err := flags.Parse(args); err != nil {
		return o, err
	}
	if flags.NArg() != 0 {
		return o, errors.New("collect takes no positional arguments")
	}
	if _, err := krmovers.ParseMode(o.mode); err != nil || o.mode == string(krmovers.ModeOff) {
		return o, errors.New("-mode must be dry, shadow or write")
	}
	if strings.TrimSpace(o.calendarPath) == "" {
		return o, errors.New("-calendar is required")
	}
	if o.mode == string(krmovers.ModeShadow) && strings.TrimSpace(o.shadowDir) == "" {
		return o, errors.New("shadow mode needs -shadow-dir")
	}
	if o.mode != string(krmovers.ModeShadow) && o.shadowDir != "" {
		return o, errors.New("-shadow-dir is only for shadow mode")
	}
	if o.mode == string(krmovers.ModeWrite) && strings.TrimSpace(o.dsnEnv) == "" {
		return o, errors.New("write mode needs -dsn-env")
	}
	if o.timeout <= 0 || o.shadowRetention <= 0 || o.shadowMaxBytes <= 0 {
		return o, errors.New("timeout, shadow retention and byte cap must be positive")
	}
	if o.gatewaydProvider != "kis-live" && o.gatewaydProvider != "kis-mock" {
		return o, errors.New("gatewayd provider must be kis-live or kis-mock")
	}
	return o, nil
}

const defaultPairWindow = 150 * time.Second

func compareFlags(args []string, stderr io.Writer) (shadow, dsnEnv, role string, window time.Duration, err error) {
	flags := flag.NewFlagSet("kr-movers compare", flag.ContinueOnError)
	flags.SetOutput(stderr)
	flags.StringVar(&shadow, "shadow", "", "shadow .jsonl or .jsonl.gz file")
	flags.StringVar(&dsnEnv, "dsn-env", defaultDSNEnv, "environment variable holding the market-data DSN")
	flags.StringVar(&role, "role", krmovers.DefaultRole, "database reader/writer role")
	flags.DurationVar(&window, "pair-window", defaultPairWindow, "pair each shadow surface with the nearest AT snapshot of the same surface within this window; 0 requires exact snapshot_at equality")
	if err = flags.Parse(args); err != nil {
		return "", "", "", 0, err
	}
	if flags.NArg() != 0 || strings.TrimSpace(shadow) == "" {
		return "", "", "", 0, errors.New("compare needs -shadow and no positional arguments")
	}
	if window < 0 {
		return "", "", "", 0, errors.New("-pair-window must be zero or positive")
	}
	return shadow, dsnEnv, role, window, nil
}

// Run dispatches fillwire kr-movers collect|compare.
func Run(args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		fmt.Fprintln(stderr, "usage: fillwire kr-movers collect|compare [options]")
		return exitcode.Usage
	}
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	switch args[0] {
	case "collect":
		return runCollectCLI(ctx, args[1:], stdout, stderr)
	case "compare":
		return runCompareCLI(ctx, args[1:], stdout, stderr)
	default:
		fmt.Fprintln(stderr, "usage: fillwire kr-movers collect|compare [options]")
		return exitcode.Usage
	}
}

func runCollectCLI(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	return runCollectWithDeps(ctx, args, stdout, stderr, collectDeps{})
}

type shadowRunWriter interface {
	AppendRun(krmovers.RunReport) error
	Close() error
}

type collectDeps struct {
	naver     krmovers.NaverFetcher
	newShadow func(root string, retention time.Duration, maxBytes int64) (shadowRunWriter, error)
}

func runCollectWithDeps(ctx context.Context, args []string, stdout, stderr io.Writer, deps collectDeps) int {
	o, err := collectFlags(args, stderr)
	if errors.Is(err, flag.ErrHelp) {
		return 0
	}
	if err != nil {
		fmt.Fprintln(stderr, err)
		return ExitConfiguration
	}
	calendar, err := readCalendar(o.calendarPath)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return ExitConfiguration
	}
	now := time.Now().UTC()
	if o.now != "" {
		now, err = time.Parse(time.RFC3339, o.now)
		if err != nil {
			fmt.Fprintln(stderr, "-now must be RFC3339")
			return ExitConfiguration
		}
	}
	runCtx, cancel := context.WithTimeout(ctx, o.timeout)
	defer cancel()
	var pool *pgxpool.Pool
	if o.mode == string(krmovers.ModeWrite) {
		dsn := os.Getenv(o.dsnEnv)
		if strings.TrimSpace(dsn) == "" {
			fmt.Fprintf(stderr, "the %s environment variable is unset\n", o.dsnEnv)
			return ExitConfiguration
		}
		pool, err = krmovers.OpenPG(runCtx, dsn, o.role)
		if err != nil {
			fmt.Fprintln(stderr, err)
			if errors.Is(err, krmovers.ErrWrongRole) || errors.Is(err, krmovers.ErrDSN) {
				return ExitConfiguration
			}
			return exitcode.Failure
		}
		defer pool.Close()
	}
	var shadow shadowRunWriter
	if o.mode == string(krmovers.ModeShadow) {
		factory := deps.newShadow
		if factory == nil {
			factory = func(root string, retention time.Duration, maxBytes int64) (shadowRunWriter, error) {
				return krmovers.NewShadowWriter(root, retention, maxBytes)
			}
		}
		shadow, err = factory(o.shadowDir, o.shadowRetention, o.shadowMaxBytes)
		if err != nil {
			fmt.Fprintln(stderr, err)
			return ExitConfiguration
		}
		defer func() {
			if shadow != nil {
				_ = shadow.Close()
			}
		}()
	}
	kisFetcher, err := configuredKIS(o)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return ExitConfiguration
	}
	naver := deps.naver
	if naver == nil {
		naver = &krmovers.NaverHTTPClient{}
	}
	report := krmovers.Collect(runCtx, krmovers.CollectConfig{
		Naver: naver, KIS: kisFetcher,
		IsSessionDay: calendar.KRTradingDay,
	}, now)
	code := applyMode(runCtx, o.mode, &report, shadow, pool, stderr)
	shadowCloseFailed := false
	if shadow != nil {
		closeErr := shadow.Close()
		shadow = nil
		if closeErr != nil {
			fmt.Fprintln(stderr, "kr-movers: shadow close failed")
			shadowCloseFailed = true
			if code == 0 {
				code = exitcode.Failure
			}
		}
	}
	if err := writePublicReport(stdout, report, shadowCloseFailed); err != nil {
		fmt.Fprintln(stderr, "kr-movers: stdout write failed")
		return exitcode.Failure
	}
	if code != 0 {
		return code
	}
	if report.Failed() {
		return exitcode.Failure
	}
	return 0
}

func readCalendar(path string) (*marketminute.Calendar, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, errors.New("calendar is not readable")
	}
	calendar, err := marketminute.LoadCalendar(data)
	if err != nil {
		return nil, err
	}
	return calendar, nil
}

func configuredKIS(o options) (*krmovers.KISRankingClient, error) {
	if o.gatewaydURL == "" && o.gatewaydTokenEnv == "" {
		return nil, nil
	}
	if o.gatewaydURL == "" || o.gatewaydTokenEnv == "" {
		return nil, errors.New("the KIS fallback needs both -gatewayd-url and -gatewayd-token-env, or neither")
	}
	credential := os.Getenv(o.gatewaydTokenEnv)
	appKey, appSecret := os.Getenv(o.appKeyEnv), os.Getenv(o.appSecretEnv)
	for _, missing := range []struct{ name, value string }{
		{o.gatewaydTokenEnv, credential},
		{o.appKeyEnv, appKey},
		{o.appSecretEnv, appSecret},
	} {
		if missing.value == "" {
			return nil, fmt.Errorf("the %s environment variable is unset", missing.name)
		}
	}
	fetcher, err := tokenfetch.NewClient(o.gatewaydURL, credential)
	if err != nil {
		return nil, errors.New("gatewayd token configuration is invalid")
	}
	holder := tokenfetch.NewHolder(fetcher, o.gatewaydProvider, time.Minute, false, time.Now)
	host := kis.HostLive
	if o.gatewaydProvider == "kis-mock" {
		host = kis.HostVTS
	}
	client, err := kis.NewClient(kis.Config{
		Host: host, AppKey: appKey, AppSecret: appSecret, RequestTimeout: 10 * time.Second,
		TokenProvider: kis.TokenProviderFunc(func(ctx context.Context) (string, error) {
			token, _, err := holder.Current(ctx)
			if err != nil {
				return "", err
			}
			return token.Value(), nil
		}),
	})
	if err != nil {
		return nil, errors.New("KIS read client configuration is invalid")
	}
	ranking := krmovers.NewKISRankingClient(client)
	ranking.Reissue = func(ctx context.Context) error {
		_, err := holder.Reissue(ctx, "")
		return err
	}
	return ranking, nil
}

func applyMode(ctx context.Context, rawMode string, report *krmovers.RunReport, shadow shadowRunWriter, pool *pgxpool.Pool, stderr io.Writer) int {
	mode := krmovers.Mode(rawMode)
	if report.Status == "outside_session" {
		report.Status = "outside_session"
		return 0
	}
	if mode == krmovers.ModeWrite {
		report.Status = "recorded"
	} else {
		report.Status = "dry_run"
	}
	switch mode {
	case krmovers.ModeShadow:
		if err := shadow.AppendRun(*report); err != nil {
			fmt.Fprintln(stderr, "kr-movers: shadow write failed")
			return exitcode.Failure
		}
	case krmovers.ModeWrite:
		writeReport(ctx, report, krmovers.NewStore(pool))
	}
	return 0
}

type surfaceWriter interface {
	WriteSurface(ctx context.Context, runID uuid.UUID, snapshotAt time.Time, tradingDate string, surface krmovers.SurfaceReport) (inserted int, already bool, err error)
}

// writeReport isolates a surface failure: its transaction is rolled back by
// the store, the surface is marked db_error, and later surfaces still write.
func writeReport(ctx context.Context, report *krmovers.RunReport, writer surfaceWriter) {
	for index := range report.Surfaces {
		surface := &report.Surfaces[index]
		inserted, already, err := writer.WriteSurface(ctx, report.RunID, report.SnapshotAt, report.TradingDate, *surface)
		if err != nil {
			surface.DBError = true
			surface.InsertedRows = 0
			continue
		}
		surface.AlreadyRecorded = already
		if !already {
			surface.Written = true
			surface.InsertedRows = inserted
		}
	}
}

type publicSurface struct {
	Surface         string  `json:"surface"`
	Status          string  `json:"status"`
	Reason          *string `json:"reason"`
	RowCount        int     `json:"row_count"`
	Written         bool    `json:"written"`
	InsertedRows    int     `json:"inserted_rows"`
	AlreadyRecorded bool    `json:"already_recorded"`
	DBError         bool    `json:"db_error"`
}

type publicReport struct {
	Status      string          `json:"status"`
	SnapshotAt  time.Time       `json:"snapshot_at"`
	TradingDate string          `json:"trading_date"`
	RunID       string          `json:"run_id"`
	Surfaces    []publicSurface `json:"surfaces"`
	Failed      bool            `json:"failed"`
}

func writePublicReport(out io.Writer, report krmovers.RunReport, extraFailed bool) error {
	public := publicReport{
		Status: report.Status, SnapshotAt: report.SnapshotAt, TradingDate: report.TradingDate,
		RunID: report.RunID.String(), Surfaces: make([]publicSurface, 0, len(report.Surfaces)),
		Failed: report.Failed() || extraFailed,
	}
	for _, surface := range report.Surfaces {
		public.Surfaces = append(public.Surfaces, publicSurface{
			Surface: surface.Surface, Status: surface.Status, Reason: surface.Reason, RowCount: surface.RowCount,
			Written: surface.Written, InsertedRows: surface.InsertedRows,
			AlreadyRecorded: surface.AlreadyRecorded, DBError: surface.DBError,
		})
	}
	encoded, err := json.Marshal(public)
	if err != nil {
		return err
	}
	_, err = fmt.Fprintln(out, string(encoded))
	return err
}

func runCompareCLI(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	shadowPath, dsnEnv, role, window, err := compareFlags(args, stderr)
	if errors.Is(err, flag.ErrHelp) {
		return 0
	}
	if err != nil {
		fmt.Fprintln(stderr, err)
		return ExitConfiguration
	}
	dsn := os.Getenv(dsnEnv)
	if strings.TrimSpace(dsn) == "" {
		fmt.Fprintf(stderr, "the %s environment variable is unset\n", dsnEnv)
		return ExitConfiguration
	}
	records, err := krmovers.ReadShadow(shadowPath)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return ExitConfiguration
	}
	pool, err := krmovers.OpenPG(ctx, dsn, role)
	if err != nil {
		fmt.Fprintln(stderr, err)
		if errors.Is(err, krmovers.ErrWrongRole) || errors.Is(err, krmovers.ErrDSN) {
			return ExitConfiguration
		}
		return exitcode.Failure
	}
	defer pool.Close()
	atRows, err := loadCompareRows(ctx, pool, records, window)
	if err != nil {
		fmt.Fprintln(stderr, "kr-movers: database compare read failed")
		return exitcode.Failure
	}
	report, ok := compareReport(records, atRows, window, shadowPath)
	encoded, err := json.Marshal(report)
	if err != nil {
		return exitcode.Failure
	}
	if _, err := fmt.Fprintln(stdout, string(encoded)); err != nil {
		fmt.Fprintln(stderr, "kr-movers: stdout write failed")
		return exitcode.Failure
	}
	if !ok {
		return exitcode.Failure
	}
	return 0
}

// loadCompareRows reads the AT rows the compare needs: exact snapshot times
// for window 0, the shadow time range padded by window otherwise.
func loadCompareRows(ctx context.Context, pool *pgxpool.Pool, records []krmovers.ShadowRecord, window time.Duration) ([]krmovers.Row, error) {
	if window == 0 {
		return krmovers.LoadAutoTraderRows(ctx, pool, krmovers.SnapshotTimesFromShadow(records))
	}
	from, to, ok := krmovers.AutoTraderWindow(records, window)
	if !ok {
		return nil, nil
	}
	return krmovers.LoadAutoTraderRowsBetween(ctx, pool, from, to)
}

// compareReport is the exact-time report for window 0 (unchanged legacy
// output) or the paired report otherwise. ok is the exit-0 condition.
func compareReport(records []krmovers.ShadowRecord, atRows []krmovers.Row, window time.Duration, shadowPath string) (any, bool) {
	if window == 0 {
		times := krmovers.SnapshotTimesFromShadow(records)
		report := krmovers.CompareShadow(records, atRows, 20)
		report.SnapshotTimes = len(times)
		report.ShadowFile = shadowPath
		return report, report.OK
	}
	report := krmovers.BuildPairReport(records, atRows, window, shadowPath)
	return report, report.OK
}
