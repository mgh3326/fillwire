package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"slices"
	"strings"
	"time"

	"github.com/mgh3326/fillwire/internal/charttokens"
	"github.com/mgh3326/fillwire/internal/kst"
	"github.com/mgh3326/fillwire/internal/marketminute"
	"github.com/mgh3326/fillwire/internal/minutebackfill"
	"github.com/mgh3326/fillwire/internal/ratebudget"
	"github.com/mgh3326/fillwire/internal/sourcepool"
	"github.com/mgh3326/fillwire/internal/sourcepool/alpacachart"
	"github.com/mgh3326/fillwire/internal/sourcepool/kbchart"
	"github.com/mgh3326/fillwire/internal/sourcepool/kissource"
	"github.com/mgh3326/fillwire/internal/sourcepool/kiwoomchart"
	"github.com/mgh3326/fillwire/internal/sourcepool/nhchart"
	"github.com/mgh3326/fillwire/internal/sourcepool/tosschart"
)

const gateUsage = `Usage:
  minute-backfill gate --source KIWOOM|KB|NH|TOSS|ALPACA --pool POOL --symbols LIST --calendar FILE --out FILE [options]

Gate reads the same closed minutes of the live session from KIS (live host)
and one candidate source, runs the sourcepool equivalence check and writes
the report JSON --out points to. ALPACA (SIP minutes, 15 minutes delayed)
takes its key from ALPACA_PAPER_API_KEY and ALPACA_PAPER_API_SECRET. The report backs a "passed" source_pool.gate
entry (chart-api -equity-gate). The verdict is printed on one line; the exit
code is 0 whenever the report was written, pass or fail.
`

type gateOptions struct {
	source, pool, symbols, out, calendarPath   string
	venue, kbClass, nhTimeField, nhUSTimeField string
	nhLive                                     bool
}

func parseGate(args []string, output io.Writer) (gateOptions, error) {
	fs := flag.NewFlagSet("gate", flag.ContinueOnError)
	fs.SetOutput(output)
	fs.Usage = func() {
		fmt.Fprint(output, gateUsage)
		fs.PrintDefaults()
	}
	var o gateOptions
	fs.StringVar(&o.source, "source", "", "candidate source: KIWOOM, KB, NH, TOSS or ALPACA")
	fs.StringVar(&o.pool, "pool", "", "source pool: krx_regular, nxt, us_regular or us_day")
	fs.StringVar(&o.symbols, "symbols", "", "comma-separated symbols")
	fs.StringVar(&o.out, "out", "", "report JSON output path")
	fs.StringVar(&o.calendarPath, "calendar", "", "exchange calendar JSON")
	fs.StringVar(&o.venue, "venue", "", "us pools only: every symbol's venue (NASD, NYSE, AMEX, or a day-market code)")
	fs.StringVar(&o.kbClass, "kb-class", "kospi", "KB symbols' market class (kospi or kosdaq)")
	fs.BoolVar(&o.nhLive, "nh-live", false, "use the NH live data host (default: mock host)")
	fs.StringVar(&o.nhTimeField, "nh-minute-time-field", "", "NH KR response field verified to hold the minute")
	fs.StringVar(&o.nhUSTimeField, "nh-us-minute-time-field", "", "NH US response field verified to hold the minute")
	if err := fs.Parse(args); err != nil {
		return o, err
	}
	o.source = strings.ToUpper(o.source)
	if fs.NArg() != 0 || o.source == "" || o.pool == "" || o.symbols == "" || o.out == "" || o.calendarPath == "" {
		return o, errors.New("gate needs --source, --pool, --symbols, --calendar and --out, and takes no positional arguments")
	}
	return o, nil
}

// gateVenue names the item venue of a pool. KR pools fix it; a US pool takes
// it from --venue because the exchange of a US symbol is data the command
// does not hold.
func gateVenue(pool sourcepool.Pool, flag string) (string, error) {
	switch pool {
	case sourcepool.PoolKRXRegular:
		if flag != "" && flag != "KRX" {
			return "", errors.New("krx_regular items are KRX; drop --venue")
		}
		return "KRX", nil
	case sourcepool.PoolNXT:
		if flag != "" && flag != "NTX" {
			return "", errors.New("nxt items are NTX; drop --venue")
		}
		return "NTX", nil
	default:
		if !pool.AcceptsVenue(flag) {
			return "", fmt.Errorf("--venue %q is not a venue of pool %s", flag, pool)
		}
		return flag, nil
	}
}

// gateWindow returns the UTC window of the pool's session around now: from
// the session open to now (or the close when the session ended today). A run
// before the open or before the first minute closes has nothing to compare.
func gateWindow(calendar *marketminute.Calendar, pool sourcepool.Pool, now time.Time) (time.Time, time.Time, error) {
	var open, closeAt time.Time
	switch pool {
	case sourcepool.PoolKRXRegular:
		var ok bool
		open, closeAt, ok = calendar.KRRegularBounds(now)
		if !ok {
			return time.Time{}, time.Time{}, errors.New("today is not a KRX trading day")
		}
	case sourcepool.PoolNXT:
		if !calendar.KRTradingDay(now) {
			return time.Time{}, time.Time{}, errors.New("today is not a KRX trading day")
		}
		local := now.In(kst.Zone)
		day := time.Date(local.Year(), local.Month(), local.Day(), 0, 0, 0, 0, kst.Zone)
		open, closeAt = day.Add(8*time.Hour), day.Add(20*time.Hour)
	case sourcepool.PoolUSRegular:
		local := now.In(marketminute.Eastern)
		var ok bool
		closeAt, ok = calendar.USRegularClose(local.Format(time.DateOnly))
		if !ok {
			return time.Time{}, time.Time{}, errors.New("today is not a US trading day")
		}
		open = time.Date(local.Year(), local.Month(), local.Day(), 9, 30, 0, 0, marketminute.Eastern)
	default:
		return time.Time{}, time.Time{}, fmt.Errorf("gate cannot bound a %s session", pool)
	}
	to := now
	if closeAt.Before(to) {
		to = closeAt
	}
	if !to.After(open) {
		return time.Time{}, time.Time{}, fmt.Errorf("the %s session has no closed minutes yet (opens %s)", pool, open.Format(time.RFC3339))
	}
	return open.UTC(), to.UTC(), nil
}

// gateCandidate builds the candidate's shape without opening its token, so
// gatePlan can refuse an undeclared pool before any network call. build
// attaches the token once every check has passed.
func gateCandidate(o gateOptions, calendar *marketminute.Calendar, now func() time.Time, getenv func(string) string) (pools []sourcepool.Pool, build func(charttokens.Source) sourcepool.Source, err error) {
	switch o.source {
	case sourcepool.SourceKiwoom:
		source := &kiwoomchart.Source{Enabled: true, Calendar: calendar, Clock: now, MaxPages: 10}
		return source.Pools(), func(token charttokens.Source) sourcepool.Source {
			source.Tokens = token
			return source
		}, nil
	case sourcepool.SourceKB:
		if o.kbClass != "kospi" && o.kbClass != "kosdaq" {
			return nil, nil, errors.New("--kb-class must be kospi or kosdaq")
		}
		source := &kbchart.Source{Enabled: true, Calendar: calendar, Clock: now, Count: 1000,
			IPAddr: getenv("KB_CHART_IP_ADDR"), MACAddr: getenv("KB_CHART_MAC_ADDR")}
		return source.Pools(), func(token charttokens.Source) sourcepool.Source {
			source.Tokens = token
			return source
		}, nil
	case sourcepool.SourceNH:
		usField := o.nhUSTimeField
		if usField == "" {
			usField = o.nhTimeField
		}
		if sourcepool.Pool(o.pool).Market() == "us" {
			if usField == "" {
				return nil, nil, errors.New("NH US requires --nh-minute-time-field or --nh-us-minute-time-field from an observed minute response")
			}
		} else if o.nhTimeField == "" {
			return nil, nil, errors.New("NH KR requires --nh-minute-time-field from an observed minute response")
		}
		source := &nhchart.Source{Enabled: true, Live: o.nhLive, Calendar: calendar, Clock: now,
			MinuteTimeField: o.nhTimeField, USMinuteTimeField: usField, Count: 1000}
		return source.Pools(), func(token charttokens.Source) sourcepool.Source {
			source.Tokens = token
			return source
		}, nil
	case sourcepool.SourceToss:
		source := &tosschart.Source{Enabled: true, Calendar: calendar, Clock: now, MaxPages: 12}
		return source.Pools(), func(token charttokens.Source) sourcepool.Source {
			source.Token = token.Token
			return source
		}, nil
	case sourcepool.SourceAlpaca:
		// The key pair comes from the environment; no token is opened for it.
		source := &alpacachart.Source{Enabled: true, KeyID: getenv(alpacaKeyEnv), Secret: getenv(alpacaSecretEnv),
			HTTP: alpacaHTTP(), Calendar: calendar, Clock: now, MaxPages: 20}
		return source.Pools(), func(charttokens.Source) sourcepool.Source { return source }, nil
	default:
		return nil, nil, fmt.Errorf("gate candidate must be %s, %s, %s, %s or %s, not %q",
			sourcepool.SourceKiwoom, sourcepool.SourceKB, sourcepool.SourceNH, sourcepool.SourceToss, sourcepool.SourceAlpaca, o.source)
	}
}

// gateHooks are the seams tests inject: token opening and source building.
// Nil takes the real path: charttokens.Open over BACKFILL_TOKEN_REDIS_URL for
// the KIS read (never issued) and the candidate's managed or self-issued
// token.
type gateHooks struct {
	openToken func(name string) (charttokens.Source, error)
	reference func(token charttokens.Source, calendar *marketminute.Calendar, now func() time.Time, getenv func(string) string) (sourcepool.Source, error)
	candidate func(token charttokens.Source) (sourcepool.Source, error)
}

// gateKIS is the reference: kissource for US items, the dated-page KR read
// chart-api uses, because the KR trailing page is only 30 minutes deep.
type gateKIS struct {
	*kissource.Source
	minutes *marketminute.Client
}

func (s gateKIS) Fetch(ctx context.Context, item sourcepool.Item) sourcepool.Result {
	if item.Pool.Market() == "kr" {
		ctx, cancel := sourcepool.RequestContext(ctx)
		defer cancel()
		return minutebackfill.ReadKISWindow(ctx, s.minutes, s.Calendar, item, s.Clock, func(ctx context.Context) error { return ctx.Err() })
	}
	return s.Source.Fetch(ctx, item)
}

func gateReference(token charttokens.Source, calendar *marketminute.Calendar, now func() time.Time, getenv func(string) string) (sourcepool.Source, error) {
	appKey, appSecret := getenv("KIS_APP_KEY"), getenv("KIS_APP_SECRET")
	if appKey == "" || appSecret == "" {
		return nil, errors.New("KIS_APP_KEY and KIS_APP_SECRET are required")
	}
	minutes := &marketminute.Client{Token: token.Token, AppKey: appKey, AppSecret: appSecret}
	return gateKIS{Source: &kissource.Source{Reader: minutes, Calendar: calendar, Clock: now}, minutes: minutes}, nil
}

// gateRun validates everything that needs no network first — pool, venue,
// the candidate's declared pools, the live session window — and only then
// opens tokens and reads. It writes the report and prints the verdict.
func gateRun(ctx context.Context, o gateOptions, calendar *marketminute.Calendar, hooks gateHooks, now func() time.Time, getenv func(string) string, stdout io.Writer) error {
	pool := sourcepool.Pool(o.pool)
	if !pool.Valid() {
		return fmt.Errorf("gate: unknown pool %q", o.pool)
	}
	venue, err := gateVenue(pool, o.venue)
	if err != nil {
		return err
	}
	pools, build, err := gateCandidate(o, calendar, now, getenv)
	if err != nil {
		return err
	}
	if !slices.Contains(pools, pool) {
		return fmt.Errorf("gate: %s does not serve pool %s", o.source, pool)
	}
	from, to, err := gateWindow(calendar, pool, now())
	if err != nil {
		return err
	}
	var items []sourcepool.Item
	for _, symbol := range list(o.symbols) {
		item := sourcepool.Item{Pool: pool, Symbol: symbol, Venue: venue, From: from, To: to}
		if o.source == sourcepool.SourceKB {
			item.Class = o.kbClass
		}
		if err := item.Validate(); err != nil {
			return err
		}
		items = append(items, item)
	}
	if o.source == sourcepool.SourceKB {
		if err := kbchart.ValidateHeaders(getenv("KB_CHART_IP_ADDR"), getenv("KB_CHART_MAC_ADDR")); err != nil {
			return err
		}
	}
	openToken := hooks.openToken
	if openToken == nil {
		redis, err := charttokens.RedisFromEnv(getenv)
		if err != nil {
			if o.source == sourcepool.SourceKB {
				return fmt.Errorf("KB token configuration failed: stage=token_configuration error_class=invalid_token_cache_configuration: %w", err)
			}
			return err
		}
		openToken = func(name string) (charttokens.Source, error) {
			return charttokens.Open(name, redis, now, getenv)
		}
	}
	reference := hooks.reference
	if reference == nil {
		reference = gateReference
	}
	candidate := hooks.candidate
	if candidate == nil {
		candidate = func(token charttokens.Source) (sourcepool.Source, error) {
			return build(token), nil
		}
	}
	kisToken, err := openToken(sourcepool.SourceKIS)
	if err != nil {
		return err
	}
	ref, err := reference(kisToken, calendar, now, getenv)
	if err != nil {
		return err
	}
	var candToken charttokens.Source
	if o.source != sourcepool.SourceAlpaca {
		candToken, err = openToken(o.source)
		if err != nil {
			if o.source == sourcepool.SourceKB {
				return fmt.Errorf("KB token configuration failed: stage=token_configuration error_class=token_source_unavailable: %w", err)
			}
			return err
		}
	}
	cand, err := candidate(candToken)
	if err != nil {
		return err
	}
	limiter, err := sourcepool.NewLimiter([]sourcepool.Source{ref, cand}, ratebudget.Config{ResearchShare: 1})
	if err != nil {
		return err
	}
	report, err := (&sourcepool.Equivalence{Reference: ref, Candidate: cand, Limiter: limiter}).Run(ctx, pool, items)
	if err != nil {
		return err
	}
	if err := sourcepool.WriteReport(o.out, report); err != nil {
		return err
	}
	verdict := "failed"
	if report.Verdict == sourcepool.VerdictPass {
		verdict = "passed"
	}
	hint := report.OffsetHint
	if hint == "" {
		hint = "none"
	}
	fmt.Fprintf(stdout, "gate %s %s verdict=%s overlap=%d coverage=%.4f offset_hint=%s",
		report.Source, report.Pool, verdict, report.Overlap, report.Coverage, hint)
	if len(report.FetchErrors) > 0 {
		fmt.Fprintf(stdout, " fetch_errors=%s", strings.Join(report.FetchErrors, ";"))
	}
	fmt.Fprintln(stdout)
	return nil
}

func runGate(ctx context.Context, args []string, stdout, stderr io.Writer, now func() time.Time) error {
	o, err := parseGate(args, stderr)
	if errors.Is(err, flag.ErrHelp) {
		return nil
	}
	if err != nil {
		return err
	}
	raw, err := os.ReadFile(o.calendarPath)
	if err != nil {
		return errors.New("cannot read exchange calendar")
	}
	calendar, err := marketminute.LoadCalendar(raw)
	if err != nil {
		return err
	}
	return gateRun(ctx, o, calendar, gateHooks{}, now, os.Getenv, stdout)
}
