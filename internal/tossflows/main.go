package tossflows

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
	"sync"
	"syscall"
	"time"

	"github.com/mgh3326/fillwire/internal/ctxwait"
	"github.com/mgh3326/fillwire/internal/exitcode"
	"github.com/mgh3326/fillwire/internal/jsonx"
	"github.com/mgh3326/fillwire/internal/quote"
	"github.com/mgh3326/fillwire/internal/ratebudget"
	"github.com/mgh3326/fillwire/internal/tokenfetch"
	"github.com/mgh3326/fillwire/internal/tossapi"
)

const writerDSNEnv = "FILLWIRE_MARKETDATA_DSN"

type options struct {
	mode, gateway, gatewayTokenEnv, calendarPath, dsnEnv string
}

func parseOptions(args []string, stderr io.Writer) (options, error) {
	var o options
	flags := flag.NewFlagSet("toss-flows", flag.ContinueOnError)
	flags.SetOutput(stderr)
	flags.StringVar(&o.mode, "mode", "dry", "dry (print changes) or write (append to PostgreSQL)")
	flags.StringVar(&o.gateway, "gatewayd-url", "", "gatewayd base URL for Toss token fetch")
	flags.StringVar(&o.gatewayTokenEnv, "gatewayd-token-env", "", "environment variable holding the gatewayd bearer credential")
	flags.StringVar(&o.calendarPath, "calendar", "", "JSON object of XKRX dates mapped to trading status")
	flags.StringVar(&o.dsnEnv, "dsn-env", writerDSNEnv, "environment variable holding the at_marketdata_writer DSN")
	if err := flags.Parse(args); err != nil {
		return o, err
	}
	if flags.NArg() != 0 || (o.mode != "dry" && o.mode != "write") {
		return o, errors.New("expected -mode dry|write and no positional arguments")
	}
	return o, nil
}

// Run is the standalone collector command.
func Run(args []string, stdout, stderr io.Writer) int {
	o, err := parseOptions(args, stderr)
	if errors.Is(err, flag.ErrHelp) {
		return 0
	}
	if err != nil {
		fmt.Fprintln(stderr, err)
		return exitcode.Config
	}
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	if err := run(ctx, o, os.Getenv, stdout, stderr); err != nil {
		fmt.Fprintln(stderr, "toss-flows:", err)
		return exitcode.Config
	}
	return 0
}

func run(ctx context.Context, o options, getenv func(string) string, stdout, stderr io.Writer) error {
	var dsn string
	if o.mode == "write" {
		dsn = getenv(o.dsnEnv)
		if strings.TrimSpace(dsn) == "" {
			return errors.New("write mode requires the configured writer DSN environment variable")
		}
		if o.calendarPath == "" {
			return errors.New("write mode requires -calendar")
		}
	}
	if strings.TrimSpace(o.gateway) == "" || strings.TrimSpace(o.gatewayTokenEnv) == "" {
		return errors.New("-gatewayd-url and -gatewayd-token-env are required")
	}
	fetcher, err := tokenfetch.NewClient(o.gateway, getenv(o.gatewayTokenEnv))
	if err != nil {
		return fmt.Errorf("gatewayd fetch configuration: %w", err)
	}
	token, err := quote.NewFetchedToken(fetcher, nil)
	if err != nil {
		return err
	}
	calendar, err := loadCalendar(o.calendarPath)
	if err != nil {
		return err
	}
	var target sink
	if o.mode == "write" {
		store, err := openWriter(ctx, dsn)
		if err != nil {
			return err
		}
		defer store.close()
		target = store
	} else {
		target = &drySink{
			out: json.NewEncoder(stdout), investorSeen: make(map[investorKey]bool),
			treeSeen: make(map[string]bool), rankingHash: make(map[string]string),
		}
	}
	rank, sectors, sectorRank, err := clients(tokenSource(token.Token))
	if err != nil {
		return err
	}
	log := &lockedWriter{out: stderr}
	c := collector{investors: rank, rankings: sectorRank, sink: target, calendar: calendar,
		now: time.Now, stderr: log, failures: make(map[string]uint64)}
	tree := collector{sectors: sectors, sink: target, now: time.Now, stderr: log, failures: make(map[string]uint64)}
	var loops sync.WaitGroup
	loops.Go(func() {
		tree.stepTree(ctx, time.Now())
		minuteLoop(ctx, tree.stepTree)
	})
	minuteLoop(ctx, c.step)
	loops.Wait()
	return nil
}

type lockedWriter struct {
	mu  sync.Mutex
	out io.Writer
}

func (w *lockedWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.out.Write(p)
}

func minuteLoop(ctx context.Context, step func(context.Context, time.Time)) {
	for ctx.Err() == nil {
		// Recompute from wall time after each cycle. A stalled response never
		// causes a burst of catch-up requests.
		next := time.Now().Truncate(time.Minute).Add(time.Minute)
		timer := time.NewTimer(time.Until(next))
		select {
		case <-timer.C:
			if ctx.Err() == nil {
				step(ctx, time.Now())
			}
		case <-ctx.Done():
			timer.Stop()
			return
		}
	}
}

func loadCalendar(path string) (map[string]bool, error) {
	if path == "" {
		return nil, nil
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read XKRX calendar: %w", err)
	}
	var input map[string]*bool
	if err := jsonx.DecodeStrict(raw, &input); err != nil || len(input) == 0 {
		return nil, errors.New("XKRX calendar must contain explicit date statuses")
	}
	calendar := make(map[string]bool, len(input))
	for date, trading := range input {
		_, err := time.Parse(time.DateOnly, date)
		if err != nil || trading == nil {
			return nil, fmt.Errorf("invalid XKRX calendar entry %q", date)
		}
		calendar[date] = *trading
	}
	return calendar, nil
}

type tokenSource func(context.Context) (string, error)

func (get tokenSource) AccessToken(ctx context.Context) (string, error) { return get(ctx) }

type groupBudget struct {
	limiter *ratebudget.Limiter
	key     ratebudget.Key
}

func (b groupBudget) Wait(ctx context.Context) error {
	for ctx.Err() == nil {
		err := b.limiter.Acquire(b.key)
		var refusal *ratebudget.Refusal
		if !errors.As(err, &refusal) || refusal.RetryAfter <= 0 {
			return err
		}
		if err := ctxwait.Sleep(ctx, refusal.RetryAfter); err != nil {
			return err
		}
	}
	return ctx.Err()
}

func clients(token tossapi.TokenProvider) (investors, sectors, rankings *tossapi.FlowClient, err error) {
	const provider, account = "toss", "live-readonly"
	const investorGroup = "RANKING|/api/v1/rankings/investor-trading"
	// The tree and every constituent request spend from the same group.
	const treeGroup = "SECTOR|/api/v1/sectors"
	const rankingGroup = "SECTOR_RANKING|/api/v1/sectors/rankings"
	// Four per second with no burst leaves headroom below each official 5/s ceiling.
	limit := ratebudget.Limit{Rate: 4, Burst: 1}
	budget, err := ratebudget.New(ratebudget.Config{
		ResearchShare: 1,
		Providers: []ratebudget.Provider{
			{Name: provider, AccountRef: account, Limit: ratebudget.Limit{Rate: 12, Burst: 3},
				Endpoints: []ratebudget.Endpoint{
					{Name: investorGroup, Limit: limit}, {Name: treeGroup, Limit: limit}, {Name: rankingGroup, Limit: limit},
				}},
		},
	})
	if err != nil {
		return nil, nil, nil, err
	}
	client := func(group string) *tossapi.FlowClient {
		key := ratebudget.Key{Provider: provider, AccountRef: account, Endpoint: group}
		return tossapi.NewFlowClient(token, tossapi.WithLimiter(groupBudget{budget, key}))
	}
	return client(investorGroup), client(treeGroup), client(rankingGroup), nil
}
