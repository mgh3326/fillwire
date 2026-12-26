package main

import (
	"context"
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
	"github.com/mgh3326/fillwire/internal/bracketexec"
	"github.com/mgh3326/fillwire/internal/bracketjournal"
	"github.com/mgh3326/fillwire/internal/bracketplan"
	"github.com/mgh3326/fillwire/internal/ctxwait"
	"github.com/mgh3326/fillwire/internal/exitcode"
	"github.com/mgh3326/fillwire/internal/marketminute"
)

func main() {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	os.Exit(run(ctx, os.Args[1:], os.Stdout, os.Stderr, time.Now))
}

func run(ctx context.Context, args []string, stdout, stderr io.Writer, now func() time.Time) int {
	flags := flag.NewFlagSet("bracketrun", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	dryRun := flags.Bool("dry-run", false, "계획과 호가를 검증하고 주문 없이 판정을 출력합니다")
	send := flags.Bool("send", false, "승인된 KIS 모의 브래킷을 전송하고 조회합니다")
	var resolveClaim, orderNo string
	flags.StringVar(&resolveClaim, "reconcile", "", "주문번호가 없는 미확정 클레임 UUID")
	flags.StringVar(&orderNo, "order-number", "", "운영자가 확인한 KIS 모의 주문번호")
	plans := flags.String("plans", "", "Factortrail 응답 형식의 로컬 JSON 파일")
	loop := flags.Bool("loop", false, "Factortrail 조회와 모의 판정을 반복합니다")
	config := flags.String("config", "", "TOML 설정 파일 (Factortrail 조회 기본값 fillwire.toml)")
	if err := flags.Parse(args); errors.Is(err, flag.ErrHelp) {
		flags.SetOutput(stdout)
		fmt.Fprintln(stdout, "사용법: bracketrun -dry-run [-plans FILE | -loop] [-config FILE]")
		fmt.Fprintln(stdout, "        bracketrun -send [-config FILE]")
		fmt.Fprintln(stdout, "        bracketrun -reconcile CLAIM -order-number NUMBER [-config FILE]")
		flags.PrintDefaults()
		return 0
	} else if err != nil || flags.NArg() != 0 {
		fmt.Fprintln(stderr, "명령줄 옵션이 올바르지 않습니다. -h로 도움말을 확인하세요.")
		return exitcode.Usage
	}
	recovering := false
	flags.Visit(func(f *flag.Flag) {
		if f.Name == "reconcile" || f.Name == "order-number" {
			recovering = true
		}
	})
	if recovering {
		id, err := uuid.Parse(resolveClaim)
		if *dryRun || *send || *plans != "" || *loop || err != nil || id == uuid.Nil || !validResolutionNumber(orderNo) {
			fmt.Fprintln(stderr, "-reconcile CLAIM과 숫자 -order-number NUMBER를 함께 지정해야 합니다.")
			return exitcode.Usage
		}
		if *config == "" {
			*config = "fillwire.toml"
		}
		cfg, err := loadConfig(*config)
		if err == nil {
			err = runSend(ctx, cfg, nil, &reconciliation{claim: id, number: orderNo}, now, stdout)
		}
		if err != nil {
			fmt.Fprintln(stderr, err)
			return exitcode.Failure
		}
		return 0
	}
	if *dryRun == *send {
		fmt.Fprintln(stderr, "-dry-run, -send, -reconcile 중 하나가 필요합니다.")
		return exitcode.Usage
	}

	if *loop && *plans != "" {
		fmt.Fprintln(stderr, "-loop와 -plans는 함께 지정할 수 없습니다.")
		return exitcode.Usage
	}
	if *send && (*plans != "" || *loop) {
		fmt.Fprintln(stderr, "-send는 -plans 또는 -loop와 함께 지정할 수 없습니다.")
		return exitcode.Usage
	}
	list, cfg, err := planSource(*plans, *config)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return exitcode.Failure
	}
	if *send {
		if err := runSend(ctx, cfg, list, nil, now, stdout); err != nil && !errors.Is(err, context.Canceled) {
			fmt.Fprintln(stderr, err)
			return exitcode.Failure
		}
		return 0
	}

	var read quoteReader
	var calendar *marketminute.Calendar
	if *plans == "" {
		read, calendar, err = cfg.quoteSource(os.Getenv)
		if err != nil {
			fmt.Fprintln(stderr, err)
			return exitcode.Failure
		}
	}
	var dsn string
	if cfg.JournalDSNEnv != "" {
		dsn = os.Getenv(cfg.JournalDSNEnv)
		if dsn == "" {
			fmt.Fprintln(stderr, "실행 저널 DSN이 없습니다")
			return exitcode.Failure
		}
	}
	for {
		var decisions []bracketexec.Decision
		var ends []bracketexec.End
		var previews []bracketjournal.Preview
		if dsn != "" {
			decisions, ends, previews, err = journalPlans(ctx, dsn, list, read, calendar, now)
		} else {
			var response bracketplan.Response
			response, err = list(ctx)
			if err == nil {
				decisions, _ = bracketexec.Evaluate(response.Plans, nil, now())
				previews, err = previewPlans(ctx, decisions, read, calendar, now)
			}
		}
		if err != nil {
			if ctx.Err() != nil && *loop {
				return 0
			}
			fmt.Fprintln(stderr, err)
			return exitcode.Failure
		}
		printDecisions(stdout, decisions, ends, previews)
		if !*loop || ctxwait.Sleep(ctx, time.Second) != nil {
			return 0
		}
	}
}

func printDecisions(stdout io.Writer, decisions []bracketexec.Decision, ends []bracketexec.End, previews []bracketjournal.Preview) {
	if len(decisions) == 0 {
		fmt.Fprintln(stdout, "검사할 브래킷 계획이 없습니다.")
	}
	for _, d := range decisions {
		if d.Refusal != nil && !d.Claimed {
			fmt.Fprintf(stdout, "refused plan_id=%q version=%d 계좌=%q: %s\n", d.Source.ID, d.Source.Version, d.Source.Account, d.Refusal)
			continue
		}
		p := previews[0]
		previews = previews[1:]
		if d.Claimed {
			fmt.Fprintf(stdout, "wait plan_id=%q version=%d reason=%s: 전송하지 않음\n",
				p.PlanID, p.Version, p.Reason)
			continue
		}
		fmt.Fprintf(stdout, "%s plan_id=%q version=%d 계좌=%q 종목=%q sha256=%s reason=%s",
			p.Kind, d.Source.ID, d.Source.Version, d.Source.Account, d.Plan.Symbol, d.SHA256, p.Reason)
		if p.QuoteAt != nil {
			fmt.Fprintf(stdout, " quote_at=%s bid=%d ask=%d", p.QuoteAt.Format(time.RFC3339Nano), p.Bid, p.Ask)
		}
		fmt.Fprintf(stdout, " target_price=%d stop_price=%d", p.TargetPrice, p.StopPrice)
		if p.Quantity != 0 {
			fmt.Fprintf(stdout, " quantity=%d price=%d", p.Quantity, p.Price)
		}
		fmt.Fprintln(stdout, ": 전송하지 않음")
	}
	for _, end := range ends {
		fmt.Fprintf(stdout, "ended plan_id=%q version=%d: 진입 없이 종료 (%s)\n", end.Plan.ID, end.Plan.Version, end.Kind)
	}
}

// A local file is never an approved list and cannot select live I/O settings.
func planSource(path, config string) (planList, bracketConfig, error) {
	if config == "" && path == "" {
		config = "fillwire.toml"
	}
	var cfg bracketConfig
	if config != "" {
		var err error
		cfg, err = loadConfig(config)
		if err != nil {
			return nil, bracketConfig{}, err
		}
	}
	if path != "" {
		return func(context.Context) (bracketplan.Response, error) {
			file, err := os.Open(path)
			if err != nil {
				return bracketplan.Response{}, errors.New("계획 파일을 읽을 수 없습니다")
			}
			defer file.Close()
			return bracketplan.Read(file)
		}, bracketConfig{}, nil
	}
	client, err := cfg.client()
	if err != nil {
		return nil, bracketConfig{}, err
	}
	return func(ctx context.Context) (bracketplan.Response, error) {
		return client.Approved(ctx, cfg.Account)
	}, cfg, nil
}

func validResolutionNumber(number string) bool {
	return number != "" && len(number) <= 10 && strings.Trim(number, "0") != "" &&
		strings.IndexFunc(number, func(c rune) bool { return c < '0' || c > '9' }) < 0
}
