package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/mgh3326/fillwire/internal/bracketexec"
	"github.com/mgh3326/fillwire/internal/bracketplan"
)

func main() {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	os.Exit(run(ctx, os.Args[1:], os.Stdout, os.Stderr, time.Now))
}

func run(ctx context.Context, args []string, stdout, stderr io.Writer, now func() time.Time) int {
	flags := flag.NewFlagSet("bracketrun", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	dryRun := flags.Bool("dry-run", false, "계획을 검증하고 진입 대기 가능 여부를 출력합니다")
	plans := flags.String("plans", "", "Factortrail 응답 형식의 로컬 JSON 파일")
	config := flags.String("config", "", "TOML 설정 파일 (Factortrail 조회 기본값 fillwire.toml)")
	if err := flags.Parse(args); errors.Is(err, flag.ErrHelp) {
		flags.SetOutput(stdout)
		fmt.Fprintln(stdout, "사용법: bracketrun -dry-run [-plans FILE] [-config FILE]")
		flags.PrintDefaults()
		return 0
	} else if err != nil || flags.NArg() != 0 {
		fmt.Fprintln(stderr, "명령줄 옵션이 올바르지 않습니다. -h로 도움말을 확인하세요.")
		return 2
	}
	if !*dryRun {
		fmt.Fprintln(stderr, "이 버전에서는 -dry-run이 필요합니다.")
		return 2
	}

	list, dsnEnv, err := planSource(*plans, *config)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	var decisions []bracketexec.Decision
	var ends []bracketexec.End
	if dsnEnv != "" {
		decisions, ends, err = journalPlans(ctx, os.Getenv(dsnEnv), list, now)
	} else {
		var listed []bracketplan.Plan
		listed, err = list(ctx)
		decisions, _ = bracketexec.Evaluate(listed, nil, now())
	}
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	printDecisions(stdout, decisions, ends)
	return 0
}

func printDecisions(stdout io.Writer, decisions []bracketexec.Decision, ends []bracketexec.End) {
	if len(decisions) == 0 {
		fmt.Fprintln(stdout, "검사할 브래킷 계획이 없습니다.")
	}
	for _, d := range decisions {
		if d.Refusal != nil {
			fmt.Fprintf(stdout, "refused plan_id=%q version=%d 계좌=%q: %s\n", d.Source.ID, d.Source.Version, d.Source.Account, d.Refusal)
			continue
		}
		when := "정규장에"
		if d.Plan.Trigger == "ask_at_or_below" {
			when = fmt.Sprintf("매도호가가 %d원 이하일 때", d.Plan.Entry)
		}
		fmt.Fprintf(stdout, "armed plan_id=%q version=%d 계좌=%q 종목=%q sha256=%s: 전송하지 않음. %s 매수 %d주 지정가 %d원, 체결 뒤 목표 매도 %d원, 매수호가 %d원 이하이면 손절\n",
			d.Source.ID, d.Source.Version, d.Source.Account, d.Plan.Symbol, d.SHA256, when, d.Plan.Quantity, d.Plan.Entry, d.Plan.Target, d.Plan.Stop)
	}
	for _, end := range ends {
		fmt.Fprintf(stdout, "ended plan_id=%q version=%d: 진입 없이 종료 (%s)\n", end.Plan.ID, end.Plan.Version, end.Kind)
	}
}

// planSource also returns the journal DSN's variable name. A local file is not
// the approved list, so it never selects a journal.
func planSource(path, config string) (planList, string, error) {
	if config == "" && path == "" {
		config = "fillwire.toml"
	}
	var cfg bracketConfig
	if config != "" {
		var err error
		cfg, err = loadConfig(config)
		if err != nil {
			return nil, "", err
		}
	}
	if path != "" {
		return func(context.Context) ([]bracketplan.Plan, error) {
			file, err := os.Open(path)
			if err != nil {
				return nil, errors.New("계획 파일을 읽을 수 없습니다")
			}
			defer file.Close()
			response, err := bracketplan.Read(file)
			return response.Plans, err
		}, "", nil
	}
	client, err := cfg.client()
	if err != nil {
		return nil, "", err
	}
	return func(ctx context.Context) ([]bracketplan.Plan, error) {
		response, err := client.Approved(ctx, cfg.Account)
		return response.Plans, err
	}, cfg.JournalDSNEnv, nil
}
