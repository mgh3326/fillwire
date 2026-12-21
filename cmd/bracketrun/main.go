package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/google/uuid"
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
	dryRun := flags.Bool("dry-run", false, "주문 없이 계획의 진입 대기 가능 여부만 출력합니다 (-send가 없으면 기본 동작)")
	resolveClaim := flags.String("resolve", "", "주문번호 없이 남은 미확정 클레임의 UUID. -order의 KIS 주문을 조회해 연결합니다")
	resolveOrder := flags.String("order", "", "-resolve에 연결할 KIS 주문번호")
	sendOrders := flags.Bool("send", false, "KIS 모의 주문을 보냅니다. [bracket] enabled = true도 필요합니다")
	plans := flags.String("plans", "", "Factortrail 응답 형식의 로컬 JSON 파일")
	config := flags.String("config", "", "TOML 설정 파일 (Factortrail 조회 기본값 fillwire.toml)")
	if err := flags.Parse(args); errors.Is(err, flag.ErrHelp) {
		flags.SetOutput(stdout)
		fmt.Fprintln(stdout, "사용법: bracketrun [-dry-run] [-plans FILE] [-config FILE]\n       bracketrun -send [-config FILE]\n       bracketrun -resolve CLAIM_ID -order ODNO [-config FILE]")
		flags.PrintDefaults()
		return 0
	} else if err != nil || flags.NArg() != 0 {
		fmt.Fprintln(stderr, "명령줄 옵션이 올바르지 않습니다. -h로 도움말을 확인하세요.")
		return 2
	}
	var resolve *resolution
	if *resolveClaim != "" || *resolveOrder != "" {
		claim, err := uuid.Parse(*resolveClaim)
		if err != nil || strings.Trim(*resolveOrder, "0123456789") != "" || strings.Trim(*resolveOrder, "0") == "" || *sendOrders {
			fmt.Fprintln(stderr, "-resolve에는 클레임 UUID와 숫자로 된 -order가 필요하며 -send와 함께 쓸 수 없습니다.")
			return 2
		}
		resolve = &resolution{claim: claim, order: *resolveOrder}
	}
	if *sendOrders || resolve != nil {
		if *dryRun || *plans != "" {
			fmt.Fprintln(stderr, "-send와 -resolve는 -dry-run 또는 -plans와 함께 쓸 수 없습니다.")
			return 2
		}
		if *config == "" {
			*config = "fillwire.toml"
		}
		cfg, err := loadConfig(*config)
		if err != nil {
			fmt.Fprintln(stderr, err)
			return 1
		}
		if cfg.Enabled {
			if err := send(ctx, cfg, resolve, slog.New(slog.NewTextHandler(stderr, nil))); err != nil {
				fmt.Fprintln(stderr, err)
				return 1
			}
			return 0
		}
		fmt.Fprintln(stderr, "[bracket] enabled = false이므로 주문을 보내지 않고 dry run으로 실행합니다.")
	}

	response, err := readPlans(ctx, *plans, *config)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	checkedAt := now()
	if len(response.Plans) == 0 {
		fmt.Fprintln(stdout, "검사할 브래킷 계획이 없습니다.")
	}
	for _, p := range response.Plans {
		if err := p.Refusal(checkedAt); err != nil {
			fmt.Fprintf(stdout, "refused plan_id=%q version=%d 계좌=%q: %s\n", p.ID, p.Version, p.Account, err)
			continue
		}
		fmt.Fprintf(stdout, "armed plan_id=%q version=%d 계좌=%q 종목=%q: 진입 대기 조건 충족\n",
			p.ID, p.Version, p.Account, p.Symbol)
	}
	return 0
}

func readPlans(ctx context.Context, path, config string) (bracketplan.Response, error) {
	if config == "" && path == "" {
		config = "fillwire.toml"
	}
	var cfg bracketConfig
	if config != "" {
		var err error
		cfg, err = loadConfig(config)
		if err != nil {
			return bracketplan.Response{}, err
		}
	}
	if path != "" {
		file, err := os.Open(path)
		if err != nil {
			return bracketplan.Response{}, errors.New("계획 파일을 읽을 수 없습니다")
		}
		defer file.Close()
		return bracketplan.Read(file)
	}
	client, err := cfg.client()
	if err != nil {
		return bracketplan.Response{}, err
	}
	return client.Approved(ctx, cfg.Account)
}
