package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/mgh3326/fillwire/internal/bookfeed"
	"github.com/mgh3326/fillwire/internal/bracketexec"
	"github.com/mgh3326/fillwire/internal/bracketjournal"
	"github.com/mgh3326/fillwire/internal/bracketplan"
	"github.com/mgh3326/fillwire/internal/ctxwait"
	"github.com/mgh3326/fillwire/internal/gokis/kis"
	"github.com/mgh3326/fillwire/internal/gokis/kis/ws"
	"github.com/mgh3326/fillwire/internal/kismockedge"
	"github.com/mgh3326/fillwire/internal/kismockread"
	"github.com/mgh3326/fillwire/internal/kismockws"
	"github.com/mgh3326/fillwire/internal/kisread"
	"github.com/mgh3326/fillwire/internal/marketminute"
	"github.com/mgh3326/fillwire/internal/netpolicy"
	"github.com/mgh3326/fillwire/internal/reader"
	"github.com/redis/go-redis/v9"
)

const (
	passEvery = time.Second
	// planTimeout keeps a slow Factortrail from delaying the stop watch.
	planTimeout = 2 * time.Second
	// A dropped socket is replaced at once; any other failure waits longer.
	feedRelink = time.Second
	feedRetry  = 30 * time.Second
	// journalLock is the Postgres advisory lock that keeps one sender per
	// journal. It lasts as long as the connection that writes the claims.
	journalLock = 9561
)

// resolution names the KIS order of one unanswered claim.
type resolution struct {
	claim uuid.UUID
	order string
}

// send runs approved plans until ctx ends, or applies one resolution. Every collaborator is the KIS mock
// one: the order host, its token and the websocket endpoint are all pinned.
func send(ctx context.Context, cfg bracketConfig, resolve *resolution, logger *slog.Logger) error {
	plans, err := cfg.client()
	if err != nil {
		return err
	}
	if cfg.CalendarFile == "" || strings.TrimSpace(cfg.HTSID) == "" || cfg.JournalDSNEnv == "" {
		return errors.New("-send에는 [bracket] calendar_file, hts_id, journal_dsn_env가 필요합니다")
	}
	raw, err := os.ReadFile(cfg.CalendarFile)
	if err != nil {
		return errors.New("KRX 휴장일 파일을 읽을 수 없습니다")
	}
	calendar, err := marketminute.LoadCalendar(raw)
	if err != nil {
		return errors.New("KRX 휴장일 파일이 올바르지 않습니다")
	}
	mock, safeErr := kismockread.ConfigFromEnv(os.Getenv)
	if safeErr != nil {
		return errors.New("KIS 모의 환경 변수가 없거나 올바르지 않습니다: " + string(safeErr.Code))
	}
	if err := netpolicy.ValidateRedisURL(mock.RedisURL); err != nil {
		return errors.New("REDIS_URL이 전송 정책에 맞지 않습니다")
	}
	options, err := redis.ParseURL(mock.RedisURL)
	if err != nil {
		return errors.New("REDIS_URL이 올바르지 않습니다")
	}
	cache := redis.NewClient(options)
	defer cache.Close()

	orders, err := orderReader(mock, cache)
	if err != nil {
		return err
	}
	feed := fillFeed{htsID: cfg.HTSID, dialer: ws.NewDialer(), relink: feedRelink, retry: feedRetry, logger: logger,
		approval: func() (ws.ApprovalKeyProvider, error) { return approvalProvider(mock, cache, logger) }}
	_, err = feed.approval() // refuse bad settings before opening the journal
	if err != nil {
		return err
	}
	db, err := openJournal(ctx, os.Getenv(cfg.JournalDSNEnv))
	if err != nil {
		return err
	}
	defer func() {
		closeCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		db.Close(closeCtx)
	}()

	journal := bracketjournal.NewJournal(db)
	if err := journal.BindAccount(ctx, accountDigest(mock.AccountNo)); err != nil {
		return err
	}

	runner := bracketexec.NewRunner(bracketexec.Config{
		Plans: func(ctx context.Context) ([]bracketplan.Plan, error) {
			ctx, cancel := context.WithTimeout(ctx, planTimeout)
			defer cancel()
			response, err := plans.Approved(ctx, cfg.Account)
			return response.Plans, err
		},
		Journal: journal,
		Book: func(ctx context.Context, symbol string) (bookfeed.Snapshot, bool, error) {
			return bookfeed.Latest(ctx, cache, symbol)
		},
		Books: func(ctx context.Context, symbol, id string, limit int64) ([]bookfeed.Snapshot, string, bool, error) {
			return bookfeed.After(ctx, cache, symbol, id, limit)
		},
		BookStart: func(ctx context.Context, symbol string, since time.Time) (string, error) {
			return bookfeed.Before(ctx, cache, symbol, since, bracketexec.QuoteMaxAge)
		},
		Broker: kismockedge.KISMockBroker{
			LoadConfig: func() (kismockread.Config, string) { return mock, "" },
			Tokens:     kismockedge.RedisCachedTokenLoader{},
		},
		Orders: orders, Calendar: calendar, AutoStop: cfg.AutoStop, Logger: logger,
	})
	if resolve != nil {
		return runner.Resolve(ctx, resolve.claim, resolve.order)
	}
	logger.Warn("KIS 모의 브래킷 주문 전송을 시작합니다", "account", cfg.Account, "auto_stop", cfg.AutoStop)

	runCtx, stop := context.WithCancel(ctx)
	feedDone := make(chan struct{})
	go func() {
		defer close(feedDone)
		feed.runner = runner
		feed.run(runCtx)
	}()
	ticker := time.NewTicker(passEvery)
	defer ticker.Stop()
	err = runner.Run(runCtx, ticker.C)
	stop()
	<-feedDone
	return err
}

// fillFeed keeps the fill-notice session up. The runner works without it, on
// slower readbacks and with no new entries, so a failure is retried here
// instead of leaving open positions unwatched.
type fillFeed struct {
	htsID string
	// approval makes a provider for one session. A provider remembers its
	// first failure for good, so a reused one would end every later session.
	approval      func() (ws.ApprovalKeyProvider, error)
	dialer        ws.Dialer
	relink, retry time.Duration
	runner        *bracketexec.Runner
	logger        *slog.Logger
}

func (f fillFeed) run(ctx context.Context) {
	for ctx.Err() == nil {
		approval, err := f.approval()
		if err == nil {
			err = kismockws.RunFills(ctx, kismockws.FillsConfig{HTSID: f.htsID, Approval: approval, Dialer: f.dialer, Logger: f.logger,
				OnConnected:    func() { f.runner.SetFeed(true) },
				OnDisconnected: func() { f.runner.SetFeed(false) }, OnFill: f.runner.OnFill})
		}
		f.runner.SetFeed(false)
		if ctx.Err() != nil {
			return
		}
		f.logger.Error("KIS 모의 체결 통보 연결이 끝났습니다. 새 진입을 보류하고 다시 연결합니다", "error", err)
		wait := f.retry
		if errors.Is(err, kismockws.ErrFillsLost) {
			wait = f.relink
		}
		if ctxwait.Sleep(ctx, wait) != nil {
			return
		}
	}
}

func openJournal(ctx context.Context, dsn string) (*pgx.Conn, error) {
	config, err := pgx.ParseConfig(dsn)
	if err != nil || dsn == "" {
		return nil, errors.New("실행 저널 DSN이 없거나 올바르지 않습니다")
	}
	config.RuntimeParams["application_name"] = "fillwire-bracketrun"
	db, err := pgx.ConnectConfig(ctx, config)
	if err != nil {
		return nil, errors.New("실행 저널 DB에 연결할 수 없습니다")
	}
	var locked bool
	if err := db.QueryRow(ctx, "SELECT pg_try_advisory_lock($1)", int64(journalLock)).Scan(&locked); err != nil || !locked {
		db.Close(ctx)
		return nil, errors.New("다른 bracketrun이 이 실행 저널을 사용 중이거나 잠금을 확인할 수 없습니다")
	}
	return db, nil
}

func orderReader(mock kismockread.Config, cache *redis.Client) (bracketexec.OrderReader, error) {
	account, product, ok := splitAccount(mock.AccountNo)
	if !ok {
		return nil, errors.New("KIS 모의 계좌번호 형식이 올바르지 않습니다")
	}
	key, err := kisread.AccessTokenKey(true, mock.BaseURL, mock.AppKey)
	if err != nil {
		return nil, errors.New("KIS 모의 토큰 키를 만들 수 없습니다")
	}
	cached, err := kisread.NewCachedToken(cache, key)
	if err != nil {
		return nil, err
	}
	client := &kisread.Client{Mock: true, AppKey: mock.AppKey, AppSecret: mock.AppSecret,
		HTTP: &http.Client{Timeout: 5 * time.Second, Transport: &http.Transport{}}, // no ambient proxy sees the credentials
		Token: func() string {
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			token, _ := cached.Token(ctx) // an empty token refuses the read
			return token
		}}
	return bracketexec.NewOrderReader(client, account, product), nil
}

// splitAccount accepts the forms kismockread.ConfigFromEnv has validated:
// 8 digits (product 01), 10 digits, or 8-2.
func splitAccount(raw string) (string, string, bool) {
	digits := strings.Replace(strings.TrimSpace(raw), "-", "", 1)
	switch len(digits) {
	case 8:
		return digits, "01", true
	case 10:
		return digits[:8], digits[8:], true
	}
	return "", "", false
}

// accountDigest identifies the account in the journal without storing it.
func accountDigest(raw string) string {
	account, product, _ := splitAccount(raw)
	sum := sha256.Sum256([]byte("kis_mock:" + account + "-" + product))
	return hex.EncodeToString(sum[:])
}

type approvalIssuer struct{ client *kis.Client }

func (i approvalIssuer) Issue(ctx context.Context) (string, error) {
	result, err := i.client.IssueApprovalKey(ctx)
	if err != nil || result.ApprovalKey == "" {
		return "", reader.ErrApprovalUnavailable
	}
	return result.ApprovalKey, nil
}

// approvalProvider shares the mock approval key in Redis with the other mock
// websocket users, as fillwire kis-mock-ws does.
func approvalProvider(mock kismockread.Config, cache *redis.Client, logger *slog.Logger) (*reader.ApprovalProvider, error) {
	client, err := kis.NewClient(kis.Config{Host: kis.HostVTS, AppKey: mock.AppKey, AppSecret: mock.AppSecret,
		RequestTimeout: reader.ApprovalIssueTimeout})
	if err != nil {
		return nil, errors.New("KIS 모의 클라이언트 설정이 올바르지 않습니다")
	}
	return reader.NewApprovalProviderConfig(cache, approvalIssuer{client}, "", "mock", reader.DefaultRefreshMargin, logger)
}
