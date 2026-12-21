package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/mgh3326/fillwire/internal/bracketexec"
	"github.com/mgh3326/fillwire/internal/bracketjournal"
	"github.com/mgh3326/fillwire/internal/bracketplan"
	"github.com/mgh3326/fillwire/internal/kismockedge"
	"github.com/mgh3326/fillwire/internal/kismockread"
	"github.com/mgh3326/fillwire/internal/kisread"
	"github.com/mgh3326/fillwire/internal/marketminute"
)

type sendJournal struct {
	*bracketjournal.Journal
	db     *pgx.Conn
	list   planList
	now    func() time.Time
	digest string
}

func (j sendJournal) Reserve(ctx context.Context, key bracketjournal.ClaimKey, target uuid.UUID, sha string, validUntil time.Time, payload json.RawMessage) (bracketjournal.Claim, error) {
	var claim bracketjournal.Claim
	tx, err := beginJournal(ctx, j.db)
	if err != nil {
		return claim, err
	}
	defer rollbackJournal(ctx, tx)
	if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock($1)", bracketjournal.EvaluationLock); err != nil {
		return claim, errors.New("실행 저널을 잠글 수 없습니다")
	}
	if key.Leg == bracketjournal.Entry {
		// A pass can spend time on many other plans. Re-read the full approval
		// list inside the claim transaction before committing an entry.
		listCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		response, err := j.list(listCtx)
		cancel()
		if err != nil {
			return claim, bracketjournal.ErrIneligibleClaim
		}
		if !stillApproved(response, key.Plan, sha, j.now()) {
			return claim, bracketjournal.ErrIneligibleClaim
		}
	}
	allowed, err := bracketjournal.MayClaim(ctx, tx, key, sha, validUntil)
	if err != nil {
		return claim, err
	}
	if !allowed {
		return claim, bracketjournal.ErrIneligibleClaim
	}
	bound := bracketjournal.NewJournal(tx)
	if err := bound.BindAccount(ctx, j.digest); err != nil {
		return claim, err
	}
	store := bound.Store
	if key.Leg == bracketjournal.Cancel {
		claim, err = store.InsertCancelClaim(ctx, key.Plan, key.Sequence, target, payload)
	} else {
		claim, err = store.InsertClaim(ctx, key, payload)
	}
	if err != nil {
		return bracketjournal.Claim{}, err
	}
	if err := tx.Commit(ctx); err != nil {
		return bracketjournal.Claim{}, errors.New("주문 클레임 커밋을 확인할 수 없습니다")
	}
	return claim, nil
}

func stillApproved(response bracketplan.Response, key bracketjournal.PlanKey, sha string, at time.Time) bool {
	if validatePageTimes(response, at) != nil {
		return false
	}
	decisions, _ := bracketexec.Evaluate(response.Plans, nil, at)
	for _, d := range decisions {
		if d.Refusal == nil && d.Plan.Key == key && d.SHA256 == sha {
			return true
		}
	}
	return false
}

func (j sendJournal) Load(ctx context.Context) (bracketjournal.Snapshot, error) {
	ctx, cancel := context.WithTimeout(ctx, journalTimeout)
	defer cancel()
	return j.Journal.Load(ctx)
}

func (j sendJournal) approved(ctx context.Context, list planList, now func() time.Time) (bracketexec.ApprovedList, error) {
	ctx, cancel := context.WithTimeout(ctx, journalTimeout)
	defer cancel()
	tx, err := beginJournal(ctx, j.db)
	if err != nil {
		return bracketexec.ApprovedList{}, err
	}
	listed := make(map[bracketjournal.PlanKey]string)
	decisions, _, err := evaluateRecorded(ctx, tx, func(ctx context.Context) (bracketplan.Response, error) {
		ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
		defer cancel()
		result, err := list(ctx)
		if err != nil {
			return result, err
		}
		for _, wire := range result.Plans {
			plan, err := bracketexec.ParsePlan(wire)
			if err != nil || wire.Refusal(now()) != nil {
				continue
			}
			sha, err := wire.SHA256()
			if err != nil {
				return result, err
			}
			if prev, exists := listed[plan.Key]; exists && prev != sha {
				listed[plan.Key] = ""
			} else {
				listed[plan.Key] = sha
			}
		}
		return result, nil
	}, now)
	// An approved superseding version blocks the old entry but leaves exits active.
	newest := make(map[uuid.UUID]int64)
	for key := range listed {
		newest[key.ID] = max(newest[key.ID], key.Version)
	}
	for key := range listed {
		if newest[key.ID] != key.Version {
			delete(listed, key)
		}
	}
	return bracketexec.ApprovedList{Decisions: decisions, Listed: listed}, err
}

type reconciliation struct {
	claim  uuid.UUID
	number string
}

func runSend(ctx context.Context, cfg bracketConfig, list planList, recovery *reconciliation, now func() time.Time, out io.Writer) error {
	if !cfg.Enabled || !cfg.SendEnabled || cfg.Account != bracketplan.MockAccount {
		return errors.New("모의 실행 저널에는 kis_mock의 [bracket] enabled = true와 send_enabled = true가 필요합니다")
	}
	if cfg.JournalDSNEnv == "" {
		return errors.New("[bracket] journal_dsn_env가 필요합니다")
	}
	var calendar *marketminute.Calendar
	if recovery == nil {
		if cfg.CalendarFile == "" {
			return errors.New("-send에는 [bracket] calendar_file이 필요합니다")
		}
		var err error
		calendar, err = cfg.calendar()
		if err != nil {
			return err
		}
	}
	mock, configErr := kismockread.ConfigFromEnv(os.Getenv)
	if configErr != nil {
		return errors.New("KIS 모의 주문 설정이 없거나 올바르지 않습니다")
	}
	// Quotes and order history share the app-key-specific mock access-token
	// cache and GET budget. Send mode has no websocket approval-key dependency.
	reader, err := kisread.NewMockOrderbookClient(mock.AppKey, mock.AppSecret, mock.RedisURL)
	if err != nil {
		return err
	}
	account := strings.Replace(strings.TrimSpace(mock.AccountNo), "-", "", 1)
	product := "01"
	if len(account) == 10 {
		account, product = account[:8], account[8:]
	}
	if len(account) != 8 {
		return errors.New("KIS 모의 계좌번호 형식이 올바르지 않습니다")
	}

	setup, cancel := context.WithTimeout(ctx, journalTimeout)
	defer cancel()
	db, err := openJournal(setup, os.Getenv(cfg.JournalDSNEnv))
	if err != nil {
		return err
	}
	defer closeJournal(ctx, db)
	if err := bracketjournal.Lock(setup, db); err != nil {
		return err
	}
	accountHash := sha256.Sum256([]byte("kis_mock:" + account + "-" + product))
	journal := sendJournal{Journal: bracketjournal.NewJournal(db), db: db, list: list, now: now, digest: hex.EncodeToString(accountHash[:])}
	if err := journal.CheckAccount(setup, journal.digest); err != nil {
		return err
	}
	logger := slog.New(slog.NewTextHandler(out, nil))
	runner := bracketexec.Runner{Journal: journal, Now: now, Logger: logger,
		Orders: bracketexec.NewOrderReader(reader, account, product)}
	if recovery != nil {
		if err := runner.Reconcile(ctx, recovery.claim, recovery.number); err != nil {
			return err
		}
		fmt.Fprintln(out, "KIS 주문 조회 결과를 미확정 클레임에 연결했습니다.")
		return nil
	}
	logger.Info("KIS 모의 브래킷 전송을 시작합니다", "account", bracketplan.MockAccount)
	runner.Plans = func(ctx context.Context) (bracketexec.ApprovedList, error) {
		return journal.approved(ctx, list, now)
	}
	runner.Quote = reader.MockOrderbook
	runner.Broker = kismockedge.KISMockBroker{
		LoadConfig: func() (kismockread.Config, string) { return mock, "" },
		Tokens:     kismockedge.RedisCachedTokenLoader{},
	}
	runner.Session = func(at time.Time) bracketexec.Session {
		open, closeAt, ok := calendar.KRRegularBounds(at)
		if !ok {
			return bracketexec.Session{}
		}
		return bracketexec.Session{Open: open, Close: closeAt}
	}
	return runner.Run(ctx)
}

var _ bracketexec.ExecutionJournal = sendJournal{}
