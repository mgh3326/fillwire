package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/mgh3326/fillwire/internal/alert"
	"github.com/mgh3326/fillwire/internal/gokis/kis/ws"
	"github.com/mgh3326/fillwire/internal/kisfutures"
	"github.com/mgh3326/fillwire/internal/kisquote"
	"github.com/mgh3326/fillwire/internal/ratebudget"
	"github.com/mgh3326/fillwire/internal/reader"
	"github.com/pelletier/go-toml/v2"
	"github.com/redis/go-redis/v9"
)

// kisHub publishes each generation of the single KIS socket. Module attempts
// own their registrations and stop using the socket when that generation ends.
type kisHub struct {
	mu       sync.Mutex
	changed  chan struct{}
	current  *kisSession
	terminal error
}

type kisSession struct {
	reader.Session
	ctx      context.Context
	cancel   context.CancelFunc
	occupied atomic.Bool
	finished chan struct{}
	terminal error

	mu               sync.RWMutex
	fills            *kisFillSubscription
	quotes           func(ws.Event)
	futures          func(ws.Event)
	futuresReconnect func()
	tape             func(ws.Event)
	tapeReconnect    func()

	// subMu serializes Subscribe/Unsubscribe. refs counts the consumers of
	// each (tr, key) registration: two lanes that ask for the same pair share
	// the one wire subscription the provider holds, and the wire unsubscribe
	// goes out only when the last consumer leaves. go-kis already stores one
	// restore entry per pair, so a second Subscribe would duplicate the wire
	// request and an unconditional Unsubscribe could remove a feed another
	// lane still uses.
	subMu sync.Mutex
	refs  map[regID]int
}

type regID struct{ tr, key string }

type kisFillSubscription struct {
	mu          sync.Mutex
	ctx         context.Context
	out         chan<- ws.Event
	reconnected func()
	tr, key     string
	failed      chan error
}

func newKISHub() *kisHub { return &kisHub{changed: make(chan struct{})} }

func (h *kisHub) publish(session *kisSession) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.current = session
	close(h.changed)
	h.changed = make(chan struct{})
}

var errSharedKISStopped = errors.New("shared KIS session stopped")
var errKISExecutionRestore = errors.New("KIS execution subscription restore failed")

func (h *kisHub) finish(session *kisSession, err error) {
	code := reader.ProcessExitCode(err)
	h.mu.Lock()
	defer h.mu.Unlock()
	h.current = nil
	if code == reader.ExitCodeSessionOccupied || code == reader.ExitCodeConfiguration {
		h.terminal = errors.Join(errModuleStopped, errSharedKISStopped)
	}
	close(h.changed)
	h.changed = make(chan struct{})
	if session != nil {
		session.terminal = h.terminal
		close(session.finished)
	}
}

func (h *kisHub) wait(ctx context.Context) (*kisSession, error) {
	for ctx.Err() == nil {
		h.mu.Lock()
		session, changed, terminal := h.current, h.changed, h.terminal
		h.mu.Unlock()
		if terminal != nil {
			return nil, terminal
		}
		if session != nil && session.ctx.Err() == nil {
			return session, nil
		}
		select {
		case <-ctx.Done():
		case <-changed:
		}
	}
	return nil, ctx.Err()
}

func (s *kisSession) onFill(ctx context.Context, event ws.Event) {
	s.mu.RLock()
	fills := s.fills
	s.mu.RUnlock()
	if fills == nil {
		return
	}
	fills.mu.Lock()
	defer fills.mu.Unlock()
	if fills.ctx.Err() != nil {
		return
	}
	// Retain fill backpressure while attached. Detaching waits for a
	// potentially blocked send before the pipeline closes its channel.
	select {
	case fills.out <- event:
	case <-fills.ctx.Done():
	case <-ctx.Done():
	}
}

func (s *kisSession) onQuote(event ws.Event) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.quotes != nil {
		s.quotes(event)
	}
	if s.tape != nil {
		s.tape(event)
	}
}

func (s *kisSession) onTape(event ws.Event) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.tape != nil {
		s.tape(event)
	}
}

func (s *kisSession) onFutures(event ws.Event) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.futures != nil {
		s.futures(event)
	}
}

func (s *kisSession) onReconnect(info ws.ReconnectInfo) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.fills != nil {
		missing := false
		confirmed := true
		observable := false
		for _, failed := range info.FailedSubscriptions {
			if failed.TR == s.fills.tr && failed.Key == s.fills.key {
				missing = true
				break
			}
		}
		if status, ok := s.Session.(interface {
			SubscriptionStatus(string, string) (time.Time, time.Time)
		}); ok {
			observable = true
			acked, _ := status.SubscriptionStatus(s.fills.tr, s.fills.key)
			confirmed = !acked.IsZero()
		}
		if missing && (!observable || !confirmed) {
			select {
			case s.fills.failed <- errKISExecutionRestore:
			default:
			}
		} else if confirmed && s.fills.reconnected != nil {
			s.fills.reconnected()
		}
	}
	if s.futuresReconnect != nil {
		s.futuresReconnect()
	}
	if s.tapeReconnect != nil {
		s.tapeReconnect()
	}
}

func (s *kisSession) onRestoreFailure(failed ws.Subscription) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.fills == nil || failed.TR != s.fills.tr || failed.Key != s.fills.key {
		return
	}
	if status, ok := s.Session.(interface {
		SubscriptionStatus(string, string) (time.Time, time.Time)
	}); ok {
		if acked, _ := status.SubscriptionStatus(failed.TR, failed.Key); !acked.IsZero() {
			return
		}
	}
	select {
	case s.fills.failed <- errKISExecutionRestore:
	default:
	}
}

func (h *kisHub) run(ctx context.Context, cfg runtimeConfig, logger *slog.Logger, alerter alert.Alerter, ready func()) (runErr error) {
	var session *kisSession
	defer func() {
		if session != nil && session.occupied.Load() {
			runErr = errors.Join(runErr, ws.ErrSessionOccupied)
		}
		h.finish(session, runErr)
	}()
	options, err := redis.ParseURL(cfg.Redis.URL)
	if err != nil {
		return fmt.Errorf("%w: invalid Redis URL", reader.ErrApprovalConfig)
	}
	client := redis.NewClient(options)
	defer client.Close()
	approvalSource, approval, err := newKISApproval(cfg, logger, runDependencies{alerter: alerter}, client)
	if err != nil {
		return err
	}

	ctx, cancel := context.WithCancel(ctx)
	session = &kisSession{ctx: ctx, cancel: cancel, finished: make(chan struct{}), refs: make(map[regID]int)}
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- runAttempt(func() error {
			return reader.New(reader.Config{
				SharedSession: func(conn reader.Session) {
					session.Session = conn
					h.publish(session)
					ready()
				},
				OnFill: session.onFill, OnQuote: session.onQuote, OnFutures: session.onFutures, OnTape: session.onTape,
				OnReconnectStatus: session.onReconnect, OnRestoreFailure: session.onRestoreFailure, Approval: approvalSource,
				Dialer: ws.NewDialer(), Endpoint: cfg.KIS.Endpoint, EventBuffer: cfg.KIS.EventBuffer, Logger: logger,
			}).Run(ctx, nil)
		})
	}()
	if cfg.KIS.ApprovalMode != "" {
		return <-done
	}
	refreshDone := make(chan error, 1)
	go func() { refreshDone <- runAttempt(func() error { return approval.RefreshLoop(ctx) }) }()
	select {
	case err := <-done:
		cancel()
		<-refreshDone
		return err
	case err := <-refreshDone:
		cancel()
		return errors.Join(err, <-done)
	}
}

func parseKISTransport(contents []byte) (runtimeConfig, error) {
	var input struct {
		KIS   kisSettings   `toml:"kis"`
		Redis redisSettings `toml:"redis"`
	}
	if err := toml.Unmarshal(contents, &input); err != nil {
		return runtimeConfig{}, errors.New("config: invalid KIS settings")
	}
	cfg := runtimeConfig{fileConfig: fileConfig{KIS: input.KIS, Redis: input.Redis}}
	if err := validateGatewaydTableKeys(contents); err != nil {
		return cfg, err
	}
	if cfg.KIS.Gatewayd.TokenHeader == "" {
		cfg.KIS.Gatewayd.TokenHeader = "Authorization"
	}
	if err := cfg.validateKISConnection(); err != nil {
		return cfg, err
	}
	if cfg.KIS.Broker != "kis" || cfg.KIS.EventBuffer <= 0 {
		return cfg, errors.New("config: KIS broker and positive event_buffer required")
	}
	if err := validateRedisURL(cfg.Redis.URL); err != nil {
		return cfg, err
	}
	if cfg.KIS.RefreshMargin == "" {
		cfg.KIS.RefreshMargin = "1h"
	}
	margin, err := time.ParseDuration(cfg.KIS.RefreshMargin)
	if err != nil || margin <= 0 || margin > reader.MaxRefreshMargin {
		return cfg, errors.New("config: invalid KIS approval_refresh_margin")
	}
	cfg.refreshMargin = margin
	if cfg.KIS.ApprovalMode == "" {
		if err := cfg.loadKISCredentials(); err != nil {
			return cfg, err
		}
	}
	if cfg.usesGatewayd() && strings.TrimSpace(cfg.KIS.Gatewayd.TokenEnv) != "" {
		cfg.gatewaydToken = os.Getenv(cfg.KIS.Gatewayd.TokenEnv)
		if cfg.gatewaydToken == "" {
			return cfg, fmt.Errorf("config: required environment variable %s is unset", cfg.KIS.Gatewayd.TokenEnv)
		}
	}
	return cfg, nil
}

func (h *kisHub) fills(cfg runtimeConfig, ready func()) fillSource {
	return func(ctx context.Context, out chan<- ws.Event, subscribed, reconnected func()) error {
		session, err := h.wait(ctx)
		if err != nil {
			return err
		}
		tr := ws.TRExecutionLive
		if cfg.KIS.Endpoint == "mock" {
			tr = ws.TRExecutionVTS
		}
		// The pipeline owns out and closes it after this function returns.
		// A separate attachment context lets us unblock any in-flight send.
		streamCtx, cancel := context.WithCancel(ctx)
		sub := &kisFillSubscription{ctx: streamCtx, out: out, reconnected: reconnected,
			tr: tr, key: cfg.KIS.HTSID, failed: make(chan error, 1)}
		session.mu.Lock()
		session.fills = sub
		session.mu.Unlock()
		defer func() {
			cancel()
			session.mu.Lock()
			session.fills = nil
			session.mu.Unlock()
			sub.mu.Lock()
			sub.mu.Unlock()
		}()
		if err := session.add(ctx, tr, cfg.KIS.HTSID); err != nil {
			return err
		}
		defer func() {
			cancel()
			session.remove(tr, cfg.KIS.HTSID)
		}()
		if subscribed != nil {
			subscribed()
		}
		ready()
		for {
			err := session.waitFor(ctx, sub.failed)
			if errors.Is(err, errKISExecutionRestore) {
				if acked, _ := session.SubscriptionStatus(tr, cfg.KIS.HTSID); !acked.IsZero() {
					if reconnected != nil {
						reconnected()
					}
					continue
				}
			}
			return err
		}
	}
}

func (s *kisSession) wait(ctx context.Context) error {
	return s.waitFor(ctx, nil)
}

func (s *kisSession) waitFor(ctx context.Context, failure <-chan error) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case err := <-failure:
		return err
	case <-s.finished:
		if s.terminal != nil {
			return s.terminal
		}
		return errors.Join(errSharedKISStopped, reader.ErrEventsClosed)
	}
}

func (s *kisSession) SubscriptionStatus(tr, key string) (time.Time, time.Time) {
	if conn, ok := s.Session.(interface {
		SubscriptionStatus(string, string) (time.Time, time.Time)
	}); ok {
		return conn.SubscriptionStatus(tr, key)
	}
	return time.Time{}, time.Time{}
}

func (s *kisSession) Subscribe(ctx context.Context, tr, key string) error {
	s.subMu.Lock()
	defer s.subMu.Unlock()
	if s.refs == nil {
		s.refs = map[regID]int{}
	}
	id := regID{tr, key}
	if n := s.refs[id]; n > 0 {
		// Another lane already holds this registration: share it instead of
		// sending a duplicate wire subscribe, but only after a lost socket's
		// registration has actually been acknowledged again.
		if status, ok := s.Session.(interface {
			SubscriptionStatus(string, string) (time.Time, time.Time)
		}); ok {
			if acked, _ := status.SubscriptionStatus(tr, key); acked.IsZero() {
				err := s.Session.Subscribe(ctx, tr, key)
				if errors.Is(err, ws.ErrSessionOccupied) {
					s.occupied.Store(true)
					s.cancel()
				}
				if err != nil {
					return err
				}
			}
		}
		s.refs[id] = n + 1
		return nil
	}
	err := s.Session.Subscribe(ctx, tr, key)
	if errors.Is(err, ws.ErrSessionOccupied) {
		s.occupied.Store(true)
		s.cancel()
		return err
	}
	if err != nil {
		return err
	}
	s.refs[id] = 1
	return nil
}

// Unsubscribe releases one consumer of a (tr, key) registration. The wire
// unsubscribe goes out only when the last consumer leaves, so a lane cleanup
// can never remove a feed another lane still uses. An unsubscribe for a pair
// no consumer holds still goes to the wire: a failed earlier subscribe may
// have left a broker-side registration to clean up.
func (s *kisSession) Unsubscribe(ctx context.Context, tr, key string) error {
	s.subMu.Lock()
	defer s.subMu.Unlock()
	id := regID{tr, key}
	if n := s.refs[id]; n > 1 {
		s.refs[id] = n - 1
		return nil
	}
	err := s.Session.Unsubscribe(ctx, tr, key)
	if errors.Is(err, ws.ErrSessionOccupied) {
		s.occupied.Store(true)
		s.cancel()
		return err
	}
	// go-kis drops the pair's restore entry even when the wire unsubscribe
	// fails or times out, so the reference must go with it: keeping it would
	// make the next Subscribe skip the wire and silently lose the feed.
	delete(s.refs, id)
	return err
}

// UnsubscribeUnheld cleans up a (tr, key) pair whose Subscribe failed and
// therefore took no reference. The wire unsubscribe goes out only while no
// consumer holds the pair, so a rollback can never remove another lane's
// live feed.
func (s *kisSession) UnsubscribeUnheld(ctx context.Context, tr, key string) error {
	s.subMu.Lock()
	defer s.subMu.Unlock()
	if s.refs[regID{tr, key}] > 0 {
		return nil
	}
	err := s.Session.Unsubscribe(ctx, tr, key)
	if errors.Is(err, ws.ErrSessionOccupied) {
		s.occupied.Store(true)
		s.cancel()
		return err
	}
	return err
}

func (s *kisSession) add(ctx context.Context, tr, key string) error {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	err := s.Subscribe(ctx, tr, key)
	var rejected *ws.SubscribeError
	if err != nil && !errors.As(err, &rejected) {
		// The client may remember a failed or unacknowledged subscription.
		// The rollback took no reference, so it must not consume another
		// lane's.
		s.removeUnheld(tr, key)
	}
	return err
}

func (s *kisSession) removeUnheld(tr, key string) {
	if s.ctx.Err() == nil {
		ctx, cancel := context.WithTimeout(s.ctx, 5*time.Second)
		defer cancel()
		_ = s.UnsubscribeUnheld(ctx, tr, key)
	}
}

func (s *kisSession) remove(tr, key string) {
	if s.ctx.Err() == nil {
		ctx, cancel := context.WithTimeout(s.ctx, 5*time.Second)
		defer cancel()
		err := s.Unsubscribe(ctx, tr, key)
		// An ACK timeout can leave a fills registration on the current
		// socket. Reconnection already drops registrations removed from
		// go-kis's restore list. Book cleanup must never interrupt fills.
		if (tr == ws.TRExecutionLive || tr == ws.TRExecutionVTS) &&
			errors.Is(err, context.DeadlineExceeded) && s.ctx.Err() == nil {
			s.cancel()
		}
	}
}

func runKISFills(ctx context.Context, contents []byte, h *kisHub, logger *slog.Logger, ready func()) error {
	cfg, err := parseConfig(contents, false)
	if err != nil {
		return errors.Join(reader.ErrApprovalConfig, err)
	}
	return runWithDependencies(ctx, cfg, logger, runDependencies{sharedFills: h.fills(cfg, ready)})
}

func runKISQuotes(ctx context.Context, contents []byte, h *kisHub, logger *slog.Logger, reserveFutures bool, budget *sessionBudget, ready func()) error {
	var input struct {
		KIS   kisSettings   `toml:"kis"`
		Redis redisSettings `toml:"redis"`
		Books bookSettings  `toml:"books"`
	}
	if err := toml.Unmarshal(contents, &input); err != nil {
		return fmt.Errorf("%w: invalid KIS quote settings", reader.ErrApprovalConfig)
	}
	cfg := runtimeConfig{fileConfig: fileConfig{KIS: input.KIS, Redis: input.Redis, Books: input.Books}, kisQuotes: resolveKisQuoteSettings(contents)}
	quoteErr := cfg.kisQuotes.err
	if quoteErr != nil && !cfg.Books.Enabled {
		return errors.Join(reader.ErrApprovalConfig, quoteErr)
	}
	if err := cfg.loadKISCredentials(); err != nil {
		return errors.Join(reader.ErrApprovalConfig, err)
	}
	var err error
	if cfg.recording, err = resolveRecordingSettings(contents); err != nil {
		return errors.Join(reader.ErrApprovalConfig, err)
	}
	shared := budget.slotsOrNil()
	if shared != nil {
		// The recorder's shared session budget already holds the fixed
		// consumers (and the futures reservations once that lane runs), so
		// the lane's own accounting must use the same capacity.
		cfg.kisQuotes.limit = budget.limit
	}
	if reserveFutures && shared == nil && cfg.KIS.Endpoint == "live" && cfg.kisQuotes.enabled {
		// Keep futures capacity aside from the start, even if that worker
		// restarts after quotes are attached. If futures cannot fit, it
		// fails independently and quotes retain their configured limit.
		limit := cfg.kisQuotes.limit - kisfutures.Registrations
		slots, err := ratebudget.NewSlots(limit)
		if err == nil && kisquote.ReserveSession(slots, fixedSessionSlots(cfg)) == nil {
			cfg.kisQuotes.limit = limit
		}
	}
	session, err := h.wait(ctx)
	if err != nil {
		return err
	}
	bookEvent, stopBooks, err := startBooks(ctx, cfg, logger)
	if err != nil {
		return errors.Join(reader.ErrApprovalConfig, err)
	}
	defer stopBooks()
	var symbols []string
	if cfg.Books.Enabled {
		symbols = []string{cfg.Books.Symbol}
	}
	lane, stopQuotes := startKisQuotes(ctx, cfg, logger, symbols, shared)
	defer stopQuotes()
	if quoteErr == nil && cfg.kisQuotes.enabled && lane == nil {
		quoteErr = errors.New("KIS 승격 호가 모듈을 초기화하지 못했습니다")
	}
	if quoteErr != nil {
		if !cfg.Books.Enabled {
			return errors.Join(reader.ErrApprovalConfig, quoteErr)
		}
		logger.Error("KIS 승격 호가 초기화 실패, 고정 종목 호가는 계속 실행합니다", "reason", safeRuntimeError(quoteErr))
	}
	session.mu.Lock()
	session.quotes = func(event ws.Event) {
		if bookEvent != nil && event.TR == ws.TRQuoteBook {
			bookEvent(event)
		}
		if lane != nil {
			lane.Handle(event)
		}
	}
	session.mu.Unlock()
	defer func() {
		session.mu.Lock()
		session.quotes = nil
		session.mu.Unlock()
	}()
	if cfg.Books.Enabled {
		if err := session.add(ctx, ws.TRQuoteBook, cfg.Books.Symbol); err != nil {
			logger.Warn("KIS book subscription unavailable; mock REST fallback remains active")
		} else {
			defer session.remove(ws.TRQuoteBook, cfg.Books.Symbol)
		}
	}
	if lane != nil {
		lane.Attach(ctx, session)
	}
	if quoteErr == nil {
		ready()
	}
	return session.wait(ctx)
}

func runKISFutures(ctx context.Context, contents []byte, h *kisHub, logger *slog.Logger, books bool, budget *sessionBudget, ready func()) error {
	var input struct {
		KIS   kisSettings   `toml:"kis"`
		Redis redisSettings `toml:"redis"`
	}
	if err := toml.Unmarshal(contents, &input); err != nil {
		return fmt.Errorf("%w: invalid KIS futures settings", reader.ErrApprovalConfig)
	}
	settings, err := resolveKisFuturesSettings(contents)
	if err != nil {
		return errors.Join(reader.ErrApprovalConfig, err)
	}
	if settings.err != nil {
		return errors.Join(reader.ErrApprovalConfig, settings.err)
	}
	cfg := runtimeConfig{fileConfig: fileConfig{KIS: input.KIS, Redis: input.Redis}, kisFutures: settings, kisQuotes: resolveKisQuoteSettings(contents)}
	if cfg.KIS.Endpoint != "live" {
		return fmt.Errorf("%w: KIS futures requires the live endpoint", reader.ErrApprovalConfig)
	}
	cfg.Books.Enabled = books
	session, err := h.wait(ctx)
	if err != nil {
		return err
	}
	lane, _, stop := startKisFutures(cfg, logger, runDependencies{sessionSlots: budget.slotsOrNil()})
	defer stop()
	if lane == nil {
		return errors.New("KIS 선물 모듈을 초기화하지 못했습니다")
	}
	session.mu.Lock()
	session.futures, session.futuresReconnect = lane.Handle, lane.Reconnected
	session.mu.Unlock()
	defer func() {
		session.mu.Lock()
		session.futures, session.futuresReconnect = nil, nil
		session.mu.Unlock()
	}()
	lane.Attach(ctx, session)
	ready()
	return session.wait(ctx)
}
