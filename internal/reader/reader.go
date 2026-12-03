// Package reader drains KIS websocket events into a bounded pipeline channel.
package reader

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"

	"github.com/mgh3326/fillwire/internal/exitcode"
	"github.com/mgh3326/fillwire/internal/gokis/kis"
	"github.com/mgh3326/fillwire/internal/gokis/kis/ws"
)

// ExitCodeSessionOccupied is reserved for KIS OPSP8996. A supervisor can use
// it to distinguish the session-holder case from other process failures.
const ExitCodeSessionOccupied = exitcode.SessionOccupied

// ExitCodeCacheOnlyApprovalUnavailable is reserved for a permanent loss of
// the Redis-cached KIS approval key in cache-only mode.
const ExitCodeCacheOnlyApprovalUnavailable = exitcode.Config

// ExitCodeConfiguration is returned for invalid configuration.
const ExitCodeConfiguration = exitcode.Config

// The index futures trade transactions the reader routes to OnFutures. go-kis
// does not name them; internal/kisfutures cites their source.
const (
	trFuturesDayTrade   = "H0IFCNT0"
	trFuturesNightTrade = "H0MFCNT0"
)

// The recorder's NXT and overseas transactions route directly to OnTape.
// The IDs match the official KIS websocket samples cited by the recorder.
const (
	trTapeNXTBook       = "H0NXASP0"
	trTapeOverseasBook  = "HDFSASP0"
	trTapeOverseasTrade = "HDFSCNT0"
)

// The domestic expected-execution transactions the reader also routes to
// OnTape: the auction writer on the recorder (internal/krauction, hk 7544)
// subscribes them during the KRX auctions. Without the route they would fall
// into the fills channel.
const (
	trTapeAuctionKRX = "H0STANC0"
	trTapeAuctionNXT = "H0NXANC0"
)

// ErrEventsClosed reports that KIS stopped the event stream without a caller
// initiated shutdown. Treating this as success would leave the process alive
// after the feed has died.
var ErrEventsClosed = errors.New("reader: KIS event stream closed unexpectedly")

var errExecutionRestore = errors.New("reader: execution subscription restore failed")

// Config selects a matched KIS endpoint/TR pair and a websocket transport.
type Config struct {
	// SharedSession delegates subscription ownership and fill delivery to the caller.
	// Its ready callback must only publish the session, never wait for a subscription.
	SharedSession func(Session)
	OnFill        func(context.Context, ws.Event)
	BookSymbols   []string       // optional read-only subscriptions on this same session
	OnBook        func(ws.Event) // must not block the fills reader
	// OnSession, if set, receives the live session and the reader's run
	// context once the fills and book subscriptions are active. It runs on
	// its own goroutine: a promoted quote lane adds and removes subscriptions
	// on the same connection, and a slow server ACK must never keep this
	// loop from draining fills. The session stays valid across reconnects.
	OnSession func(context.Context, Session)
	// OnQuote receives H0STCNT0 frames and, when set, also the H0STASP0
	// frames the fills reader already routes to OnBook. It must not block the
	// fills reader.
	OnQuote func(ws.Event)
	// OnFutures, if set, receives the index futures trade frames (H0IFCNT0
	// day, H0MFCNT0 night); they never reach the fills channel. It must not
	// block the fills reader.
	OnFutures func(ws.Event)
	// OnTape, if set, receives the NXT book (H0NXASP0) and overseas book
	// and trade frames (HDFSASP0, HDFSCNT0) the recorder subscribes and the
	// domestic expected-execution frames (H0STANC0, H0NXANC0) its auction
	// writer subscribes; they never reach the fills channel. It must not
	// block the fills reader.
	OnTape func(ws.Event)
	// OnSubscribed runs once after the initial fills subscription is active.
	// OnReconnected runs after each successful reconnect. Both run on the
	// reader's own goroutines and must not block.
	OnSubscribed  func()
	OnReconnected func()
	// OnReconnectStatus lets a shared-session owner route failed registrations
	// to their respective consumers as well as report healthy reconnects.
	OnReconnectStatus func(ws.ReconnectInfo)
	// OnRestoreFailure reports an unconfirmed restore without waiting for a
	// replacement socket or a completed restore pass.
	OnRestoreFailure func(ws.Subscription)
	Endpoint         string // live or mock
	HTSID            string
	Approval         ws.ApprovalKeyProvider
	Dialer           ws.Dialer
	EventBuffer      int
	Backoff          ws.BackoffConfig
	Clock            kis.Clock
	Logger           *slog.Logger

	// dial is an internal test seam. Production always uses ws.Dial, while the
	// public Dialer/Transport interfaces remain the integration seam for KIS.
	dial dialFunc
}

// Reader owns one KIS execution subscription.
type Reader struct{ cfg Config }

type session interface {
	Events() <-chan ws.Event
	Subscribe(context.Context, string, string) error
	Close() error
}

// Session is the subscription view of the live connection handed to
// Config.OnSession. It carries no dial or close path.
type Session interface {
	Subscribe(ctx context.Context, tr, key string) error
	Unsubscribe(ctx context.Context, tr, key string) error
}

type dialFunc func(context.Context, ws.Config) (session, error)

type reconnectState struct {
	mu   sync.Mutex
	info ws.ReconnectInfo
	seen bool
}

type terminalApprovalFailure interface {
	cacheOnlyFailureSignal() <-chan struct{}
	cacheOnlyFailure() error
}

func (s *reconnectState) record(info ws.ReconnectInfo) bool {
	s.mu.Lock()
	// resubscribe runs beside the connection reader upstream. If it wakes after
	// a terminal reconnect verdict, it can report its stale successful outcome
	// after the stop notification. Keep the terminal outcome authoritative: the
	// Events channel is closing and no future reconnect can occur.
	if s.seen && s.info.Stopped && !info.Stopped {
		s.mu.Unlock()
		return false
	}
	s.info = info
	s.seen = true
	s.mu.Unlock()
	return true
}

func (s *reconnectState) stoppedError() error {
	s.mu.Lock()
	info, seen := s.info, s.seen
	s.mu.Unlock()
	if seen && info.Err != nil {
		return fmt.Errorf("%w: %w", ErrEventsClosed, info.Err)
	}
	return ErrEventsClosed
}

// New creates a reader. Endpoint validation happens before dialing.
func New(cfg Config) *Reader { return &Reader{cfg: cfg} }

func (r *Reader) dial(ctx context.Context, cfg ws.Config) (session, error) {
	if r.cfg.dial != nil {
		return r.cfg.dial(ctx, cfg)
	}
	return ws.Dial(ctx, cfg)
}

type observedDialer struct {
	dialer ws.Dialer
	logger *slog.Logger

	mu     sync.Mutex
	called bool
}

func (d *observedDialer) Dial(ctx context.Context, endpoint string) (ws.Transport, error) {
	d.mu.Lock()
	reconnect := d.called
	d.called = true
	d.mu.Unlock()
	if reconnect && d.logger != nil {
		d.logger.Info("KIS websocket reconnect attempted")
	}
	return d.dialer.Dial(ctx, endpoint)
}

// Run dials once, subscribes once, and drains Events until cancellation. The
// out send is intentionally blocking: a full bounded channel applies
// backpressure instead of silently dropping a fill.
func (r *Reader) Run(ctx context.Context, out chan<- ws.Event) error {
	endpoint, tr, err := endpointAndTR(r.cfg.Endpoint)
	if err != nil {
		return err
	}
	if r.cfg.SharedSession == nil && strings.TrimSpace(r.cfg.HTSID) == "" {
		return errors.New("reader: HTS ID is required")
	}
	if out == nil && r.cfg.OnFill == nil {
		return errors.New("reader: output channel is required")
	}

	var reconnect reconnectState
	executionFailed := make(chan error, 1)
	var connectionMu sync.RWMutex
	var current session
	dialer := r.cfg.Dialer
	if dialer != nil {
		dialer = &observedDialer{dialer: dialer, logger: r.cfg.Logger}
	}
	conn, err := r.dial(ctx, ws.Config{
		Endpoint:    endpoint,
		Approval:    r.cfg.Approval,
		Dialer:      dialer,
		EventBuffer: r.cfg.EventBuffer,
		Backoff:     r.cfg.Backoff,
		Clock:       r.cfg.Clock,
		OnRestoreFailure: func(failed ws.Subscription) {
			if r.cfg.Logger != nil {
				r.cfg.Logger.Warn("KIS websocket subscription restore failed", "tr", failed.TR, "key", failed.Key)
			}
			if r.cfg.OnRestoreFailure != nil {
				r.cfg.OnRestoreFailure(failed)
			}
			if r.cfg.SharedSession == nil && failed.TR == tr && failed.Key == r.cfg.HTSID {
				select {
				case executionFailed <- errExecutionRestore:
				default:
				}
			}
		},
		// The KIS callback runs on its internal reader goroutine. Recording the
		// latest value under a mutex is deliberately short and non-blocking.
		OnReconnect: func(info ws.ReconnectInfo) {
			if reconnect.record(info) && !info.Stopped && info.Err == nil {
				missingExecution := false
				confirmedExecution := true
				for _, failed := range info.FailedSubscriptions {
					if failed.TR == tr && failed.Key == r.cfg.HTSID {
						missingExecution = true
					}
				}
				if r.cfg.Logger != nil {
					for _, failed := range info.FailedSubscriptions {
						r.cfg.Logger.Warn("KIS websocket subscription restore failed; retrying with backoff", "tr", failed.TR, "key", failed.Key)
					}
				}
				if r.cfg.OnReconnectStatus != nil {
					r.cfg.OnReconnectStatus(info)
				}
				if r.cfg.SharedSession == nil {
					connectionMu.RLock()
					active := current
					connectionMu.RUnlock()
					if status, ok := active.(interface {
						SubscriptionStatus(string, string) (time.Time, time.Time)
					}); ok {
						acked, _ := status.SubscriptionStatus(tr, r.cfg.HTSID)
						confirmedExecution = !acked.IsZero()
					} else if active == nil {
						confirmedExecution = false
					}
				}
				if missingExecution && r.cfg.SharedSession == nil {
					select {
					case executionFailed <- errExecutionRestore:
					default:
					}
				} else if confirmedExecution && r.cfg.OnReconnected != nil {
					r.cfg.OnReconnected()
				}
				if r.cfg.Logger != nil {
					r.cfg.Logger.Info("KIS websocket reconnect callback observed")
				}
			}
		},
	})
	if err != nil {
		if ctx.Err() != nil {
			return nil
		}
		if observer, ok := r.cfg.Approval.(terminalApprovalFailure); ok {
			if terminal := observer.cacheOnlyFailure(); terminal != nil {
				return terminal
			}
		}
		return err
	}
	connectionMu.Lock()
	current = conn
	connectionMu.Unlock()
	defer conn.Close()

	if r.cfg.SharedSession != nil {
		session, ok := conn.(Session)
		if !ok {
			return errors.New("reader: transport lacks subscription control")
		}
		r.cfg.SharedSession(session)
	} else {
		if err := conn.Subscribe(ctx, tr, r.cfg.HTSID); err != nil {
			if ctx.Err() != nil {
				return nil
			}
			if observer, ok := r.cfg.Approval.(terminalApprovalFailure); ok {
				if terminal := observer.cacheOnlyFailure(); terminal != nil {
					return terminal
				}
			}
			return err
		}
	}
	for _, symbol := range r.cfg.BookSymbols {
		if err := conn.Subscribe(ctx, "H0STASP0", symbol); err != nil && r.cfg.Logger != nil {
			r.cfg.Logger.Warn("KIS book subscription unavailable; mock REST fallback remains active")
		}
	}
	if r.cfg.OnSession != nil {
		// The promoted quote lane subscribes on this same connection. It runs
		// beside the drain loop, not in front of it: Subscribe waits for the
		// server ACK, and a lost ACK would otherwise stop fills from flowing.
		if promoted, ok := conn.(Session); ok {
			go r.cfg.OnSession(ctx, promoted)
		}
	}
	if r.cfg.Logger != nil {
		r.cfg.Logger.Info("KIS websocket initial subscription active")
	}
	if r.cfg.OnSubscribed != nil {
		r.cfg.OnSubscribed()
	}
	for {
		// Prefer the caller's shutdown over a simultaneously closed Events
		// channel. This is the only expected close initiated by this process.
		if ctx.Err() != nil {
			return nil
		}
		var failure <-chan struct{}
		var observer terminalApprovalFailure
		if candidate, ok := r.cfg.Approval.(terminalApprovalFailure); ok {
			observer = candidate
			failure = candidate.cacheOnlyFailureSignal()
		}
		select {
		case <-ctx.Done():
			return nil
		case err := <-executionFailed:
			if status, ok := conn.(interface {
				SubscriptionStatus(string, string) (time.Time, time.Time)
			}); ok {
				if acked, _ := status.SubscriptionStatus(tr, r.cfg.HTSID); !acked.IsZero() {
					if r.cfg.OnReconnected != nil {
						r.cfg.OnReconnected()
					}
					continue
				}
			}
			return err
		case <-failure:
			if terminal := observer.cacheOnlyFailure(); terminal != nil {
				_ = conn.Close()
				return terminal
			}
		case event, open := <-conn.Events():
			if !open {
				if ctx.Err() != nil {
					return nil
				}
				return reconnect.stoppedError()
			}
			switch event.TR {
			case ws.TRQuoteBook:
				if r.cfg.OnBook != nil {
					r.cfg.OnBook(event)
				}
				if r.cfg.OnQuote != nil {
					r.cfg.OnQuote(event)
				}
				continue
			case ws.TRQuotePrice:
				if r.cfg.OnQuote != nil {
					r.cfg.OnQuote(event)
					continue
				}
			case trFuturesDayTrade, trFuturesNightTrade:
				if r.cfg.OnFutures != nil {
					r.cfg.OnFutures(event)
					continue
				}
			case trTapeNXTBook:
				if r.cfg.OnTape != nil {
					r.cfg.OnTape(event)
				}
				continue
			case trTapeOverseasBook, trTapeOverseasTrade, trTapeAuctionKRX, trTapeAuctionNXT:
				if r.cfg.OnTape != nil {
					r.cfg.OnTape(event)
					continue
				}
			}
			if r.cfg.OnFill != nil {
				r.cfg.OnFill(ctx, event)
				continue
			}
			select {
			case out <- event:
			case <-ctx.Done():
				return nil
			case <-failure:
				if terminal := observer.cacheOnlyFailure(); terminal != nil {
					_ = conn.Close()
					return terminal
				}
			}
		}
	}
}

func endpointAndTR(endpoint string) (string, string, error) {
	switch endpoint {
	case "live":
		return ws.EndpointLive, ws.TRExecutionLive, nil
	case "mock":
		return ws.EndpointVTS, ws.TRExecutionVTS, nil
	default:
		return "", "", fmt.Errorf("reader: endpoint must be live or mock")
	}
}

// ProcessExitCode centralizes the PR1 session-occupied policy so a later
// release can extend it without scattering OPSP8996 checks through main.
func ProcessExitCode(err error) int {
	if errors.Is(err, ErrCacheOnlyApprovalUnavailable) {
		return ExitCodeCacheOnlyApprovalUnavailable
	}
	if errors.Is(err, ErrApprovalConfig) {
		return ExitCodeConfiguration
	}
	if errors.Is(err, ws.ErrSessionOccupied) {
		return ExitCodeSessionOccupied
	}
	return exitcode.Failure
}
