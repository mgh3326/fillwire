package reader

import (
	"context"
	crand "crypto/rand"
	"encoding/hex"
	"errors"
	"log/slog"
	mrand "math/rand/v2"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/mgh3326/fillwire/internal/ctxwait"
	"github.com/mgh3326/fillwire/internal/gokis/kis/ws"
	"github.com/mgh3326/fillwire/internal/tokenfetch"
	"github.com/redis/go-redis/v9"
)

// These values match auto_trader approval_keys.py and constants.py at
// be0839808b35b7fcd4bbeb326ac0a84daf7ad96a.
const (
	ApprovalModeCacheOnly = "cache-only"
	ApprovalModeGatewayd  = "gatewayd"
	ApprovalCacheTTL      = 23 * time.Hour
	ApprovalLockTTL       = 15 * time.Second
	ApprovalWait          = 12 * time.Second
	ApprovalPoll          = 250 * time.Millisecond
	ApprovalIssueTimeout  = 10 * time.Second
	DefaultRefreshMargin  = time.Hour
	MaxRefreshMargin      = tokenfetch.MaxApprovalRefreshMargin
	publishDeadline       = 14 * time.Second
	refreshRetryMin       = time.Second
	refreshRetryMax       = 30 * time.Second
	// Gatewayd mode polls the shared cache after an ensure acknowledgement
	// with the same bounded window auto_trader redis_token_manager.py uses.
	GatewaydPollTimeout  = 3 * time.Second
	GatewaydPollInterval = 50 * time.Millisecond
)

const approvalCacheKey = "kis:websocket:approval_key"
const cachedScript = `local value = redis.call('GET', KEYS[1]); if not value then return {false, -2} end; return {value, redis.call('PTTL', KEYS[1])}`

var (
	ErrCacheOnlyApprovalUnavailable = errors.New("reader: cache-only approval unavailable")
	ErrApprovalUnavailable          = errors.New("reader: approval issuance temporarily unavailable")
	ErrApprovalLockLost             = errors.New("reader: approval issuance lock ownership lost")
	ErrApprovalConfig               = errors.New("reader: approval configuration invalid")
	// ErrGatewaydApprovalUnavailable reports that gatewayd acknowledged an
	// ensure request but no usable approval key appeared in Redis within the
	// bounded poll. Like every approval failure it never carries a key, URL,
	// or response body.
	ErrGatewaydApprovalUnavailable = errors.New("reader: gatewayd approval key not published")
)

// ApprovalIssuer must make exactly one REST request and honor ctx. It is called
// only while a Redis lock is owned. It must never retain an in-process key.
type ApprovalIssuer interface {
	Issue(context.Context) (string, error)
}
type issuerFunc func(context.Context) (string, error)

func (f issuerFunc) Issue(ctx context.Context) (string, error) { return f(ctx) }

type ApprovalMetrics struct {
	IssueCalls      atomic.Uint64
	EnsureCalls     atomic.Uint64
	FetchCalls      atomic.Uint64
	LockAcquired    atomic.Uint64
	LockContended   atomic.Uint64
	LockWaitSuccess atomic.Uint64
	LockWaitFailed  atomic.Uint64
}

type ApprovalProvider struct {
	redis       redis.UniversalClient
	issuer      ApprovalIssuer
	ensurer     GatewaydEnsurer
	logger      *slog.Logger
	mode        string
	accountMode string
	margin      time.Duration
	metrics     *ApprovalMetrics
	now         func() time.Time
	wait        func(context.Context, time.Duration) error

	mu          sync.Mutex
	lastKey     string
	knownUntil  time.Time
	onTransient func()
	failureOnce sync.Once
	failureCh   chan struct{}
	failureErr  error
}

// NewApprovalProvider retains the historical live-mode constructor for callers.
func NewApprovalProvider(client redis.UniversalClient, fallback ws.ApprovalKeyProvider, loggers ...*slog.Logger) (*ApprovalProvider, error) {
	return NewApprovalProviderWithMode(client, fallback, "", loggers...)
}

// NewApprovalProviderWithMode retains cache-only behavior. The fallback is
// adapted through Reissue so an upstream in-process cache cannot skip REST.
func NewApprovalProviderWithMode(client redis.UniversalClient, fallback ws.ApprovalKeyProvider, mode string, loggers ...*slog.Logger) (*ApprovalProvider, error) {
	if fallback == nil {
		return nil, ErrApprovalConfig
	}
	var logger *slog.Logger
	if len(loggers) > 0 {
		logger = loggers[0]
	}
	return NewApprovalProviderConfig(client, issuerFunc(fallback.Reissue), mode, "live", DefaultRefreshMargin, logger)
}

func NewApprovalProviderConfig(client redis.UniversalClient, issuer ApprovalIssuer, mode, accountMode string, margin time.Duration, logger *slog.Logger) (*ApprovalProvider, error) {
	// Gatewayd mode has no issuer by contract; it is built only through
	// NewApprovalProviderGatewayd so an issuance path cannot be configured.
	if mode == ApprovalModeGatewayd {
		return nil, ErrApprovalConfig
	}
	return newApprovalProvider(client, issuer, nil, mode, accountMode, margin, logger)
}

// NewApprovalProviderGatewayd builds the gatewayd consumer: it never issues
// an approval key and never takes the issuance lock. On a cache miss or a
// key inside the refresh margin it asks gatewayd's ensure endpoint, then
// proves publication by re-reading the shared Redis key.
func NewApprovalProviderGatewayd(client redis.UniversalClient, ensurer GatewaydEnsurer, accountMode string, margin time.Duration, logger *slog.Logger) (*ApprovalProvider, error) {
	return newApprovalProvider(client, nil, ensurer, ApprovalModeGatewayd, accountMode, margin, logger)
}

func newApprovalProvider(client redis.UniversalClient, issuer ApprovalIssuer, ensurer GatewaydEnsurer, mode, accountMode string, margin time.Duration, logger *slog.Logger) (*ApprovalProvider, error) {
	validMode := mode == "" || mode == ApprovalModeCacheOnly || mode == ApprovalModeGatewayd
	if client == nil || !validMode || (accountMode != "live" && accountMode != "mock") || margin <= 0 || margin > MaxRefreshMargin {
		return nil, ErrApprovalConfig
	}
	if mode == ApprovalModeGatewayd {
		if ensurer == nil || issuer != nil {
			return nil, ErrApprovalConfig
		}
	} else if issuer == nil || ensurer != nil {
		return nil, ErrApprovalConfig
	}
	return &ApprovalProvider{redis: client, issuer: issuer, ensurer: ensurer, logger: logger, mode: mode, accountMode: accountMode, margin: margin, metrics: &ApprovalMetrics{}, now: time.Now, wait: ctxwait.Sleep, failureCh: make(chan struct{})}, nil
}

func (p *ApprovalProvider) Metrics() *ApprovalMetrics { return p.metrics }

// SetTransientAlert reports recoverable refresh failures through the process
// alerter. The alerter owns class-based rate limiting and delivery timeouts.
func (p *ApprovalProvider) SetTransientAlert(fn func()) { p.onTransient = fn }
func (p *ApprovalProvider) cacheKey() string {
	if p.accountMode == "mock" {
		return "kis_mock:websocket:approval_key"
	}
	return approvalCacheKey
}
func (p *ApprovalProvider) lockKey() string { return p.cacheKey() + ":lock" }
func (p *ApprovalProvider) observe(name string, fields ...any) {
	if p.logger != nil {
		p.logger.Info(name, fields...)
	}
}

func (p *ApprovalProvider) cached(ctx context.Context) (string, time.Duration, error) {
	// Atomic value and TTL read prevents pairing an old value with a newly
	// published key's TTL at the refresh boundary.
	result, err := p.redis.Eval(ctx, cachedScript, []string{p.cacheKey()}).Slice()
	if err != nil {
		return "", 0, err
	}
	if len(result) != 2 {
		return "", 0, ErrApprovalUnavailable
	}
	key, _ := result[0].(string)
	ttlMS, ok := result[1].(int64)
	if !ok {
		return "", 0, ErrApprovalUnavailable
	}
	return key, time.Duration(ttlMS) * time.Millisecond, nil
}
func usable(key string, ttl, margin time.Duration) bool {
	return strings.TrimSpace(key) != "" && ttl > margin
}
func live(key string, ttl time.Duration) bool { return strings.TrimSpace(key) != "" && ttl > 0 }

func (p *ApprovalProvider) ApprovalKey(ctx context.Context) (string, error) {
	key, ttl, err := p.cached(ctx)
	if p.mode == ApprovalModeCacheOnly {
		if err != nil {
			return p.terminal(err)
		}
		if strings.TrimSpace(key) == "" {
			p.markFailure(ErrCacheOnlyApprovalUnavailable)
			return "", ErrCacheOnlyApprovalUnavailable
		}
		p.noteLive(ttl)
		p.present(key)
		return key, nil
	}
	if p.mode == ApprovalModeGatewayd {
		if err != nil {
			return p.terminal(err)
		}
		if usable(key, ttl, p.margin) {
			p.noteLive(ttl)
			p.present(key)
			return key, nil
		}
		issued, err := p.ensureGatewayd(ctx, false, "")
		if err == nil {
			p.present(issued)
			return issued, nil
		}
		if ctx.Err() != nil {
			return "", ctx.Err()
		}
		// Same recoverable path as self mode: a failed ensure may leave a
		// still-live cached key inside the refresh margin.
		old, remaining, readErr := p.cached(ctx)
		if readErr == nil && live(old, remaining) {
			p.noteLive(remaining)
			p.present(old)
			p.recoverableFailure()
			return old, nil
		}
		return p.terminal(err)
	}
	if err != nil {
		return p.terminal(err)
	}
	if usable(key, ttl, p.margin) {
		p.noteLive(ttl)
		p.present(key)
		return key, nil
	}
	if live(key, ttl) {
		p.noteLive(ttl)
	}
	issued, err := p.singleFlight(ctx, false, "")
	if err == nil {
		p.present(issued)
		return issued, nil
	}
	if ctx.Err() != nil {
		return "", ctx.Err()
	}
	// A non-forced refresh may fail while the old key remains valid. Read
	// value and positive Redis TTL atomically before reusing it. Reissue never
	// reaches this branch because KIS has explicitly rejected that key.
	old, remaining, readErr := p.cached(ctx)
	if readErr == nil && live(old, remaining) {
		p.noteLive(remaining)
		p.present(old)
		p.recoverableFailure()
		return old, nil
	}
	return p.terminal(err)
}
func (p *ApprovalProvider) Reissue(ctx context.Context) (string, error) {
	if p.mode == ApprovalModeCacheOnly {
		p.markFailure(ErrCacheOnlyApprovalUnavailable)
		return "", ErrCacheOnlyApprovalUnavailable
	}
	if p.mode == ApprovalModeGatewayd {
		// Exclude the key this process last presented — the one KIS rejected —
		// matching the self-mode lastKey guard, so a valid replacement gatewayd
		// already published is accepted instead of timing out. With nothing
		// presented, fall back to the currently cached value.
		p.mu.Lock()
		rejected := p.lastKey
		p.mu.Unlock()
		if rejected == "" {
			var err error
			rejected, _, err = p.cached(ctx)
			if err != nil {
				return p.terminal(err)
			}
		}
		key, err := p.ensureGatewayd(ctx, true, rejected)
		if err != nil {
			return p.terminal(err)
		}
		p.present(key)
		return key, nil
	}
	p.mu.Lock()
	rejected := p.lastKey
	p.mu.Unlock()
	key, err := p.singleFlight(ctx, true, rejected)
	if err != nil {
		return p.terminal(err)
	}
	p.present(key)
	return key, nil
}
func (p *ApprovalProvider) present(key string) { p.mu.Lock(); p.lastKey = key; p.mu.Unlock() }

// ensureGatewayd asks gatewayd to ensure the account mode's approval provider,
// then polls the shared cache for proof of publication. A forced reissue needs
// any live key different from the rejected one; a non-forced ensure must
// observe a margin-fresh key, so an acknowledgement that leaves the
// near-expiry record untouched cannot pass as a refresh.
func (p *ApprovalProvider) ensureGatewayd(ctx context.Context, force bool, rejected string) (string, error) {
	provider := "kis-live-approval"
	if p.accountMode == "mock" {
		provider = "kis-mock-approval"
	}
	p.metrics.EnsureCalls.Add(1)
	p.observe("approval_gatewayd_ensure", "account_mode", p.accountMode, "force", force, "count", p.metrics.EnsureCalls.Load())
	if err := p.ensurer.Ensure(ctx, provider, force); err != nil {
		return p.fail(err)
	}
	deadline := p.now().Add(GatewaydPollTimeout)
	for {
		key, ttl, err := p.cached(ctx)
		if err != nil {
			return p.fail(err)
		}
		published := live(key, ttl) && key != rejected
		if !force {
			published = usable(key, ttl, p.margin)
		}
		if published {
			p.noteLive(ttl)
			return key, nil
		}
		if ctx.Err() != nil {
			return "", ctx.Err()
		}
		if !p.now().Before(deadline) {
			break
		}
		if err := p.wait(ctx, GatewaydPollInterval); err != nil {
			if ctx.Err() != nil {
				return "", ctx.Err()
			}
			return p.fail(err)
		}
	}
	return p.fail(ErrGatewaydApprovalUnavailable)
}
func (p *ApprovalProvider) noteLive(ttl time.Duration) {
	p.mu.Lock()
	defer p.mu.Unlock()
	// Reserve a second for the read/clock gap. This estimate is used only to
	// keep an existing stream alive during a Redis read failure, never to hand
	// a key to a new subscription.
	if ttl > time.Second {
		p.knownUntil = p.now().Add(ttl - time.Second)
	} else {
		p.knownUntil = p.now()
	}
}
func (p *ApprovalProvider) knownLive() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.now().Before(p.knownUntil)
}
func (p *ApprovalProvider) recoverableFailure() {
	p.observe("approval_refresh_retry", "account_mode", p.accountMode)
	if p.onTransient != nil {
		p.onTransient()
	}
}
func (p *ApprovalProvider) fail(err error) (string, error) {
	if errors.Is(err, context.Canceled) {
		return "", context.Canceled
	}
	// Third-party errors can contain request URLs or response bodies. Never
	// carry those values into process logs or alerts.
	wrapped := ErrApprovalUnavailable
	if errors.Is(err, ErrApprovalLockLost) {
		wrapped = ErrApprovalLockLost
	}
	if errors.Is(err, ErrGatewaydApprovalUnavailable) {
		wrapped = ErrGatewaydApprovalUnavailable
	}
	return "", wrapped
}
func (p *ApprovalProvider) terminal(err error) (string, error) {
	_, safe := p.fail(err)
	if !errors.Is(safe, context.Canceled) {
		p.markFailure(safe)
	}
	return "", safe
}
func (p *ApprovalProvider) markFailure(err error) {
	p.failureOnce.Do(func() { p.mu.Lock(); p.failureErr = err; p.mu.Unlock(); close(p.failureCh) })
}
func (p *ApprovalProvider) cacheOnlyFailureSignal() <-chan struct{} { return p.failureCh }
func (p *ApprovalProvider) cacheOnlyFailure() error {
	select {
	case <-p.failureCh:
		p.mu.Lock()
		defer p.mu.Unlock()
		return p.failureErr
	default:
		return nil
	}
}

const publishScript = `if redis.call('GET', KEYS[1]) == ARGV[1] then return redis.call('SET', KEYS[2], ARGV[2], 'EX', ARGV[3]) else return nil end`
const invalidateScript = `if redis.call('GET', KEYS[1]) == ARGV[1] then redis.call('DEL', KEYS[2]); return 1 else return nil end`
const releaseScript = `if redis.call('GET', KEYS[1]) == ARGV[1] then return redis.call('DEL', KEYS[1]) else return 0 end`

func (p *ApprovalProvider) singleFlight(ctx context.Context, force bool, rejected string) (string, error) {
	if p.issuer == nil {
		// Unreachable: gatewayd and cache-only modes return before this path.
		return p.fail(ErrApprovalUnavailable)
	}
	tokenBytes := make([]byte, 16)
	if _, err := crand.Read(tokenBytes); err != nil {
		return p.fail(err)
	}
	token := hex.EncodeToString(tokenBytes)
	lockAttemptAt := time.Now()
	acquired, err := p.redis.SetNX(ctx, p.lockKey(), token, ApprovalLockTTL).Result()
	if err != nil {
		return p.fail(err)
	}
	if !acquired {
		p.metrics.LockContended.Add(1)
		p.observe("approval_lock_contended", "account_mode", p.accountMode, "count", p.metrics.LockContended.Load())
		waitCtx, cancelWait := context.WithTimeout(ctx, ApprovalWait)
		defer cancelWait()
		deadline := p.now().Add(ApprovalWait)
		for {
			key, ttl, err := p.cached(waitCtx)
			if err != nil {
				if waitCtx.Err() != nil {
					break
				}
				return p.fail(err)
			}
			if usable(key, ttl, p.margin) && (!force || (rejected != "" && key != rejected)) {
				p.metrics.LockWaitSuccess.Add(1)
				p.observe("approval_lock_wait_success", "account_mode", p.accountMode, "count", p.metrics.LockWaitSuccess.Load())
				p.noteLive(ttl)
				return key, nil
			}
			left := deadline.Sub(p.now())
			if left <= 0 {
				break
			}
			poll := ApprovalPoll + time.Duration(mrand.Int64N(int64(ApprovalPoll)+1))
			if poll > left {
				poll = left
			}
			if err := p.wait(waitCtx, poll); err != nil {
				if waitCtx.Err() != nil {
					break
				}
				return p.fail(err)
			}
		}
		if ctx.Err() != nil {
			return "", ctx.Err()
		}
		p.metrics.LockWaitFailed.Add(1)
		p.observe("approval_lock_wait_failed", "account_mode", p.accountMode, "count", p.metrics.LockWaitFailed.Load())
		return p.fail(ErrApprovalUnavailable)
	}
	p.metrics.LockAcquired.Add(1)
	p.observe("approval_lock_acquired", "account_mode", p.accountMode, "count", p.metrics.LockAcquired.Load())
	// The 10-second HTTP request and all Redis writes share a 14-second deadline,
	// leaving a one-second guard before the 15-second lock can expire.
	issueCtx, cancel := context.WithDeadline(ctx, lockAttemptAt.Add(publishDeadline))
	defer cancel()
	defer func() {
		releaseCtx, c := context.WithTimeout(context.Background(), time.Second)
		defer c()
		_ = p.redis.Eval(releaseCtx, releaseScript, []string{p.lockKey()}, token).Err()
	}()
	key, ttl, err := p.cached(issueCtx)
	if err != nil {
		return p.fail(err)
	}
	if usable(key, ttl, p.margin) && (!force || (rejected != "" && key != rejected)) {
		p.noteLive(ttl)
		return key, nil
	}
	if force {
		n, err := p.redis.Eval(issueCtx, invalidateScript, []string{p.lockKey(), p.cacheKey()}, token).Int()
		if errors.Is(err, redis.Nil) {
			return p.fail(ErrApprovalLockLost)
		}
		if err != nil {
			return p.fail(err)
		}
		if n == 0 {
			return p.fail(ErrApprovalLockLost)
		}
	}
	httpCtx, httpCancel := context.WithTimeout(issueCtx, ApprovalIssueTimeout)
	defer httpCancel()
	p.metrics.IssueCalls.Add(1)
	p.observe("approval_rest_issue_call", "account_mode", p.accountMode, "count", p.metrics.IssueCalls.Load())
	issued, err := p.issuer.Issue(httpCtx)
	if err != nil {
		return p.fail(err)
	}
	if strings.TrimSpace(issued) == "" {
		return p.fail(ErrApprovalUnavailable)
	}
	if issueCtx.Err() != nil {
		return p.fail(issueCtx.Err())
	}
	result, err := p.redis.Eval(issueCtx, publishScript, []string{p.lockKey(), p.cacheKey()}, token, issued, int(ApprovalCacheTTL.Seconds())).Result()
	if errors.Is(err, redis.Nil) {
		return p.fail(ErrApprovalLockLost)
	}
	if err != nil {
		return p.fail(err)
	}
	if result == nil {
		return p.fail(ErrApprovalLockLost)
	}
	p.noteLive(ApprovalCacheTTL)
	return issued, nil
}

func refreshRetryDelay(base time.Duration) time.Duration {
	if base < refreshRetryMin {
		base = refreshRetryMin
	}
	if base > refreshRetryMax {
		base = refreshRetryMax
	}
	delay := base + time.Duration(mrand.Int64N(int64(base/2)+1))
	if delay > refreshRetryMax {
		return refreshRetryMax
	}
	return delay
}
func increaseRefreshRetry(base time.Duration) time.Duration {
	if base >= refreshRetryMax/2 {
		return refreshRetryMax
	}
	return base * 2
}

// RefreshLoop refreshes in the background even if no subscribe occurs. Redis
// PTTL is the expiry source, so wall-clock jumps cannot postpone renewal.
// Only self-issuing mode ("") refreshes here: cache-only never writes, and
// gatewayd mode leaves renewal to gatewayd's own periodic ensure plus the
// on-demand ensure inside ApprovalKey/Reissue.
func (p *ApprovalProvider) RefreshLoop(ctx context.Context) error {
	if p.mode != "" {
		<-ctx.Done()
		return nil
	}
	retry := refreshRetryMin
	for {
		if ctx.Err() != nil {
			return nil
		}
		key, ttl, err := p.cached(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			if !p.knownLive() {
				_, e := p.terminal(err)
				return e
			}
			p.recoverableFailure()
			if err := p.wait(ctx, refreshRetryDelay(retry)); err != nil {
				if ctx.Err() != nil {
					return nil
				}
				_, e := p.terminal(err)
				return e
			}
			retry = increaseRefreshRetry(retry)
			continue
		}
		if live(key, ttl) {
			p.noteLive(ttl)
		}
		if !usable(key, ttl, p.margin) {
			if _, err := p.singleFlight(ctx, false, ""); err != nil {
				if ctx.Err() != nil {
					return nil
				}
				old, remaining, readErr := p.cached(ctx)
				if !(readErr == nil && live(old, remaining)) && !(readErr != nil && p.knownLive()) {
					_, e := p.terminal(err)
					return e
				}
				if readErr == nil {
					p.noteLive(remaining)
				}
				p.recoverableFailure()
				if err := p.wait(ctx, refreshRetryDelay(retry)); err != nil {
					if ctx.Err() != nil {
						return nil
					}
					_, e := p.terminal(err)
					return e
				}
				retry = increaseRefreshRetry(retry)
				continue
			}
			retry = refreshRetryMin
			continue
		}
		retry = refreshRetryMin
		delay := ttl - p.margin
		if delay > time.Minute {
			delay = time.Minute
		}
		if err := p.wait(ctx, delay); err != nil {
			if ctx.Err() != nil {
				return nil
			}
			_, e := p.terminal(err)
			return e
		}
	}
}
