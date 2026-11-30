package krauction

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/mgh3326/fillwire/internal/gokis/kis/ws"
	"github.com/mgh3326/fillwire/internal/marketminute"
	"github.com/mgh3326/fillwire/internal/ratebudget"
)

const (
	// DefaultBuffer bounds the queue between Handle and the writer.
	DefaultBuffer = 4096
	// maxBatch bounds one writer call.
	maxBatch = 256
	// subscribeTimeout bounds one Subscribe or Unsubscribe round trip.
	subscribeTimeout = 2 * time.Second
	// reconcileEvery is how often a window checks that the shared budget
	// still holds its slots (another lane may demote them).
	reconcileEvery = 5 * time.Second
	// drainTimeout bounds the shutdown flush of the queue.
	drainTimeout = 5 * time.Second
	// retryEvery is how often a removal that could not be confirmed is
	// retried between windows.
	retryEvery = time.Minute
	// closeBudget bounds one window close, so a shutdown that closes the
	// window never waits on a silent socket for long; what it cannot
	// confirm stays charged and is retried.
	closeBudget = 20 * time.Second
	// removalRetention is how long removed pairs stay subject to the
	// post-reconnect sweep. Each reconnect notice and each removal extends
	// it, so a chain of overlapping reconnects (each restoring a snapshot
	// taken before the previous sweep) is swept after every notice.
	removalRetention = 10 * time.Minute
	// MaxRegistrations bounds Limit: the shared session budget is itself at
	// most 40 (cmd/fillwire kisTapeLimitMax; KIS's numeric per-session cap is
	// unverified).
	MaxRegistrations = 40
)

// Session is the shared KIS websocket session (the same surface the book
// and trade recorder uses): the collector only subscribes and unsubscribes.
type Session interface {
	Subscribe(ctx context.Context, tr, key string) error
	Unsubscribe(ctx context.Context, tr, key string) error
	UnsubscribeUnheld(ctx context.Context, tr, key string) error
}

// Config is the collector configuration.
type Config struct {
	// Targets are the KR issue codes in priority order (the book and trade
	// recorder's KR targets, from auto_trader's research-minutes list).
	Targets []string
	// Universe, when set, adds preferred shares and NXT feeds. Nil plans the
	// targets' KRX feeds only.
	Universe Universe
	// Slots is the shared session subscription budget. The collector admits
	// at the lowest priority, so it never evicts another lane's entry.
	Slots *ratebudget.Slots
	// Limit caps the registrations one window asks for (1..40).
	Limit    int
	Calendar *marketminute.Calendar
	Writer   Writer
	Logger   *slog.Logger
	Buffer   int
	// Now and Sleep are the clock; nil uses the wall clock. Sleep returns
	// when until is reached or ctx ends (with ctx's error).
	Now   func() time.Time
	Sleep func(ctx context.Context, until time.Time) error
}

// Stats are the collector's counters.
type Stats struct {
	Planned        int    `json:"planned"`
	Preferred      int    `json:"preferred"`
	Capped         int    `json:"capped"`
	Admitted       int    `json:"admitted"`
	Refused        int    `json:"refused"`
	Failed         int    `json:"failed"`
	Records        uint64 `json:"records"`
	Unsubscribed   uint64 `json:"unsubscribed"`
	RefusedRecords uint64 `json:"refused_records"`
	Malformed      uint64 `json:"malformed"`
	Dropped        uint64 `json:"dropped"`
	WriteFailed    uint64 `json:"write_failed"`
	Result
}

// Collector records expected-execution frames during the auction windows.
type Collector struct {
	cfg   Config
	now   func() time.Time
	sleep func(context.Context, time.Time) error

	// opMu serialises every session operation (window open and close,
	// reconcile, sweep), so a sweep never races a subscribe of the same pair.
	opMu sync.Mutex

	mu     sync.Mutex
	active map[Registration]bool
	// stale holds registrations whose removal was not confirmed: the wire
	// registration may still be live, so the slot stays charged until a
	// later unsubscribe or a reconnect proves it gone (sweep).
	stale map[Registration]bool
	// removed holds registrations removed since the last reconnect sweep.
	// go-kis restores a snapshot of its list after a reconnect, so a pair
	// removed while that restore runs can come back; the sweep after the
	// reconnect notice removes it again.
	removed     map[Registration]bool
	retainUntil time.Time
	reconnect   chan struct{}
	batchID     string
	closed      bool
	stats       Stats

	queue          chan Observation
	records        atomic.Uint64
	unsubscribed   atomic.Uint64
	refusedRecords atomic.Uint64
	malformed      atomic.Uint64
	dropped        atomic.Uint64
	writeFailed    atomic.Uint64
}

// New validates the configuration; it subscribes nothing.
func New(cfg Config) (*Collector, error) {
	switch {
	case len(cfg.Targets) == 0:
		return nil, errors.New("krauction: targets are required")
	case cfg.Slots == nil:
		return nil, errors.New("krauction: shared subscription budget is required")
	case cfg.Limit < 1 || cfg.Limit > MaxRegistrations:
		return nil, fmt.Errorf("krauction: registration limit must be 1..%d", MaxRegistrations)
	case cfg.Calendar == nil:
		return nil, errors.New("krauction: calendar is required")
	case cfg.Writer == nil:
		return nil, errors.New("krauction: writer is required")
	}
	for _, symbol := range cfg.Targets {
		if !symbolPattern.MatchString(symbol) {
			return nil, fmt.Errorf("krauction: invalid KR target %q", symbol)
		}
	}
	if cfg.Buffer <= 0 {
		cfg.Buffer = DefaultBuffer
	}
	now := cfg.Now
	if now == nil {
		now = time.Now
	}
	sleep := cfg.Sleep
	if sleep == nil {
		sleep = sleepUntil
	}
	return &Collector{
		cfg: cfg, now: now, sleep: sleep,
		active:    make(map[Registration]bool),
		stale:     make(map[Registration]bool),
		removed:   make(map[Registration]bool),
		reconnect: make(chan struct{}, 1),
		queue:     make(chan Observation, cfg.Buffer),
	}, nil
}

func sleepUntil(ctx context.Context, until time.Time) error {
	timer := time.NewTimer(time.Until(until))
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func (c *Collector) log() *slog.Logger {
	if c.cfg.Logger != nil {
		return c.cfg.Logger
	}
	return slog.New(slog.DiscardHandler)
}

// Handle routes one realtime frame. It runs on the session reader's
// goroutine and never blocks: rows go to a bounded queue and are dropped
// (counted) under backpressure.
func (c *Collector) Handle(ev ws.Event) {
	if _, ok := VenueOf(ev.TR); !ok {
		return
	}
	received := ev.ReceivedAt
	if received.IsZero() {
		received = c.now()
	}
	_, records, err := ParseFrame(ev.Raw)
	if err != nil {
		if !errors.Is(err, ErrNotRealtime) && !errors.Is(err, ErrUnsupportedTR) {
			c.malformed.Add(1)
		}
		return
	}
	for _, rec := range records {
		c.records.Add(1)
		symbol := ""
		if len(rec.Fields) > fieldSymbol {
			symbol = strings.TrimSpace(rec.Fields[fieldSymbol])
		}
		c.mu.Lock()
		live, batch, closed := c.active[Registration{TR: rec.TR, Symbol: symbol}], c.batchID, c.closed
		c.mu.Unlock()
		if closed {
			return
		}
		if !live {
			c.unsubscribed.Add(1)
			continue
		}
		row, err := BuildRow(rec, received, c.cfg.Calendar, batch)
		if err != nil {
			c.refusedRecords.Add(1)
			continue
		}
		select {
		case c.queue <- Observation{Row: row, Record: rec.Raw}:
		default:
			if c.dropped.Add(1) == 1 {
				c.log().Warn("KIS 예상체결 기록 큐 초과, 행을 버립니다")
			}
		}
	}
}

// Stats returns the counters.
func (c *Collector) Stats() Stats {
	c.mu.Lock()
	out := c.stats
	c.mu.Unlock()
	out.Records = c.records.Load()
	out.Unsubscribed = c.unsubscribed.Load()
	out.RefusedRecords = c.refusedRecords.Load()
	out.Malformed = c.malformed.Load()
	out.Dropped = c.dropped.Load()
	out.WriteFailed = c.writeFailed.Load()
	return out
}

// Run subscribes around each auction window until ctx ends, then removes
// its registrations and flushes the queue. It returns nil on shutdown.
func (c *Collector) Run(ctx context.Context, session Session) error {
	writerCtx, stopWriter := context.WithCancel(context.Background())
	writerDone := make(chan struct{})
	go func() {
		defer close(writerDone)
		c.writeLoop(writerCtx)
	}()
	defer func() {
		c.mu.Lock()
		c.closed = true
		c.mu.Unlock()
		stopWriter()
		<-writerDone
	}()
	sweepCtx, stopSweep := context.WithCancel(ctx)
	sweepDone := make(chan struct{})
	go func() {
		defer close(sweepDone)
		for {
			select {
			case <-sweepCtx.Done():
				return
			case <-c.reconnect:
				c.sweep(sweepCtx, session, true)
			}
		}
	}()
	defer func() {
		stopSweep()
		<-sweepDone
	}()
	for ctx.Err() == nil {
		window, err := NextWindow(c.now(), c.cfg.Calendar)
		if err != nil {
			return err
		}
		// Retry unconfirmed removals until they are proven gone, so a
		// failed close never keeps shared slots charged until tomorrow.
		for c.hasStale() && c.now().Before(window.SubscribeAt()) {
			next := c.now().Add(retryEvery)
			if next.After(window.SubscribeAt()) {
				next = window.SubscribeAt()
			}
			if err := c.sleep(ctx, next); err != nil {
				return nil
			}
			c.sweep(ctx, session, false)
		}
		if err := c.sleep(ctx, window.SubscribeAt()); err != nil {
			return nil
		}
		c.runWindow(ctx, session, window)
	}
	return nil
}

// Reconnected tells the collector that the session reconnected and go-kis
// finished restoring its registrations. It never blocks: the sweep runs on
// the collector's own goroutine.
func (c *Collector) Reconnected() {
	c.mu.Lock()
	c.retain()
	c.mu.Unlock()
	select {
	case c.reconnect <- struct{}{}:
	default:
	}
}

// retain extends the removal retention; it runs under c.mu.
func (c *Collector) retain() {
	if until := c.now().Add(removalRetention); until.After(c.retainUntil) {
		c.retainUntil = until
	}
}

func (c *Collector) hasStale() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.stale) > 0
}

func isRejection(err error) bool {
	var rejected *ws.SubscribeError
	return errors.As(err, &rejected)
}

// call runs one session request with its own timeout under parent.
func call(parent context.Context, op func(context.Context, string, string) error, reg Registration) error {
	ctx, cancel := context.WithTimeout(parent, subscribeTimeout)
	defer cancel()
	return op(ctx, reg.TR, reg.Symbol)
}

// markStale records an unconfirmed removal and keeps (or puts back) its
// slot charged, so the budget never hands out capacity the broker may still
// hold. It runs under c.mu.
func (c *Collector) markStale(reg Registration) {
	if !c.stale[reg] {
		_, _ = c.cfg.Slots.Admit(slotID(reg), 0)
	}
	c.stale[reg] = true
}

// sweep removes registrations this collector does not want that may still
// be live: unconfirmed removals (stale) and, after a reconnect notice, pairs
// removed within the retention that the restore may have revived. Only a
// success ACK proves a pair gone: go-kis reports every nonzero rt_cd as a
// SubscribeError, so a refusal proves nothing. A stale pair refused again is
// registered once more and removed, and that removal's success is the
// proof; its slot is charged throughout. The sweep stops when ctx ends and
// takes opMu per pair, so it never holds a window transition for long;
// whatever it did not finish stays recorded for the next pass.
func (c *Collector) sweep(ctx context.Context, session Session, afterReconnect bool) {
	c.mu.Lock()
	if c.now().After(c.retainUntil) {
		c.removed = make(map[Registration]bool)
	}
	var targets []Registration
	for reg := range c.stale {
		targets = append(targets, reg)
	}
	if afterReconnect {
		for reg := range c.removed {
			if !c.stale[reg] {
				targets = append(targets, reg)
			}
		}
	}
	c.mu.Unlock()
	sort.Slice(targets, func(i, j int) bool { return slotID(targets[i]) < slotID(targets[j]) })
	for _, reg := range targets {
		if ctx.Err() != nil {
			return
		}
		c.sweepOne(ctx, session, reg)
	}
}

func (c *Collector) sweepOne(ctx context.Context, session Session, reg Registration) {
	c.opMu.Lock()
	defer c.opMu.Unlock()
	c.mu.Lock()
	live, stale := c.active[reg], c.stale[reg]
	c.mu.Unlock()
	if live {
		return
	}
	err := call(ctx, session.Unsubscribe, reg)
	if err != nil && stale && isRejection(err) {
		// Prove the removal with a success ACK: register the pair again (its
		// slot is already charged) and remove it.
		if serr := call(ctx, session.Subscribe, reg); serr == nil || isRejection(serr) {
			err = call(ctx, session.Unsubscribe, reg)
		}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	switch {
	case err == nil && stale:
		delete(c.stale, reg)
		c.cfg.Slots.Release(slotID(reg))
	case err == nil:
	default:
		c.markStale(reg)
	}
}

// runWindow plans, subscribes, holds the window open, then removes every
// registration it added.
func (c *Collector) runWindow(ctx context.Context, session Session, window Window) {
	batch := fmt.Sprintf("fillwire-auction-kr-%s-%s", window.Start.UTC().Format("20060102T1504Z"), randomHex())
	before := c.Stats()
	plan := c.plan(ctx)
	c.mu.Lock()
	c.batchID = batch
	c.stats.Planned += len(plan.Registrations)
	c.stats.Preferred += plan.Preferred
	c.stats.Capped += plan.Capped
	c.mu.Unlock()
	c.sweep(ctx, session, false)
	c.opMu.Lock()
	var admitted, refused, failed int
	for _, reg := range plan.Registrations {
		if ctx.Err() != nil {
			break
		}
		switch err := c.subscribe(ctx, session, reg); {
		case err == nil:
			admitted++
		case isRefusal(err):
			refused++
		default:
			failed++
			c.log().Warn("KIS 예상체결 구독 실패", "tr", reg.TR, "symbol", reg.Symbol, "reason", err.Error())
		}
	}
	c.opMu.Unlock()
	c.mu.Lock()
	c.stats.Admitted += admitted
	c.stats.Refused += refused
	c.stats.Failed += failed
	c.mu.Unlock()
	c.log().Info("KIS 예상체결 구독 시작", "phase", string(window.Phase), "batch_id", batch,
		"planned", len(plan.Registrations), "preferred", plan.Preferred, "capped", plan.Capped,
		"universe", plan.UniverseKnown, "admitted", admitted, "refused", refused, "failed", failed)

	end := window.UnsubscribeAt()
	for ctx.Err() == nil {
		next := c.now().Add(reconcileEvery)
		if !next.Before(end) {
			next = end
		}
		if err := c.sleep(ctx, next); err != nil {
			break
		}
		if !c.now().Before(end) {
			break
		}
		c.reconcile(ctx, session)
		c.sweep(ctx, session, false)
	}
	c.closeWindow(ctx, session)
	// The window's own counts. Rows still queued are written after this
	// line and counted in the next window's (or the shutdown) totals.
	after := c.Stats()
	c.log().Info("KIS 예상체결 구독 종료", "phase", string(window.Phase), "batch_id", batch,
		"records", after.Records-before.Records, "unsubscribed", after.Unsubscribed-before.Unsubscribed,
		"refused_records", after.RefusedRecords-before.RefusedRecords, "malformed", after.Malformed-before.Malformed,
		"dropped", after.Dropped-before.Dropped, "write_failed", after.WriteFailed-before.WriteFailed,
		"inserted", after.Inserted-before.Inserted, "already_present", after.AlreadyPresent-before.AlreadyPresent,
		"would_write", after.WouldWrite-before.WouldWrite)
}

// plan reads the universe (bounded) and builds the window's registrations.
// A failed read plans the targets' KRX feeds only.
func (c *Collector) plan(ctx context.Context) PlanResult {
	if c.cfg.Universe == nil {
		return Plan(c.cfg.Targets, nil, false, c.cfg.Limit)
	}
	lookupCtx, cancel := context.WithTimeout(ctx, LookupTimeout)
	defer cancel()
	rows, err := c.cfg.Universe.Lookup(lookupCtx, Prefixes(c.cfg.Targets))
	if err != nil {
		c.log().Warn("KR 종목 유니버스를 읽지 못해 대상의 KRX 예상체결만 구독합니다", "reason", "universe_unavailable")
		return Plan(c.cfg.Targets, nil, false, c.cfg.Limit)
	}
	return Plan(c.cfg.Targets, rows, true, c.cfg.Limit)
}

func slotID(reg Registration) string { return "auction-" + reg.TR + "-" + reg.Symbol }

func isRefusal(err error) bool {
	var refusal *ratebudget.Refusal
	return errors.As(err, &refusal)
}

// subscribe takes a slot at the lowest priority, then registers on the
// session. A failed subscribe releases the slot unless the rollback could
// not prove the wire registration gone.
func (c *Collector) subscribe(ctx context.Context, session Session, reg Registration) error {
	id := slotID(reg)
	if _, err := c.cfg.Slots.Admit(id, 0); err != nil {
		return err
	}
	callCtx, cancel := context.WithTimeout(ctx, subscribeTimeout)
	err := session.Subscribe(callCtx, reg.TR, reg.Symbol)
	cancel()
	if err != nil {
		cleanCtx, clean := context.WithTimeout(context.WithoutCancel(ctx), subscribeTimeout)
		uerr := session.UnsubscribeUnheld(cleanCtx, reg.TR, reg.Symbol)
		clean()
		c.mu.Lock()
		if uerr == nil {
			c.cfg.Slots.Release(id)
		} else {
			c.stale[reg] = true
		}
		c.mu.Unlock()
		return err
	}
	c.mu.Lock()
	c.active[reg] = true
	delete(c.stale, reg)
	delete(c.removed, reg)
	c.mu.Unlock()
	return nil
}

// reconcile removes a registration whose slot the shared budget no longer
// holds (a higher-priority lane demoted it).
func (c *Collector) reconcile(ctx context.Context, session Session) {
	c.opMu.Lock()
	defer c.opMu.Unlock()
	held := make(map[string]bool)
	for _, h := range c.cfg.Slots.Held() {
		held[h.ID] = true
	}
	c.mu.Lock()
	var lost []Registration
	for reg := range c.active {
		if !held[slotID(reg)] {
			lost = append(lost, reg)
			delete(c.active, reg)
		}
	}
	c.mu.Unlock()
	for _, reg := range lost {
		c.log().Warn("KIS 예상체결 구독이 예산 강등으로 해제됩니다", "tr", reg.TR, "symbol", reg.Symbol)
		c.unsubscribe(ctx, session, reg, false)
	}
}

// closeWindow stops routing, then removes every registration it added.
func (c *Collector) closeWindow(ctx context.Context, session Session) {
	c.opMu.Lock()
	defer c.opMu.Unlock()
	c.mu.Lock()
	regs := make([]Registration, 0, len(c.active))
	for reg := range c.active {
		regs = append(regs, reg)
	}
	c.active = make(map[Registration]bool)
	c.mu.Unlock()
	budget, cancel := context.WithTimeout(context.WithoutCancel(ctx), closeBudget)
	defer cancel()
	for _, reg := range regs {
		c.unsubscribe(budget, session, reg, true)
	}
}

// unsubscribe removes the wire registration under parent. Only a success
// ACK releases the slot; any other outcome keeps it charged (or, for a
// demoted slot, charges it again) until sweep proves the pair gone.
func (c *Collector) unsubscribe(parent context.Context, session Session, reg Registration, release bool) {
	err := call(parent, session.Unsubscribe, reg)
	c.mu.Lock()
	defer c.mu.Unlock()
	c.removed[reg] = true
	c.retain()
	if err != nil {
		c.log().Warn("KIS 예상체결 구독 해제 미확인, 확인될 때까지 슬롯을 점유합니다", "tr", reg.TR, "symbol", reg.Symbol)
		if release {
			c.stale[reg] = true
		} else {
			c.markStale(reg)
		}
		return
	}
	if release {
		c.cfg.Slots.Release(slotID(reg))
	}
}

// writeLoop drains the queue in batches until stop ends, then flushes what
// is queued for at most drainTimeout. Each write is bounded by the writer's
// own deadline, not by the module's context, so a shutdown does not abort a
// transaction halfway.
func (c *Collector) writeLoop(stop context.Context) {
	for {
		select {
		case <-stop.Done():
			c.drain()
			return
		case first := <-c.queue:
			c.write(context.Background(), c.collect(first))
		}
	}
}

func (c *Collector) collect(first Observation) []Observation {
	batch := []Observation{first}
	for len(batch) < maxBatch {
		select {
		case obs := <-c.queue:
			batch = append(batch, obs)
		default:
			return batch
		}
	}
	return batch
}

func (c *Collector) write(ctx context.Context, batch []Observation) {
	result, err := c.cfg.Writer.Write(ctx, batch)
	if err != nil {
		c.writeFailed.Add(uint64(len(batch)))
		c.log().Warn("KIS 예상체결 쓰기 실패", "rows", len(batch), "reason", "write_failed")
		return
	}
	c.mu.Lock()
	c.stats.Add(result)
	c.mu.Unlock()
}

func (c *Collector) drain() {
	deadline := time.Now().Add(drainTimeout)
	for time.Now().Before(deadline) {
		select {
		case first := <-c.queue:
			ctx, cancel := context.WithDeadline(context.Background(), deadline)
			c.write(ctx, c.collect(first))
			cancel()
		default:
			return
		}
	}
	for {
		select {
		case <-c.queue:
			c.dropped.Add(1)
		default:
			return
		}
	}
}

func randomHex() string {
	var b [4]byte
	_, _ = rand.Read(b[:])
	return hex.EncodeToString(b[:])
}
