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
	// closeBudget bounds one window close, and the final removal pass when
	// Run returns, so a shutdown never waits on a silent socket for long.
	closeBudget = 20 * time.Second
	// maxRefusals is how many consecutive refusals of one pair's Unsubscribe
	// release its slot without a reconnect. go-kis matches each verdict to
	// its (tr, key), so a repeated explicit refusal is the server's own
	// answer for that pair, and the pair is already out of go-kis's restore
	// list; holding the slot for the life of a stable connection would shrink
	// the shared budget for days.
	maxRefusals = 3
	// windowRetry is how long Run waits before asking the calendar again
	// when it cannot name the next window (for example a calendar that ends).
	windowRetry = time.Hour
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

// removal is one unconfirmed removal: whether its slot is still charged, and
// how many consecutive explicit refusals its Unsubscribe has had.
type removal struct {
	charged  bool
	refusals int
}

// Collector records expected-execution frames during the auction windows.
type Collector struct {
	cfg   Config
	now   func() time.Time
	sleep func(context.Context, time.Time) error

	// opMu serialises every session operation (window open and close,
	// reconcile, retry), so a retry never races a subscribe of the same pair.
	opMu sync.Mutex

	mu sync.Mutex
	// active holds the registrations being routed; each holds its slot.
	active map[Registration]bool
	// unconfirmed holds pairs whose Unsubscribe got no clean answer (a
	// timeout or a refusal on a live socket), so that socket may still hold
	// them. The value says whether the pair's slot is still charged: true
	// for a window close, false for a pair whose slot a higher-priority lane
	// took (it is never charged again). go-kis has already dropped these
	// pairs from its restore list, and since hk 7577 (internal/gokis) a restore never
	// brings a removed pair back, so the next reconnect proves them gone.
	unconfirmed map[Registration]removal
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
		active:      make(map[Registration]bool),
		unconfirmed: make(map[Registration]removal),
		queue:       make(chan Observation, cfg.Buffer),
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
		if !c.enqueue(Observation{Row: row, Record: rec.Raw}) {
			return
		}
	}
}

// enqueue hands a row to the writer without blocking. It checks closed and
// sends in one critical section, so no row lands in the queue after Run's
// final drain has started. It reports false once the collector is closed.
func (c *Collector) enqueue(obs Observation) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return false
	}
	select {
	case c.queue <- obs:
	default:
		if c.dropped.Add(1) == 1 {
			c.log().Warn("KIS 예상체결 기록 큐 초과, 행을 버립니다")
		}
	}
	return true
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
	defer c.finish(ctx, session)
	for ctx.Err() == nil {
		window, err := NextWindow(c.now(), c.cfg.Calendar)
		if err != nil {
			// A calendar that cannot name the next window (it ends, say)
			// must not stop collection for the rest of the process: wait
			// and ask again, so a reloaded calendar is picked up.
			c.log().Warn("다음 동시호가 창을 정하지 못해 잠시 뒤 다시 확인합니다", "reason", err.Error())
			if err := c.sleep(ctx, c.now().Add(windowRetry)); err != nil {
				return nil
			}
			c.retry(ctx, session)
			continue
		}
		// Retry unconfirmed removals between windows, so a removal a silent
		// socket left open is cleaned up before the next window.
		for c.hasUnconfirmed() && c.now().Before(window.SubscribeAt()) {
			next := c.now().Add(retryEvery)
			if next.After(window.SubscribeAt()) {
				next = window.SubscribeAt()
			}
			if err := c.sleep(ctx, next); err != nil {
				return nil
			}
			c.retry(ctx, session)
		}
		if err := c.sleep(ctx, window.SubscribeAt()); err != nil {
			return nil
		}
		c.runWindow(ctx, session, window)
	}
	return nil
}

// finish runs when Run returns: one bounded removal pass over the pairs still
// unconfirmed, then the release of every slot still charged. Those pairs are
// out of go-kis's restore list, so at worst one lives until the next
// reconnect; a slot charged for the rest of the process is the worse failure.
func (c *Collector) finish(ctx context.Context, session Session) {
	budget, cancel := context.WithTimeout(context.WithoutCancel(ctx), closeBudget)
	defer cancel()
	c.retry(budget, session)
	c.mu.Lock()
	defer c.mu.Unlock()
	for reg, pending := range c.unconfirmed {
		c.log().Warn("KIS 예상체결 구독 해제를 확인하지 못한 채 슬롯을 반납합니다", "tr", reg.TR, "symbol", reg.Symbol)
		if pending.charged {
			c.cfg.Slots.Release(slotID(reg))
		}
	}
	c.unconfirmed = make(map[Registration]removal)
}

// Reconnected tells the collector that the session reconnected and go-kis
// finished restoring its registrations. Every pair whose removal was
// unconfirmed before this notice is gone: it left go-kis's restore list when
// it was removed, the old socket died with whatever it held, and the restore
// sends only pairs still in the list. Their slots are released. It never
// blocks and makes no session call.
func (c *Collector) Reconnected() {
	c.mu.Lock()
	defer c.mu.Unlock()
	for reg, pending := range c.unconfirmed {
		if pending.charged {
			c.cfg.Slots.Release(slotID(reg))
		}
	}
	c.unconfirmed = make(map[Registration]removal)
}

func (c *Collector) hasUnconfirmed() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.unconfirmed) > 0
}

// removed reports whether an Unsubscribe outcome proves the pair gone: a
// success ACK, or go-kis's ErrNotConnected (the pair left the restore list and
// the socket that held it is closed). A timeout or a refusal on a live socket
// proves nothing: go-kis reports every nonzero rt_cd as a SubscribeError.
func removed(err error) bool {
	return err == nil || errors.Is(err, ws.ErrNotConnected)
}

func isRejection(err error) bool {
	var rejected *ws.SubscribeError
	return errors.As(err, &rejected)
}

// unconfirm records an Unsubscribe of reg that did not prove the pair gone.
// It runs under c.mu. A run of maxRefusals explicit refusals releases the
// slot and ends the retries; a timeout restarts the count.
func (c *Collector) unconfirm(reg Registration, pending removal, err error) {
	if isRejection(err) {
		pending.refusals++
	} else {
		pending.refusals = 0
	}
	if pending.refusals >= maxRefusals {
		c.log().Warn("KIS 예상체결 구독 해제가 거듭 거절되어 슬롯을 반납합니다", "tr", reg.TR, "symbol", reg.Symbol, "refusals", pending.refusals)
		delete(c.unconfirmed, reg)
		if pending.charged {
			c.cfg.Slots.Release(slotID(reg))
		}
		return
	}
	c.unconfirmed[reg] = pending
}

// call runs one session request with its own timeout under parent.
func call(parent context.Context, op func(context.Context, string, string) error, reg Registration) error {
	ctx, cancel := context.WithTimeout(parent, subscribeTimeout)
	defer cancel()
	return op(ctx, reg.TR, reg.Symbol)
}

// retry sends a plain Unsubscribe for each unconfirmed pair. It stops when ctx
// ends and takes opMu per pair, so it never holds a window transition for
// long; whatever it did not confirm stays recorded for the next pass. It never
// subscribes and never charges a slot.
func (c *Collector) retry(ctx context.Context, session Session) {
	c.mu.Lock()
	targets := make([]Registration, 0, len(c.unconfirmed))
	for reg := range c.unconfirmed {
		targets = append(targets, reg)
	}
	c.mu.Unlock()
	sort.Slice(targets, func(i, j int) bool { return slotID(targets[i]) < slotID(targets[j]) })
	for _, reg := range targets {
		if ctx.Err() != nil {
			return
		}
		c.retryOne(ctx, session, reg)
	}
}

func (c *Collector) retryOne(ctx context.Context, session Session, reg Registration) {
	c.opMu.Lock()
	defer c.opMu.Unlock()
	c.mu.Lock()
	_, queued := c.unconfirmed[reg]
	c.mu.Unlock()
	if !queued {
		return
	}
	err := call(ctx, session.Unsubscribe, reg)
	c.mu.Lock()
	defer c.mu.Unlock()
	// A reconnect notice may have settled the pair while the call ran.
	pending, ok := c.unconfirmed[reg]
	if !ok {
		return
	}
	if !removed(err) {
		c.unconfirm(reg, pending, err)
		return
	}
	delete(c.unconfirmed, reg)
	if pending.charged {
		c.cfg.Slots.Release(slotID(reg))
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
	c.retry(ctx, session)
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
		c.retry(ctx, session)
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
// session. It is the collector's only Subscribe. A failed subscribe is rolled
// back, and its slot released unless the rollback could not prove the wire
// registration gone (then the pair waits, charged, as unconfirmed).
func (c *Collector) subscribe(ctx context.Context, session Session, reg Registration) error {
	id := slotID(reg)
	// Claim an unconfirmed removal of the same pair before the wire
	// Subscribe: from here this call owns the pair's slot, so a reconnect
	// notice during the call cannot release the slot of a pair that is about
	// to be live.
	c.mu.Lock()
	prior, wasUnconfirmed := c.unconfirmed[reg]
	delete(c.unconfirmed, reg)
	c.mu.Unlock()
	if _, err := c.cfg.Slots.Admit(id, 0); err != nil {
		if wasUnconfirmed {
			// Not admitted, so not charged: keep removing it, never charge it.
			c.mu.Lock()
			c.unconfirmed[reg] = removal{refusals: prior.refusals}
			c.mu.Unlock()
		}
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
		if removed(uerr) {
			c.cfg.Slots.Release(id)
		} else {
			c.unconfirm(reg, removal{charged: true}, uerr)
		}
		c.mu.Unlock()
		return err
	}
	c.mu.Lock()
	c.active[reg] = true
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
		// The slot is gone already: the pair is only removed (and retried),
		// never charged or subscribed again.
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

// unsubscribe removes the wire registration under parent. charged says
// whether the collector still holds the pair's slot. A removal that proves the
// pair gone releases that slot; any other outcome leaves the pair unconfirmed,
// its slot (if any) still charged, until a retry succeeds, the next reconnect
// notice, or Run's return.
func (c *Collector) unsubscribe(parent context.Context, session Session, reg Registration, charged bool) {
	err := call(parent, session.Unsubscribe, reg)
	c.mu.Lock()
	defer c.mu.Unlock()
	if !removed(err) {
		c.log().Warn("KIS 예상체결 구독 해제 미확인, 확인될 때까지 슬롯을 점유합니다", "tr", reg.TR, "symbol", reg.Symbol)
		c.unconfirm(reg, removal{charged: charged}, err)
		return
	}
	if charged {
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
