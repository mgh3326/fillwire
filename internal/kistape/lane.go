// Package kistape records KIS order-book and trade websocket frames for a
// configured target list into UTC-day JSONL evidence files.
//
// The lane never dials a websocket and never places an order. It adds
// subscriptions on the KIS session fillwire already owns: domestic
// H0STASP0/H0STCNT0 (KRX), H0NXASP0 (NXT), and overseas HDFSASP0/HDFSCNT0.
// Registration capacity is the shared session subscription budget in
// internal/ratebudget: the fixed consumers (fill notices, the [books] lane,
// the safety margin) reserve their slots first, and the recorder admits at
// the lowest priority so it can never evict or starve an existing
// subscription. A registration that does not fit is refused (budget_cut) and
// logged; the recorder then skips it.
//
// Output is one JSONL file per market per day,
// <dir>/kis-book/<UTC date>/kr.jsonl (or us.jsonl) and kis-trade the same.
// Every line carries the receive time from the local clock, the provider time
// fields exactly as given, session/venue, the symbol in DB dot format for US,
// and the raw frame. Closed days are gzip-compressed on roll like the Upbit
// recorder. A reconnect writes a resync line; gaps are never back-filled.
package kistape

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/mgh3326/fillwire/internal/book"
	"github.com/mgh3326/fillwire/internal/bookfeed"
	"github.com/mgh3326/fillwire/internal/gokis/kis/ws"
	"github.com/mgh3326/fillwire/internal/marketminute"
	"github.com/mgh3326/fillwire/internal/ratebudget"
	"github.com/mgh3326/fillwire/internal/recording"
	"github.com/redis/go-redis/v9"
)

const (
	// DefaultBuffer bounds the write queue between Handle and the sink.
	DefaultBuffer = 1024
	maxBuffer     = 65536
	// DefaultMaxLen bounds the optional Redis mirror streams.
	DefaultMaxLen = 100000

	// subscribeTimeout bounds one Subscribe or Unsubscribe round trip.
	subscribeTimeout = 2 * time.Second
	// drainTimeout bounds the shutdown flush of the write queue.
	drainTimeout = 2 * time.Second
	// statsInterval is the periodic health log cadence.
	statsInterval = time.Minute
	// staleAfter is how long a subscribed stream may stay silent before the
	// health log marks it stale.
	staleAfter = 5 * time.Minute
)

// RedisStreamPrefix prefixes the optional mirror streams: one stream per
// output file, e.g. kistape:kis-book:kr.
const RedisStreamPrefix = "kistape:"

var (
	// ErrClosed is returned once the lane has been closed.
	ErrClosed = errors.New("kistape: lane closed")
	// ErrNotAttached is returned by exports before Attach bound a session.
	ErrNotAttached = errors.New("kistape: lane not attached")
)

// Session is one KIS websocket connection. The lane only subscribes and
// unsubscribes on it; the fills reader owns dialing and the event channel.
type Session interface {
	Subscribe(ctx context.Context, tr, key string) error
	Unsubscribe(ctx context.Context, tr, key string) error
	// UnsubscribeUnheld cleans up after a failed Subscribe: it reaches the
	// wire only while no lane holds the pair, so a rollback cannot remove
	// another lane's live feed.
	UnsubscribeUnheld(ctx context.Context, tr, key string) error
}

// Config is the whole lane configuration. Targets are the configured list in
// order: the first entries are registered first. Slots is the session
// subscription budget shared with the other lanes; the fixed consumers must
// have reserved their slots before this lane is built.
type Config struct {
	Targets []Target
	// FetchTargets is optional. RefreshInterval controls its session cadence.
	FetchTargets    func(context.Context) ([]Target, error)
	RefreshInterval time.Duration
	// Slots is required and shared: its capacity is the session registration
	// limit the operator configured. The recorder admits at priority 0, so it
	// can never evict another lane's entry.
	Slots *ratebudget.Slots
	// Session is recorded on every line: "live" or "mock".
	Session string
	// Calendar, when set, supplies Korean trading days and regular-session
	// bounds for NXT's holiday and special-day windows.
	Calendar *marketminute.Calendar
	// PreserveAfternoonTrades keeps the KRX trade feed for minute bars.
	PreserveAfternoonTrades bool
	// Sink writes the JSONL partitions; it must be built with the kis-book
	// and kis-trade stream names.
	Sink *recording.Sink
	// Redis, when non-nil, mirrors each written line to
	// kistape:<stream>:<market> and publishes each domestic order book to
	// book:kis:<symbol> (internal/bookfeed), both with MAXLEN ~ MaxLen. Nil
	// disables the mirror.
	Redis  redis.Cmdable
	MaxLen int64
	Buffer int
	Now    func() time.Time
	Logger *slog.Logger
}

// SymbolStats is the per-symbol health view.
type SymbolStats struct {
	// FramesMinute is the frame count in the current receive minute.
	FramesMinute uint64 `json:"frames_minute"`
	// LastReceive is the most recent frame's receive time; zero when the
	// stream has produced nothing this attempt.
	LastReceive time.Time `json:"last_receive"`
	// Stale reports that a live subscription has been silent past staleAfter.
	Stale bool `json:"stale"`
}

// Stats is the process-local counter set.
type Stats struct {
	Written uint64 `json:"written"`
	Dropped uint64 `json:"dropped"`
	Refused uint64 `json:"refused"`
	// Evicted counts registrations a shared-budget demotion removed from
	// accounting; the lane then unsubscribed the wire registration.
	Evicted    uint64 `json:"evicted"`
	Reconnects uint64 `json:"reconnects"`
	// MirrorDropped counts lines the Redis mirror queue could not accept.
	// Mirror loss never affects the JSONL record.
	MirrorDropped uint64                  `json:"mirror_dropped"`
	Symbols       map[string]*SymbolStats `json:"symbols"`
}

// AttachResult is the outcome of one attach pass over the configured
// targets: how many registrations were acknowledged, how many the shared
// budget refused, and how many the session failed. The module uses it to
// tell a fully refused configuration from a transient subscribe failure.
type AttachResult struct {
	Admitted int
	Refused  int
	Failed   int
}

type regKey struct {
	tr, id string
}

// registration is one live session registration this lane added. id is the
// frame-match key: the issue code for domestic streams, the RSYM realtime
// symbol (D+venue+symbol) for overseas.
type registration struct {
	tr     string
	id     string
	key    string
	stream string
	market string
	venue  string
	symbol string // output symbol: KR code or DB dot form
}

// writeItem is one outbound JSONL line plus its destination.
type writeItem struct {
	stream string
	market string
	line   recordLine
}

// recordLine is one JSONL record. ProviderTime carries the provider time
// fields verbatim as the frame delivers them; Raw is the whole frame.
type recordLine struct {
	Kind         string            `json:"kind"`
	ReceivedAt   time.Time         `json:"received_at"`
	Session      string            `json:"session"`
	Market       string            `json:"market"`
	Venue        string            `json:"venue"`
	TR           string            `json:"tr"`
	Symbol       string            `json:"symbol,omitempty"`
	ProviderTime map[string]string `json:"provider_time,omitempty"`
	Raw          string            `json:"raw,omitempty"`
	Reason       string            `json:"reason,omitempty"`
	// depth is the parsed domestic order book behind a book line, which the
	// mirror also publishes to book:kis:<symbol>. It is never written to JSONL.
	depth *book.BookRecord
}

type symbolStat struct {
	minute     time.Time
	frames     uint64
	lastRecv   time.Time
	subscribed bool
}

// Lane is a started book-and-trade recorder. The zero value is not usable.
type Lane struct {
	cfg Config
	now func() time.Time

	mu        sync.Mutex
	session   Session
	regs      map[regKey]*registration
	stats     map[string]*symbolStat // key: "<tr>:<id>"
	stale     map[regKey]bool        // wire pairs with unconfirmed removal
	evicted   map[string]bool        // slot ids demoted before their subscribe landed
	closed    bool
	queue     chan writeItem
	mirror    chan writeItem
	demote    chan string
	reconnect chan struct{}

	// Owned by the subscription loop after regular Attach finishes.
	nxtActive   bool
	nxtTrades   map[string]nxtTradeState
	nxtRejected map[string]bool // definitive loan rejections for the current window

	cancel   context.CancelFunc
	workers  sync.WaitGroup
	written  atomic.Uint64
	dropped  atomic.Uint64
	refused  atomic.Uint64
	evictedN atomic.Uint64
	mirrDrop atomic.Uint64
	reconn   atomic.Uint64
}

// New validates the configuration. It dials nothing: Attach binds the lane to
// the session the fills reader already has.
func New(cfg Config) (*Lane, error) {
	if cfg.Slots == nil {
		return nil, errors.New("kistape: shared subscription budget is required")
	}
	if cfg.Session != "live" && cfg.Session != "mock" {
		return nil, errors.New("kistape: session must be live or mock")
	}
	if cfg.Sink == nil {
		return nil, errors.New("kistape: recording sink is required")
	}
	if err := validateRegistrations(cfg.Targets); err != nil {
		return nil, err
	}
	if cfg.FetchTargets != nil && cfg.RefreshInterval <= 0 {
		return nil, errors.New("kistape: positive refresh interval is required")
	}
	if cfg.MaxLen <= 0 {
		cfg.MaxLen = DefaultMaxLen
	}
	if cfg.Buffer <= 0 {
		cfg.Buffer = DefaultBuffer
	}
	if cfg.Buffer > maxBuffer {
		return nil, errors.New("kistape: buffer out of range")
	}
	now := cfg.Now
	if now == nil {
		now = time.Now
	}
	l := &Lane{
		cfg:         cfg,
		now:         now,
		regs:        make(map[regKey]*registration),
		stats:       make(map[string]*symbolStat),
		stale:       make(map[regKey]bool),
		evicted:     make(map[string]bool),
		queue:       make(chan writeItem, cfg.Buffer),
		mirror:      make(chan writeItem, cfg.Buffer),
		demote:      make(chan string, cfg.Buffer),
		reconnect:   make(chan struct{}, 1),
		nxtTrades:   make(map[string]nxtTradeState),
		nxtRejected: make(map[string]bool),
	}
	// A shared-budget demotion frees the slot without telling this lane; the
	// hook hands the id to demoteLoop, which removes the wire registration.
	// The callback runs under the budget lock: only a non-blocking send.
	cfg.Slots.OnDemote = func(id string) {
		select {
		case l.demote <- id:
		default:
		}
	}
	return l, nil
}

func validateRegistrations(targets []Target) error {
	if len(targets) == 0 {
		return errors.New("kistape: targets are required")
	}
	seen := make(map[[2]string]bool, len(targets)*2)
	for _, t := range targets {
		if err := ValidateTarget(t); err != nil {
			return err
		}
		for _, reg := range t.registrations() {
			if seen[reg] {
				return fmt.Errorf("kistape: duplicate subscription %s %s", reg[0], reg[1])
			}
			seen[reg] = true
		}
	}
	return nil
}

// Attach binds the lane to the live session and registers the configured
// targets in order. Each registration first takes a budget slot at the lowest
// priority, so the recorder can never evict another lane's entry; a refused
// slot is logged and skipped. It runs off the fills reader goroutine and
// returns after the pass.
func (l *Lane) Attach(ctx context.Context, session Session) AttachResult {
	var result AttachResult
	if session == nil {
		return result
	}
	l.mu.Lock()
	if l.session != nil || l.closed {
		l.mu.Unlock()
		return result
	}
	runCtx, cancel := context.WithCancel(ctx)
	l.session, l.cancel = session, cancel
	l.workers.Add(4)
	l.mu.Unlock()

	regularAttached := make(chan struct{})
	defer close(regularAttached)
	go func() { defer l.workers.Done(); l.writeLoop(runCtx) }()
	go func() { defer l.workers.Done(); l.statsLoop(runCtx) }()
	go func() { defer l.workers.Done(); l.subscriptionLoop(runCtx, session, regularAttached) }()
	go func() { defer l.workers.Done(); l.mirrorLoop(runCtx) }()

	for _, t := range l.cfg.Targets {
		if runCtx.Err() != nil {
			return result
		}
		for _, reg := range t.registrations() {
			tr, key := reg[0], reg[1]
			err := l.subscribe(runCtx, session, t, tr, key, true)
			l.countSubscribe(runCtx, tr, key, err, &result)
		}
	}
	return result
}

func (l *Lane) countSubscribe(ctx context.Context, tr, key string, err error, result *AttachResult) {
	if err == nil {
		result.Admitted++
		return
	}
	if errors.Is(err, ErrClosed) || ctx.Err() != nil {
		return
	}
	var refusal *ratebudget.Refusal
	if errors.As(err, &refusal) {
		result.Refused++
		l.refused.Add(1)
		l.log().Warn("KIS 기록 구독 예산 거부", "tr", tr, "key", key, "code", string(refusal.Code))
		return
	}
	result.Failed++
	l.log().Warn("KIS 기록 구독 실패", "tr", tr, "key", key, "reason", err.Error())
}

func (l *Lane) log() *slog.Logger {
	if l.cfg.Logger != nil {
		return l.cfg.Logger
	}
	return slog.New(slog.DiscardHandler)
}

// subscribe takes a slot at the lowest priority, then registers on the
// session. The slot is released when the subscribe fails, and a failed
// rollback unsubscribe keeps the slot charged until removal is confirmed.
func (l *Lane) subscribe(ctx context.Context, session Session, t Target, tr, key string, allowDemotion bool) error {
	priority := 0
	if tr == TRNXTBook {
		priority = -1
	}
	return l.subscribeAtPriority(ctx, session, t, tr, key, priority, allowDemotion)
}

func (l *Lane) subscribeAtPriority(ctx context.Context, session Session, t Target, tr, key string, priority int, allowDemotion bool) error {
	id := slotID(tr, key)
	var err error
	if allowDemotion {
		_, err = l.cfg.Slots.Admit(id, priority)
	} else {
		err = l.cfg.Slots.AdmitWithoutDemotion(id, priority)
	}
	if err != nil {
		return err
	}
	callCtx, cancel := context.WithTimeout(ctx, subscribeTimeout)
	err = session.Subscribe(callCtx, tr, key)
	cancel()
	if tr == TRNXTBook && priority == 0 && errors.Is(err, ws.ErrSubscribeFailed) {
		// A fresh loan received a negative ACK. It holds no wire
		// registration, so the slot can go back to the trade now.
		l.cfg.Slots.Release(id)
		return err
	}
	if err != nil {
		cleanCtx, clean := context.WithTimeout(context.WithoutCancel(ctx), subscribeTimeout)
		uerr := session.UnsubscribeUnheld(cleanCtx, tr, key)
		clean()
		if uerr != nil {
			// The wire registration may still be live: keep the slot charged
			// until cleanup confirms removal so the budget never hands out
			// capacity the broker could still be holding.
			l.mu.Lock()
			l.stale[regKey{tr, key}] = true
			l.mu.Unlock()
			l.log().Warn("KIS 기록 구독 롤백 실패, 슬롯을 계속 점유합니다", "tr", tr, "key", key)
		} else {
			l.cfg.Slots.Release(id)
		}
		return err
	}
	stream, market, _ := streamOf(tr)
	venue := t.Venue
	if tr == TRNXTBook {
		venue = "NXT"
	}
	l.mu.Lock()
	if l.evicted[id] {
		// The shared budget demoted this slot while the wire subscribe was
		// in flight: unwind the registration instead of recording it.
		delete(l.evicted, id)
		l.mu.Unlock()
		cleanCtx, clean := context.WithTimeout(context.WithoutCancel(ctx), subscribeTimeout)
		if uerr := session.Unsubscribe(cleanCtx, tr, key); uerr != nil {
			l.log().Warn("KIS 기록 강등된 구독 해제 실패", "tr", tr, "key", key)
			l.mu.Lock()
			l.stale[regKey{tr, key}] = true
			l.mu.Unlock()
		}
		clean()
		l.evictedN.Add(1)
		return errors.New("kistape: registration demoted while subscribing")
	}
	l.regs[regKey{tr, frameID(tr, key, t)}] = &registration{
		tr: tr, id: frameID(tr, key, t), key: key,
		stream: stream, market: market, venue: venue, symbol: t.Symbol,
	}
	stat := l.stats[statKey(tr, key)]
	if stat == nil {
		stat = &symbolStat{}
		l.stats[statKey(tr, key)] = stat
	}
	stat.subscribed = true
	l.mu.Unlock()
	return nil
}

func slotID(tr, key string) string  { return "tape-" + tr + "-" + key }
func statKey(tr, key string) string { return tr + ":" + key }

// frameID is the per-record match key inside a frame: the issue code for
// domestic streams, the RSYM realtime symbol for overseas (which is also the
// subscription key).
func frameID(tr, key string, t Target) string {
	if tr == TRUSBook || tr == TRUSTrade {
		return key
	}
	return t.Symbol
}

// Handle routes one realtime frame. It is called on the fills reader's
// goroutine, so it never blocks: lines go to a bounded queue and are dropped
// (counted) under backpressure. No network call runs under the mutex.
func (l *Lane) Handle(ev ws.Event) {
	received := ev.ReceivedAt
	if received.IsZero() {
		received = l.now().UTC()
	}
	switch ev.TR {
	case TRKRBook, TRKRTrade:
		l.handleDomestic(ev, received, book.ParseFrame)
	case TRNXTBook:
		if active, _ := nxtSession(received, l.cfg.Calendar); active {
			l.handleDomestic(ev, received, book.ParseNXTFrame)
		}
	case TRUSBook, TRUSTrade:
		l.handleOverseas(ev, received)
	}
}

func (l *Lane) handleDomestic(ev ws.Event, received time.Time, parse func([]byte) (book.Frame, error)) {
	frame, err := parse(ev.Raw)
	if err != nil {
		if !errors.Is(err, book.ErrNotRealtime) && !errors.Is(err, book.ErrUnsupportedTR) {
			l.writeFrameError(ev.TR, received, err, ev.Raw)
		}
		return
	}
	kind := "book"
	if ev.TR == TRKRTrade {
		kind = "trade"
	}
	for _, record := range frame.Books {
		l.mu.Lock()
		reg := l.regs[regKey{ev.TR, record.Symbol}]
		l.mu.Unlock()
		if reg == nil {
			continue
		}
		l.enqueue(reg, received, recordLine{
			Kind: kind, ReceivedAt: received, Session: l.cfg.Session,
			Market: reg.market, Venue: reg.venue, TR: ev.TR, Symbol: reg.symbol,
			ProviderTime: map[string]string{"hour": record.Hour},
			Raw:          string(ev.Raw),
			depth:        &record,
		})
	}
	for _, record := range frame.Trades {
		l.mu.Lock()
		reg := l.regs[regKey{ev.TR, record.Symbol}]
		l.mu.Unlock()
		if reg == nil {
			continue
		}
		l.enqueue(reg, received, recordLine{
			Kind: kind, ReceivedAt: received, Session: l.cfg.Session,
			Market: reg.market, Venue: reg.venue, TR: ev.TR, Symbol: reg.symbol,
			ProviderTime: map[string]string{"hour": record.Hour},
			Raw:          string(ev.Raw),
		})
	}
}

func (l *Lane) handleOverseas(ev ws.Event, received time.Time) {
	tr, records, err := parseOverseasFrame(ev.Raw)
	if err != nil {
		if !errors.Is(err, ErrNotRealtime) && !errors.Is(err, ErrUnsupportedTR) {
			l.writeFrameError(tr, received, err, ev.Raw)
		}
		return
	}
	kind := "trade"
	if tr == TRUSBook {
		kind = "book"
	}
	for _, record := range records {
		l.mu.Lock()
		reg := l.regs[regKey{tr, record.RSYM}]
		l.mu.Unlock()
		if reg == nil {
			continue
		}
		l.enqueue(reg, received, recordLine{
			Kind: kind, ReceivedAt: received, Session: l.cfg.Session,
			Market: reg.market, Venue: reg.venue, TR: tr,
			Symbol:       DBSymbol(record.SYMB),
			ProviderTime: record.providerTime(),
			Raw:          string(ev.Raw),
		})
	}
}

// writeFrameError records a malformed frame for a recorded stream as
// evidence. The line goes to the stream's market file; the malformed frame's
// own records change no state.
func (l *Lane) writeFrameError(tr string, received time.Time, err error, raw []byte) {
	stream, market, serr := streamOf(tr)
	if serr != nil {
		return
	}
	reg := &registration{tr: tr, stream: stream, market: market}
	if tr == TRNXTBook {
		reg.venue = "NXT"
	}
	l.enqueue(reg, received, recordLine{
		Kind: "frame_error", ReceivedAt: received, Session: l.cfg.Session,
		Market: market, Venue: reg.venue, TR: tr, Reason: err.Error(), Raw: string(raw),
	})
}

// enqueue updates health counters and queues the line; the queue drop is
// counted, never retried. Control lines (resync, frame_error) carry no
// subscription and skip the per-symbol counters.
func (l *Lane) enqueue(reg *registration, received time.Time, line recordLine) {
	l.mu.Lock()
	if l.closed {
		l.mu.Unlock()
		return
	}
	if reg.id != "" {
		stat := l.stats[statKey(reg.tr, reg.id)]
		if stat == nil {
			stat = &symbolStat{subscribed: true}
			l.stats[statKey(reg.tr, reg.id)] = stat
		}
		minute := received.Truncate(time.Minute)
		if !stat.minute.Equal(minute) {
			stat.minute, stat.frames = minute, 0
		}
		stat.frames++
		stat.lastRecv = received
	}
	l.mu.Unlock()
	select {
	case l.queue <- writeItem{reg.stream, reg.market, line}:
	default:
		if l.dropped.Add(1) == 1 && l.cfg.Logger != nil {
			l.cfg.Logger.Warn("KIS 기록 큐 초과, 라인을 버립니다")
		}
	}
}

// Reconnected records a resync line on every stream file the lane holds a
// registration for. The fills reader calls it after each successful session
// reconnect; go-kis already restored the registrations on the new socket.
func (l *Lane) Reconnected() {
	l.reconn.Add(1)
	if l.cfg.FetchTargets != nil {
		select {
		case l.reconnect <- struct{}{}:
		default:
		}
	}
	l.mu.Lock()
	type dest struct{ stream, market, venue, symbol string }
	dests := make(map[dest]bool)
	var order []dest
	for _, reg := range l.regs {
		d := dest{reg.stream, reg.market, reg.venue, reg.symbol}
		if !dests[d] {
			dests[d] = true
			order = append(order, d)
		}
	}
	closed := l.closed
	l.mu.Unlock()
	if closed {
		return
	}
	at := l.now().UTC()
	for _, d := range order {
		l.enqueue(&registration{tr: "", stream: d.stream, market: d.market, venue: d.venue, id: ""},
			at, recordLine{
				Kind: "resync", ReceivedAt: at, Session: l.cfg.Session,
				Market: d.market, Venue: d.venue, Symbol: d.symbol, Reason: "reconnect",
			})
	}
}

// Stats returns the process-local counters and per-symbol health.
func (l *Lane) Stats() Stats {
	l.mu.Lock()
	defer l.mu.Unlock()
	out := Stats{
		Written:       l.written.Load(),
		Dropped:       l.dropped.Load(),
		Refused:       l.refused.Load(),
		Evicted:       l.evictedN.Load(),
		Reconnects:    l.reconn.Load(),
		MirrorDropped: l.mirrDrop.Load(),
		Symbols:       make(map[string]*SymbolStats, len(l.stats)),
	}
	now := l.now()
	minute := now.Truncate(time.Minute)
	for key, s := range l.stats {
		frames := s.frames
		if !s.minute.Equal(minute) {
			frames = 0
		}
		out.Symbols[key] = &SymbolStats{
			FramesMinute: frames,
			LastReceive:  s.lastRecv,
			Stale:        s.subscribed && (s.lastRecv.IsZero() || now.Sub(s.lastRecv) > staleAfter),
		}
	}
	return out
}

// statsLoop logs the health view every minute; a stale stream is named.
func (l *Lane) statsLoop(ctx context.Context) {
	ticker := time.NewTicker(statsInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			stats := l.Stats()
			var staleNames []string
			for key, s := range stats.Symbols {
				if s.Stale {
					staleNames = append(staleNames, key)
				}
			}
			l.log().Info("KIS 기록 상태", "written", stats.Written, "dropped", stats.Dropped,
				"refused", stats.Refused, "reconnects", stats.Reconnects, "symbols", len(stats.Symbols))
			for _, name := range staleNames {
				l.log().Warn("KIS 기록 스트림 정체", "stream", name)
			}
		}
	}
}

func (l *Lane) writeLoop(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			l.drain()
			return
		case item := <-l.queue:
			l.writeOne(item)
		}
	}
}

// subscriptionLoop serializes scheduled changes with budget demotions.
func (l *Lane) subscriptionLoop(ctx context.Context, session Session, regularAttached <-chan struct{}) {
	recheck := time.NewTicker(statsInterval)
	defer recheck.Stop()
	var timer *time.Timer
	defer func() {
		if timer != nil {
			timer.Stop()
		}
	}()
	targets := l.cfg.Targets
	var refresh <-chan time.Time
	var reconnect <-chan struct{}
	var boundary <-chan time.Time
	scheduleNXT := func() {
		_, next := nxtSession(l.now(), l.cfg.Calendar)
		delay := next.Sub(l.now())
		if timer == nil {
			timer = time.NewTimer(delay)
			boundary = timer.C
		} else {
			timer.Reset(delay)
		}
	}
	for {
		select {
		case <-ctx.Done():
			return
		case <-regularAttached:
			regularAttached = nil
			l.mu.Lock()
			l.evicted = nil
			l.mu.Unlock()
			if l.cfg.FetchTargets != nil {
				ticker := time.NewTicker(l.cfg.RefreshInterval)
				defer ticker.Stop()
				refresh = ticker.C
				reconnect = l.reconnect
				scheduleNXT()
			}
			for _, target := range targets {
				if target.NXTEligible {
					if timer == nil {
						scheduleNXT()
					}
					l.updateNXT(ctx, session, targets)
					break
				}
			}
		case <-refresh:
			if active, _ := l.nxtMode(); active != l.nxtActive {
				l.updateNXT(ctx, session, targets)
			}
			targets = l.refreshTargets(ctx, session, targets)
		case <-reconnect:
			l.sweepStale(ctx, session)
		case <-boundary:
			l.sweepStale(ctx, session)
			scheduleNXT()
			l.updateNXT(ctx, session, targets)
		case <-recheck.C:
			l.reconcile(ctx)
			l.retryNXTTrades(ctx, session, targets)
		case id := <-l.demote:
			l.evictDemoted(ctx, id)
		}
	}
}

// refreshTargets replaces the desired list only after a complete, valid fetch.
func (l *Lane) refreshTargets(ctx context.Context, session Session, current []Target) []Target {
	l.sweepStale(ctx, session)
	targets, err := l.cfg.FetchTargets(ctx)
	if err == nil {
		err = validateRegistrations(targets)
	}
	if err != nil {
		l.log().Warn("KIS 기록 대상 갱신 실패, 이전 목록을 유지합니다",
			"targets", len(current), "added", 0, "removed", 0, "error", err.Error())
		return current
	}
	if ctx.Err() != nil {
		return current
	}

	type subscription struct {
		target  Target
		tr, key string
	}
	var regular, nxt []subscription
	desired := make(map[regKey]bool)
	active, lending := l.nxtMode()
	for _, target := range targets {
		for _, pair := range target.registrations() {
			tr, key := pair[0], pair[1]
			regular = append(regular, subscription{target, tr, key})
			desired[regKey{tr, frameID(tr, key, target)}] = true
		}
		if active && target.NXTEligible {
			nxt = append(nxt, subscription{target, TRNXTBook, target.Symbol})
			desired[regKey{TRNXTBook, target.Symbol}] = true
		}
	}

	l.mu.Lock()
	var obsolete []*registration
	for key, reg := range l.regs {
		if !desired[key] {
			obsolete = append(obsolete, reg)
		}
	}
	l.mu.Unlock()

	for symbol := range l.nxtTrades {
		if !desired[regKey{TRKRTrade, symbol}] {
			delete(l.nxtTrades, symbol)
		}
	}

	var added AttachResult
	removed, removeFailed := 0, 0
	for _, reg := range obsolete {
		if ctx.Err() != nil {
			break
		}
		if l.removeSubscription(ctx, session, reg) {
			removed++
		} else {
			removeFailed++
		}
	}
	l.restoreNXTTrades(ctx, session, targets, active)
	// A failed NXT release means the session is not answering: further
	// releases in this refresh would only add more stale slots.
	nxtReleaseStopped := false
	for _, sub := range append(regular, nxt...) {
		if ctx.Err() != nil {
			break
		}
		key := regKey{sub.tr, frameID(sub.tr, sub.key, sub.target)}
		l.mu.Lock()
		skip := l.regs[key] != nil || l.stale[regKey{sub.tr, sub.key}] ||
			(sub.tr == TRKRTrade && l.nxtTrades[sub.key] != 0) ||
			(sub.tr == TRNXTBook && l.nxtRejected[sub.key])
		l.mu.Unlock()
		if skip {
			continue
		}
		var err error
		if sub.tr == TRNXTBook {
			err = l.subscribeNXT(ctx, session, sub.target, lending)
		} else {
			err = l.subscribe(ctx, session, sub.target, sub.tr, sub.key, false)
		}
		canReclaim := sub.tr != TRNXTBook && !(lending && sub.tr == TRKRTrade && sub.target.NXTEligible)
		var refusal *ratebudget.Refusal
		if canReclaim && errors.As(err, &refusal) && ctx.Err() == nil && !nxtReleaseStopped {
			if victim := l.lowestNXT(); victim != nil {
				if l.removeSubscription(ctx, session, victim) {
					removed++
					err = l.subscribe(ctx, session, sub.target, sub.tr, sub.key, false)
				} else {
					removeFailed++
					nxtReleaseStopped = true
				}
			}
		}
		l.countSubscribe(ctx, sub.tr, sub.key, err, &added)
	}
	l.log().Info("KIS 기록 대상 갱신",
		"targets", len(targets), "added", added.Admitted, "removed", removed,
		"refused", added.Refused, "subscribe_failed", added.Failed, "unsubscribe_failed", removeFailed)
	return targets
}

// lowestNXT selects the lowest-priority held NXT registration owned by
// this tape, breaking ties by the largest symbol key.
func (l *Lane) lowestNXT() *registration {
	priorities := make(map[string]int)
	for _, held := range l.cfg.Slots.Held() {
		priorities[held.ID] = held.Priority
	}

	l.mu.Lock()
	defer l.mu.Unlock()
	var victim *registration
	var victimPriority int
	for key, reg := range l.regs {
		if key.tr != TRNXTBook {
			continue
		}
		priority, held := priorities[slotID(reg.tr, reg.key)]
		if held && (victim == nil || priority < victimPriority || (priority == victimPriority && reg.key > victim.key)) {
			victim, victimPriority = reg, priority
		}
	}
	return victim
}

// sweepStale retries pairs for which the tape has no session reference.
// A rejection does not prove removal. With a charged slot, a subscribe
// followed by a confirmed unsubscribe can establish that the pair is gone.
func (l *Lane) sweepStale(ctx context.Context, session Session) {
	l.mu.Lock()
	pairs := make([]regKey, 0, len(l.stale))
	for pair := range l.stale {
		pairs = append(pairs, pair)
	}
	l.mu.Unlock()

	for _, pair := range pairs {
		if ctx.Err() != nil {
			return
		}
		if pair.tr == TRKRTrade && l.nxtTrades[pair.id] == tradeLent {
			continue
		}
		call := func(op func(context.Context, string, string) error) error {
			callCtx, cancel := context.WithTimeout(ctx, subscribeTimeout)
			defer cancel()
			return op(callCtx, pair.tr, pair.id)
		}
		id := slotID(pair.tr, pair.id)
		err := call(session.UnsubscribeUnheld)
		var rejection *ws.SubscribeError
		if errors.As(err, &rejection) {
			priority := 0
			if pair.tr == TRNXTBook {
				active, _ := nxtSession(l.now(), l.cfg.Calendar)
				// A lost closing ACK can strand the borrowed slot. Probe
				// outside the window only to unblock a trade's return.
				if !active && l.nxtTrades[pair.id] != tradeNeedsRestore {
					continue
				}
				priority = -1
				for _, held := range l.cfg.Slots.Held() {
					if held.ID == id {
						priority = held.Priority
						break
					}
				}
			}
			if l.cfg.Slots.AdmitWithoutDemotion(id, priority) == nil {
				subscribeErr := call(session.Subscribe)
				if subscribeErr == nil {
					err = call(session.Unsubscribe)
				} else if errors.As(subscribeErr, &rejection) {
					err = call(session.UnsubscribeUnheld)
				}
			}
		}
		if err == nil {
			l.mu.Lock()
			delete(l.stale, pair)
			l.mu.Unlock()
			l.cfg.Slots.Release(id)
		}
	}
}

// removeSubscription keeps an unconfirmed removal charged to the budget.
func (l *Lane) removeSubscription(ctx context.Context, session Session, reg *registration) bool {
	l.mu.Lock()
	delete(l.regs, regKey{reg.tr, reg.id})
	l.stats[statKey(reg.tr, reg.id)].subscribed = false
	l.mu.Unlock()

	id := slotID(reg.tr, reg.key)
	callCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), subscribeTimeout)
	err := session.Unsubscribe(callCtx, reg.tr, reg.key)
	cancel()
	if err != nil {
		l.mu.Lock()
		l.stale[regKey{reg.tr, reg.key}] = true
		l.mu.Unlock()
		l.log().Warn("KIS 기록 구독 해제 실패", "tr", reg.tr, "key", reg.key, "reason", err.Error())
		return false
	}
	l.cfg.Slots.Release(id)
	return true
}

// reconcile is the backstop for a demotion signal the bounded demote channel
// could not accept: any registration whose slot the budget no longer holds is
// removed the same way.
func (l *Lane) reconcile(ctx context.Context) {
	held := make(map[string]bool)
	for _, h := range l.cfg.Slots.Held() {
		held[h.ID] = true
	}
	l.mu.Lock()
	var lost []string
	for _, r := range l.regs {
		if id := slotID(r.tr, r.key); !held[id] && !l.stale[regKey{r.tr, r.key}] {
			lost = append(lost, id)
		}
	}
	l.mu.Unlock()
	for _, id := range lost {
		l.evictDemoted(ctx, id)
	}
}

// evictDemoted unsubscribes the wire registration whose slot a demotion
// freed. A demotion that lands before subscribe records the registration is
// remembered so subscribe unwinds when it lands.
func (l *Lane) evictDemoted(ctx context.Context, id string) {
	l.mu.Lock()
	var reg *registration
	for k, r := range l.regs {
		if slotID(r.tr, r.key) == id {
			reg = r
			delete(l.regs, k)
			break
		}
	}
	if reg == nil {
		// Only regular Attach can have a wire subscribe in flight here.
		if l.evicted != nil && strings.HasPrefix(id, "tape-") && !strings.HasPrefix(id, "tape-"+TRNXTBook+"-") {
			l.evicted[id] = true
		}
		l.mu.Unlock()
		return
	}
	if stat := l.stats[statKey(reg.tr, reg.id)]; stat != nil {
		stat.subscribed = false
	}
	session := l.session
	l.evictedN.Add(1)
	l.mu.Unlock()

	l.log().Warn("KIS 기록 구독이 예산 강등으로 해제됩니다", "tr", reg.tr, "key", reg.key)
	if session == nil {
		return
	}
	cleanCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), subscribeTimeout)
	err := session.Unsubscribe(cleanCtx, reg.tr, reg.key)
	cancel()
	if err != nil {
		// The slot is already freed; the wire registration may persist
		// unaccounted. Record it so a later reconcile does not loop on it.
		l.mu.Lock()
		l.stale[regKey{reg.tr, reg.key}] = true
		l.mu.Unlock()
		l.log().Warn("KIS 기록 강등 구독 해제 실패", "tr", reg.tr, "key", reg.key)
	}
}

// mirrorLoop delivers written lines to the optional Redis mirror on its own
// worker, so a slow or unavailable Redis never blocks the file writer.
func (l *Lane) mirrorLoop(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case item := <-l.mirror:
			l.mirrorOne(item)
		}
	}
}

func (l *Lane) mirrorOne(item writeItem) {
	if l.cfg.Redis == nil {
		return
	}
	l.publishBook(item.line)
	payload, err := json.Marshal(item.line)
	if err != nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := l.cfg.Redis.XAdd(ctx, &redis.XAddArgs{
		Stream: RedisStreamPrefix + item.stream + ":" + item.market,
		MaxLen: l.cfg.MaxLen,
		Approx: true,
		Values: map[string]any{"record": string(payload)},
	}).Err(); err != nil {
		l.log().Warn("KIS 기록 Redis 미러 쓰기 실패", "stream", item.stream, "reason", err.Error())
	}
}

// publishBook writes one domestic order book in the shape stratrun's KIS book
// reader decodes. A book that shape cannot carry (fewer than five priced
// levels on a side, or a crossed ladder, as before the open) is not published;
// the tape keeps its frame.
func (l *Lane) publishBook(line recordLine) {
	if line.depth == nil {
		return
	}
	exchange, err := bookfeed.ExchangeTime(line.depth.Hour, line.ReceivedAt)
	if err != nil {
		return
	}
	snapshot := bookfeed.Snapshot{
		Symbol: line.Symbol, Venue: line.Venue, Session: line.Session,
		Exchange: exchange, Received: line.ReceivedAt, Source: "ws",
	}
	copy(snapshot.Bids[:], line.depth.Bids[:])
	copy(snapshot.Asks[:], line.depth.Asks[:])
	if snapshot.Validate() != nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := bookfeed.PublishBounded(ctx, l.cfg.Redis, snapshot, l.cfg.MaxLen); err != nil {
		l.log().Warn("KIS 기록 호가 발행 실패", "symbol", line.Symbol, "venue", line.Venue, "reason", err.Error())
	}
}

// drain flushes the queue for at most drainTimeout, then drops and counts
// the remainder.
func (l *Lane) drain() {
	deadline := time.Now().Add(drainTimeout)
	for {
		select {
		case item := <-l.queue:
			if !time.Now().Before(deadline) {
				l.dropRemaining()
				return
			}
			l.writeOne(item)
		default:
			return
		}
	}
}

func (l *Lane) dropRemaining() {
	var remaining uint64
	for {
		select {
		case <-l.queue:
			remaining++
		default:
			if remaining > 0 {
				l.dropped.Add(remaining)
				l.log().Warn("KIS 기록 종료 드레인 초과, 남은 라인을 버립니다", "dropped", remaining)
			}
			return
		}
	}
}

func (l *Lane) writeOne(item writeItem) {
	if err := l.cfg.Sink.Append(item.stream, item.market, item.line.ReceivedAt, item.line); err != nil {
		l.dropped.Add(1)
		l.log().Warn("KIS 기록 쓰기 실패", "stream", item.stream, "market", item.market, "reason", err.Error())
		return
	}
	l.written.Add(1)
	if l.cfg.Redis == nil {
		return
	}
	select {
	case l.mirror <- item:
	default:
		if l.mirrDrop.Add(1) == 1 && l.cfg.Logger != nil {
			l.cfg.Logger.Warn("KIS 기록 Redis 미러 큐 초과, 미러 라인을 버립니다")
		}
	}
}

// Close stops the loops, flushes the queue for at most drainTimeout, and
// removes every subscription this lane added. The fills subscription and the
// other lanes' registrations are not touched.
func (l *Lane) Close() {
	l.mu.Lock()
	if l.closed {
		l.mu.Unlock()
		return
	}
	l.closed = true
	cancel := l.cancel
	l.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	l.workers.Wait()
	l.log().Info("KIS 기록 종료", "written", l.written.Load(), "dropped", l.dropped.Load(),
		"refused", l.refused.Load(), "reconnects", l.reconn.Load())

	l.mu.Lock()
	type removal struct{ tr, key, id string }
	removals := make([]removal, 0, len(l.regs))
	seen := make(map[[2]string]bool)
	for _, reg := range l.regs {
		if seen[[2]string{reg.tr, reg.key}] {
			continue
		}
		seen[[2]string{reg.tr, reg.key}] = true
		removals = append(removals, removal{reg.tr, reg.key, slotID(reg.tr, reg.key)})
	}
	l.regs = make(map[regKey]*registration)
	session := l.session
	l.mu.Unlock()

	if session == nil {
		return
	}
	ctx, stop := context.WithTimeout(context.Background(), subscribeTimeout)
	defer stop()
	for _, r := range removals {
		if err := session.Unsubscribe(ctx, r.tr, r.key); err != nil {
			l.log().Warn("KIS 기록 구독 해제 실패", "tr", r.tr, "key", r.key, "reason", err.Error())
			// The wire registration may persist: keep the slot charged so the
			// budget never hands out capacity the broker could still hold.
			l.mu.Lock()
			l.stale[regKey{r.tr, r.key}] = true
			l.mu.Unlock()
			continue
		}
		l.cfg.Slots.Release(r.id)
	}
}
