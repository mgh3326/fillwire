package krauction

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/mgh3326/fillwire/internal/gokis/kis/ws"
	"github.com/mgh3326/fillwire/internal/marketminute"
	"github.com/mgh3326/fillwire/internal/ratebudget"
)

// errSilent is an unsubscribe that got no ACK on a live socket.
var errSilent = context.DeadlineExceeded

// errGone is go-kis's answer when the socket is gone (no socket during
// backoff, or the socket died before the ACK).
var errGone = fmt.Errorf("ws: no socket while reconnecting: %w", ws.ErrNotConnected)

type fakeSession struct {
	mu     sync.Mutex
	calls  []string
	failOn map[string]bool // "tr:key" whose Subscribe fails
	// unsubErr, when set, is every unsubscribe's answer. errGone also drops
	// the pair from the wire (its socket is closed); any other error leaves
	// the pair live.
	unsubErr error
	// wire is what the server holds.
	wire map[string]bool
	// refuse makes the next n unsubscribes of a pair come back as a KIS
	// refusal while the pair stays live (a generic rt_cd != 0).
	refuse map[string]int
	// block makes every unsubscribe wait for its context.
	block bool
	// onSubscribe runs inside Subscribe, while the call is in flight.
	onSubscribe func()
}

func (s *fakeSession) record(call string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls = append(s.calls, call)
}

func (s *fakeSession) Subscribe(_ context.Context, tr, key string) error {
	s.record("sub " + tr + ":" + key)
	s.mu.Lock()
	hook := s.onSubscribe
	s.mu.Unlock()
	if hook != nil {
		hook()
	}
	if s.failOn[tr+":"+key] {
		return errors.New("subscribe refused")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.wire == nil {
		s.wire = map[string]bool{}
	}
	s.wire[tr+":"+key] = true
	return nil
}

func (s *fakeSession) Unsubscribe(ctx context.Context, tr, key string) error {
	s.record("unsub " + tr + ":" + key)
	s.mu.Lock()
	block := s.block
	s.mu.Unlock()
	if block {
		<-ctx.Done()
		return ctx.Err()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.refuse[tr+":"+key] > 0 {
		s.refuse[tr+":"+key]--
		return &ws.SubscribeError{TR: tr, RTCD: "1", Msg1: "refused"}
	}
	if s.unsubErr != nil {
		if errors.Is(s.unsubErr, ws.ErrNotConnected) {
			delete(s.wire, tr+":"+key)
		}
		return s.unsubErr
	}
	delete(s.wire, tr+":"+key)
	return nil
}

func (s *fakeSession) set(f func(*fakeSession)) {
	s.mu.Lock()
	defer s.mu.Unlock()
	f(s)
}

func (s *fakeSession) live() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []string
	for k := range s.wire {
		out = append(out, k)
	}
	slices.Sort(out)
	return out
}

func (s *fakeSession) UnsubscribeUnheld(_ context.Context, tr, key string) error {
	s.record("rollback " + tr + ":" + key)
	return nil
}

func (s *fakeSession) Calls() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.calls)
}

type fakeUniverse struct {
	rows []UniverseRow
	err  error
}

func (u fakeUniverse) Lookup(context.Context, []string) ([]UniverseRow, error) { return u.rows, u.err }

// clock is a fake wall clock that Sleep advances; at runs hooks once the
// clock reaches their instant, and stop ends Run when the clock passes it.
type clock struct {
	mu    sync.Mutex
	now   time.Time
	stop  time.Time
	hooks []hook
}

type hook struct {
	at  time.Time
	run func()
}

func (c *clock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *clock) Sleep(ctx context.Context, until time.Time) error {
	stopped := !until.Before(c.stop)
	if stopped {
		until = c.stop
	}
	c.mu.Lock()
	if until.After(c.now) {
		c.now = until
	}
	var due []func()
	rest := c.hooks[:0]
	for _, h := range c.hooks {
		if !h.at.After(c.now) {
			due = append(due, h.run)
		} else {
			rest = append(rest, h)
		}
	}
	c.hooks = rest
	c.mu.Unlock()
	for _, run := range due {
		run()
	}
	if stopped {
		return context.Canceled
	}
	return ctx.Err()
}

func frameEvent(t *testing.T, name string, at time.Time) ws.Event {
	t.Helper()
	raw := fixture(t, name)
	tr := strings.SplitN(string(raw), "|", 3)[1]
	return ws.Event{TR: tr, Raw: raw, ReceivedAt: at}
}

type harness struct {
	collector *Collector
	session   *fakeSession
	slots     *ratebudget.Slots
	shadow    *bytes.Buffer
	clock     *clock
}

func newHarness(t *testing.T, capacity, limit int, uni Universe) *harness {
	t.Helper()
	slots, err := ratebudget.NewSlots(capacity)
	if err != nil {
		t.Fatal(err)
	}
	// The fills registration is a fixed reservation that is never demoted.
	if _, err := slots.Reserve("fills", 0); err != nil {
		t.Fatal(err)
	}
	h := &harness{session: &fakeSession{}, slots: slots, shadow: &bytes.Buffer{},
		clock: &clock{now: kstAt(8, 0, 0, 0), stop: kstAt(9, 5, 0, 0)}}
	h.collector, err = New(Config{
		Targets: []string{"005930"}, Universe: uni, Slots: slots, Limit: limit,
		Calendar: testCalendar(t), Writer: NewShadowWriter(h.shadow),
		Now: h.clock.Now, Sleep: h.clock.Sleep,
	})
	if err != nil {
		t.Fatal(err)
	}
	return h
}

func (h *harness) at(at time.Time, run func()) {
	h.clock.hooks = append(h.clock.hooks, hook{at: at, run: run})
}

func (h *harness) run(t *testing.T) {
	t.Helper()
	if err := h.collector.Run(context.Background(), h.session); err != nil {
		t.Fatal(err)
	}
}

func (h *harness) rows(t *testing.T) []Observation {
	t.Helper()
	var out []Observation
	for _, line := range strings.Split(strings.TrimSpace(h.shadow.String()), "\n") {
		if line == "" {
			continue
		}
		var obs Observation
		if err := json.Unmarshal([]byte(line), &obs); err != nil {
			t.Fatal(err)
		}
		out = append(out, obs)
	}
	return out
}

// One opening window end to end in shadow mode: plan with the preferred
// share, admit inside the shared budget, record only subscribed feeds,
// then remove every registration and release its slot.
func TestCollectorOpeningWindowShadow(t *testing.T) {
	uni := fakeUniverse{rows: []UniverseRow{
		{Symbol: "005930", Name: "삼성전자", NXTEligible: true},
		{Symbol: "005935", Name: "삼성전자우", NXTEligible: true},
	}}
	// Capacity 3 with fills reserved leaves two slots; the limit plans three
	// (NXT 005935 is capped), so the budget refuses NXT 005930.
	h := newHarness(t, 3, 3, uni)
	received := kstAt(8, 59, 58, 0)
	h.at(kstAt(8, 59, 58, 0), func() {
		// Before routing is set up for 005930 NXT: counted, not stored.
		h.collector.Handle(frameEvent(t, "h0stanc0_two.txt", received))
		h.collector.Handle(frameEvent(t, "h0nxanc0_one.txt", received))
		// Other transactions and system frames are ignored.
		h.collector.Handle(ws.Event{TR: "H0STCNT0", Raw: []byte("0|H0STCNT0|001|005930^090000")})
		h.collector.Handle(ws.Event{TR: TRKRX, Raw: []byte(`{"header":{"tr_id":"H0STANC0"}}`)})
	})
	h.at(kstAt(9, 1, 0, 0), func() {
		// After the window the registration is gone.
		h.collector.Handle(frameEvent(t, "h0stanc0_one.txt", kstAt(9, 1, 0, 0)))
	})
	h.run(t)

	wantCalls := []string{"sub H0STANC0:005930", "sub H0STANC0:005935", "unsub H0STANC0:005930", "unsub H0STANC0:005935"}
	calls := h.session.Calls()
	if len(calls) != 4 || !slices.Equal(calls[:2], wantCalls[:2]) || !slices.Contains(calls[2:], wantCalls[2]) || !slices.Contains(calls[2:], wantCalls[3]) {
		t.Fatalf("session calls %v", calls)
	}
	if held := h.slots.Held(); len(held) != 1 || held[0].ID != "fills" {
		t.Fatalf("slots after the window %+v", held)
	}
	rows := h.rows(t)
	if len(rows) != 2 || rows[0].Symbol != "005930" || rows[1].Symbol != "005935" {
		t.Fatalf("rows %+v", rows)
	}
	for _, obs := range rows {
		if obs.Phase != PhaseOpen || obs.TRID != TRKRX || !obs.FirstReceivedAt.Equal(received) ||
			!strings.HasPrefix(obs.BatchID, "fillwire-auction-kr-20261129T2330Z-") || obs.Record == "" {
			t.Fatalf("row %+v", obs.Row)
		}
	}
	stats := h.collector.Stats()
	if stats.Planned != 3 || stats.Preferred != 1 || stats.Capped != 1 || stats.Admitted != 2 || stats.Refused != 1 ||
		stats.Records != 4 || stats.Unsubscribed != 2 || stats.WouldWrite != 2 || stats.Dropped != 0 || stats.WriteFailed != 0 {
		t.Fatalf("stats %+v", stats)
	}
}

// A failed subscribe is rolled back and its slot released; a failed
// universe read plans the KRX target only.
func TestCollectorSubscribeFailureAndUniverseOutage(t *testing.T) {
	h := newHarness(t, 10, 10, fakeUniverse{err: errors.New("down")})
	h.session.failOn = map[string]bool{"H0STANC0:005930": true}
	h.run(t)
	calls := h.session.Calls()
	if !slices.Equal(calls, []string{"sub H0STANC0:005930", "rollback H0STANC0:005930"}) {
		t.Fatalf("calls %v", calls)
	}
	if held := h.slots.Held(); len(held) != 1 {
		t.Fatalf("slots %+v", held)
	}
	if stats := h.collector.Stats(); stats.Failed != 1 || stats.Planned != 1 {
		t.Fatalf("stats %+v", stats)
	}
}

// A registration whose slot another lane demoted is removed at the next
// reconcile, before the window ends; an unconfirmed removal at the end keeps
// the slot charged and is retried between windows, and Run's return releases
// it with a warning.
func TestCollectorDemotionAndStuckUnsubscribe(t *testing.T) {
	uni := fakeUniverse{rows: []UniverseRow{
		{Symbol: "005930", Name: "삼성전자"}, {Symbol: "005935", Name: "삼성전자우"},
	}}
	h := newHarness(t, 10, 10, uni)
	h.at(kstAt(8, 40, 0, 0), func() { h.slots.Release("auction-H0STANC0-005935") })
	h.at(kstAt(8, 50, 0, 0), func() { h.session.set(func(s *fakeSession) { s.unsubErr = errSilent }) })
	h.at(kstAt(9, 4, 0, 0), func() {
		if got := heldIDs(h.slots); !slices.Contains(got, "auction-H0STANC0-005930") {
			t.Errorf("a stuck registration must keep its slot: %v", got)
		}
	})
	h.run(t)
	calls := h.session.Calls()
	if len(calls) < 4 || calls[2] != "unsub H0STANC0:005935" || calls[3] != "unsub H0STANC0:005930" {
		t.Fatalf("calls %v", calls)
	}
	// The unconfirmed removal is retried between windows, and only removed.
	for _, call := range calls[4:] {
		if call != "unsub H0STANC0:005930" {
			t.Fatalf("retry calls %v", calls[4:])
		}
	}
	if len(calls) < 6 {
		t.Fatalf("no retry of the unconfirmed removal: %v", calls)
	}
	if got := heldIDs(h.slots); !slices.Equal(got, []string{"fills"}) {
		t.Fatalf("Run's return must release what it could not confirm: %v", got)
	}
}

// The handler never blocks the session reader: a full queue drops and
// counts.
func TestHandleDropsWhenQueueIsFull(t *testing.T) {
	h := newHarness(t, 10, 10, nil)
	h.collector.cfg.Buffer = 1
	h.collector.queue = make(chan Observation, 1)
	h.collector.active[Registration{TR: TRKRX, Symbol: "005930"}] = true
	h.collector.active[Registration{TR: TRKRX, Symbol: "005935"}] = true
	h.collector.batchID = testBatch
	done := make(chan struct{})
	go func() {
		h.collector.Handle(frameEvent(t, "h0stanc0_two.txt", kstAt(8, 59, 58, 0)))
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("Handle blocked on a full queue")
	}
	if stats := h.collector.Stats(); stats.Dropped != 1 || len(h.collector.queue) != 1 {
		t.Fatalf("stats %+v queued %d", stats, len(h.collector.queue))
	}
}

func TestNewRefusesBadConfig(t *testing.T) {
	slots, _ := ratebudget.NewSlots(1)
	good := Config{Targets: []string{"005930"}, Slots: slots, Limit: 1, Calendar: testCalendar(t), Writer: DryWriter{}}
	if _, err := New(good); err != nil {
		t.Fatal(err)
	}
	for name, mutate := range map[string]func(*Config){
		"no targets":  func(c *Config) { c.Targets = nil },
		"bad target":  func(c *Config) { c.Targets = []string{"5930"} },
		"no budget":   func(c *Config) { c.Slots = nil },
		"zero limit":  func(c *Config) { c.Limit = 0 },
		"over limit":  func(c *Config) { c.Limit = 41 },
		"no calendar": func(c *Config) { c.Calendar = nil },
		"no writer":   func(c *Config) { c.Writer = nil },
	} {
		cfg := good
		mutate(&cfg)
		if _, err := New(cfg); err == nil {
			t.Errorf("%s accepted", name)
		}
	}
}

func heldIDs(slots *ratebudget.Slots) []string {
	var out []string
	for _, h := range slots.Held() {
		out = append(out, h.ID)
	}
	slices.Sort(out)
	return out
}

// A removal that times out on a live socket keeps the slot charged until a
// retry confirms it, not for the rest of the process.
func TestCollectorReleasesUnconfirmedSlotsOnceRemovalIsConfirmed(t *testing.T) {
	uni := fakeUniverse{rows: []UniverseRow{{Symbol: "005930", Name: "삼성전자"}, {Symbol: "005935", Name: "삼성전자우"}}}
	h := newHarness(t, 10, 10, uni)
	h.at(kstAt(9, 0, 0, 0), func() { h.session.set(func(s *fakeSession) { s.unsubErr = errSilent }) })
	h.at(kstAt(9, 0, 31, 0), func() {
		if got := heldIDs(h.slots); len(got) != 3 {
			t.Errorf("stuck removals must stay charged while unconfirmed: %v", got)
		}
	})
	h.at(kstAt(9, 2, 0, 0), func() { h.session.set(func(s *fakeSession) { s.unsubErr = nil }) })
	h.at(kstAt(9, 4, 0, 0), func() {
		if got := heldIDs(h.slots); !slices.Equal(got, []string{"fills"}) {
			t.Errorf("slots after the confirmed retry %v", got)
		}
	})
	h.run(t)
	if live := h.session.live(); len(live) != 0 {
		t.Fatalf("still live %v", live)
	}
}

// Review r4736933871 (bHiI): a window that closes while the socket is gone
// (reconnect backoff) releases its slots. go-kis's ErrNotConnected says the
// pair left the restore list and its socket is closed, so nothing is retried.
func TestCollectorCloseDuringBackoffReleasesSlots(t *testing.T) {
	uni := fakeUniverse{rows: []UniverseRow{{Symbol: "005930", Name: "삼성전자"}, {Symbol: "005935", Name: "삼성전자우"}}}
	h := newHarness(t, 10, 10, uni)
	h.at(kstAt(8, 59, 59, 0), func() { h.session.set(func(s *fakeSession) { s.unsubErr = errGone }) })
	h.at(kstAt(9, 0, 31, 0), func() {
		if got := heldIDs(h.slots); !slices.Equal(got, []string{"fills"}) {
			t.Errorf("a close during backoff must release its slots: %v", got)
		}
	})
	h.run(t)
	if calls := h.session.Calls(); len(calls) != 4 {
		t.Fatalf("a removal proven gone must not be retried: %v", calls)
	}
}

// A window that closes while the socket is dying (the removals time out) keeps
// the slots charged until the reconnect completes, and the reconnect notice
// releases them without a session call: go-kis's restore never brings a
// removed pair back.
func TestCollectorReconnectReleasesUnconfirmedSlots(t *testing.T) {
	uni := fakeUniverse{rows: []UniverseRow{{Symbol: "005930", Name: "삼성전자"}, {Symbol: "005935", Name: "삼성전자우"}}}
	h := newHarness(t, 10, 10, uni)
	h.clock.stop = kstAt(9, 1, 0, 0)
	h.at(kstAt(8, 59, 59, 0), func() { h.session.set(func(s *fakeSession) { s.unsubErr = errSilent }) })
	var before int
	h.at(kstAt(9, 0, 31, 0), func() {
		if got := heldIDs(h.slots); len(got) != 3 {
			t.Errorf("unconfirmed removals must stay charged before the reconnect: %v", got)
		}
		before = len(h.session.Calls())
		h.collector.Reconnected()
		if got := len(h.session.Calls()); got != before {
			t.Errorf("Reconnected made session calls: %v", h.session.Calls()[before:])
		}
		if got := heldIDs(h.slots); !slices.Equal(got, []string{"fills"}) {
			t.Errorf("the reconnect must release unconfirmed slots: %v", got)
		}
	})
	h.run(t)
	// The collector's only subscribes are the window's own two.
	var subs []string
	for _, call := range h.session.Calls() {
		if strings.HasPrefix(call, "sub ") {
			subs = append(subs, call)
		}
	}
	if !slices.Equal(subs, []string{"sub H0STANC0:005930", "sub H0STANC0:005935"}) {
		t.Fatalf("subscribes %v", subs)
	}
}

// Review r4737043217: a refused unsubscribe is not proof the pair is gone
// (go-kis reports every nonzero rt_cd as a SubscribeError). The slot stays
// charged through the retries, which only unsubscribe, until the reconnect.
// Two refusals, then timeouts: fewer than maxRefusals in a row.
func TestCollectorRefusedRemovalHoldsSlotUntilReconnect(t *testing.T) {
	uni := fakeUniverse{rows: []UniverseRow{{Symbol: "005930", Name: "삼성전자"}}}
	h := newHarness(t, 10, 10, uni)
	h.clock.stop = kstAt(9, 10, 0, 0)
	h.session.set(func(s *fakeSession) { s.refuse = map[string]int{"H0STANC0:005930": maxRefusals - 1} })
	h.at(kstAt(9, 1, 0, 0), func() { h.session.set(func(s *fakeSession) { s.unsubErr = errSilent }) })
	h.at(kstAt(9, 5, 0, 0), func() {
		if got := heldIDs(h.slots); !slices.Contains(got, "auction-H0STANC0-005930") {
			t.Errorf("a refused removal released the slot of a live pair: slots %v", got)
		}
		h.collector.Reconnected()
		if got := heldIDs(h.slots); !slices.Equal(got, []string{"fills"}) {
			t.Errorf("the reconnect must release the refused removal's slot: %v", got)
		}
	})
	h.run(t)
	calls := h.session.Calls()
	if calls[0] != "sub H0STANC0:005930" || len(calls) < 3 {
		t.Fatalf("calls %v", calls)
	}
	for _, call := range calls[1:] {
		if call != "unsub H0STANC0:005930" {
			t.Fatalf("a retry may only unsubscribe: %v", calls)
		}
	}
	// No retry after the reconnect settled the pair.
	if got := heldIDs(h.slots); !slices.Equal(got, []string{"fills"}) {
		t.Fatalf("slots %v", got)
	}
}

// fillwire#83 r4738958088: a removal the server keeps refusing on a stable
// connection does not hold its slot for the life of the process. After
// maxRefusals refusals in a row the slot is released and retries stop.
func TestCollectorRepeatedRefusalsReleaseTheSlot(t *testing.T) {
	uni := fakeUniverse{rows: []UniverseRow{{Symbol: "005930", Name: "삼성전자"}}}
	h := newHarness(t, 10, 10, uni)
	h.clock.stop = kstAt(9, 20, 0, 0)
	h.session.set(func(s *fakeSession) { s.refuse = map[string]int{"H0STANC0:005930": 1000} })
	h.at(kstAt(9, 15, 0, 0), func() {
		if got := heldIDs(h.slots); !slices.Equal(got, []string{"fills"}) {
			t.Errorf("a removal refused %d times still holds its slot: %v", maxRefusals, got)
		}
	})
	h.run(t)
	if n := strings.Count(strings.Join(h.session.Calls(), ","), "unsub H0STANC0:005930"); n != maxRefusals {
		t.Fatalf("unsubscribes = %d, want %d (the close and the retries until release): %v", n, maxRefusals, h.session.Calls())
	}
}

// fillwire#83 r4738958076 and r4738958210: a reconnect notice that arrives
// while a new window's Subscribe of an unconfirmed pair is in flight does not
// release the slot that pair is about to be routed on.
func TestCollectorReconnectDuringResubscribeKeepsTheSlot(t *testing.T) {
	h := newHarness(t, 10, 10, nil)
	reg := Registration{TR: TRKRX, Symbol: "005930"}
	if _, err := h.slots.Admit(slotID(reg), 0); err != nil {
		t.Fatal(err)
	}
	h.collector.unconfirmed[reg] = removal{charged: true}
	h.session.set(func(s *fakeSession) { s.onSubscribe = h.collector.Reconnected })
	if err := h.collector.subscribe(context.Background(), h.session, reg); err != nil {
		t.Fatal(err)
	}
	if !h.collector.active[reg] || !slices.Contains(heldIDs(h.slots), slotID(reg)) {
		t.Fatalf("active %v slots %v: a live pair lost its slot", h.collector.active[reg], heldIDs(h.slots))
	}
}

// Review r4737131623 (blIB): a clean close followed by a reconnect 11 or more
// minutes later makes no session calls.
func TestCollectorLateReconnectAfterCleanCloseIsSilent(t *testing.T) {
	uni := fakeUniverse{rows: []UniverseRow{{Symbol: "005930", Name: "삼성전자"}}}
	h := newHarness(t, 10, 10, uni)
	h.clock.stop = kstAt(9, 20, 0, 0)
	var before int
	h.at(kstAt(9, 0, 31, 0), func() { before = len(h.session.Calls()) })
	h.at(kstAt(9, 12, 0, 0), func() {
		h.collector.Reconnected()
		h.collector.Reconnected()
	})
	h.run(t)
	if calls := h.session.Calls(); len(calls) != before || before != 2 {
		t.Fatalf("calls %v (before the reconnect %d)", calls, before)
	}
	if got := heldIDs(h.slots); !slices.Equal(got, []string{"fills"}) {
		t.Fatalf("slots %v", got)
	}
}

// Review r4737131644 (blIM): a demoted pair whose removal is refused is never
// charged or subscribed again; it is only retried with Unsubscribe.
func TestCollectorDemotedUnconfirmedPairIsNeverRecharged(t *testing.T) {
	uni := fakeUniverse{rows: []UniverseRow{{Symbol: "005930", Name: "삼성전자"}, {Symbol: "005935", Name: "삼성전자우"}}}
	// Fills plus two auction slots fill the budget.
	h := newHarness(t, 3, 10, uni)
	h.session.set(func(s *fakeSession) { s.refuse = map[string]int{"H0STANC0:005935": 1000} })
	h.at(kstAt(8, 40, 0, 0), func() {
		// A higher-priority lane takes 005935's slot.
		h.slots.Release("auction-H0STANC0-005935")
		if _, err := h.slots.Reserve("other", 10); err != nil {
			t.Error(err)
		}
	})
	h.at(kstAt(8, 45, 0, 0), func() {
		if got := heldIDs(h.slots); slices.Contains(got, "auction-H0STANC0-005935") {
			t.Errorf("a demoted pair was charged again: %v", got)
		}
	})
	h.run(t)
	calls := h.session.Calls()
	for i, call := range calls {
		if call == "sub H0STANC0:005935" && i != 1 {
			t.Fatalf("a demoted pair was subscribed again: %v", calls)
		}
	}
	if slices.Index(calls, "unsub H0STANC0:005935") < 0 {
		t.Fatalf("the demoted pair was never removed: %v", calls)
	}
	if got := heldIDs(h.slots); !slices.Equal(got, []string{"fills", "other"}) {
		t.Fatalf("slots %v", got)
	}
}

// Review r4737043419: the retry stops when its context ends instead of
// waiting out every silent request.
func TestCollectorRetryIsCancellationAware(t *testing.T) {
	h := newHarness(t, 50, 40, nil)
	h.session.set(func(s *fakeSession) { s.block = true })
	h.collector.mu.Lock()
	for i := 0; i < 10; i++ {
		h.collector.unconfirmed[Registration{TR: TRKRX, Symbol: fmt.Sprintf("00593%d", i)}] = removal{charged: true}
	}
	h.collector.mu.Unlock()
	ctx, cancel := context.WithCancel(context.Background())
	time.AfterFunc(50*time.Millisecond, cancel)
	started := time.Now()
	h.collector.retry(ctx, h.session)
	if took := time.Since(started); took > time.Second {
		t.Fatalf("retry took %v after cancellation", took)
	}
}

// CodeRabbit r4737007323: a calendar that cannot name the next window does
// not stop collection for good; Run waits and asks again.
func TestCollectorRetriesWhenNoWindowIsKnown(t *testing.T) {
	var closed []string
	for day := time.Date(2026, 11, 30, 0, 0, 0, 0, time.UTC); day.Before(time.Date(2026, 12, 30, 0, 0, 0, 0, time.UTC)); day = day.AddDate(0, 0, 1) {
		closed = append(closed, `"`+day.Format("2006-01-02")+`"`)
	}
	calendar, err := marketminute.LoadCalendar([]byte(`{"kr_closed":[` + strings.Join(closed, ",") + `]}`))
	if err != nil {
		t.Fatal(err)
	}
	h := newHarness(t, 10, 10, nil)
	h.collector.cfg.Calendar = calendar
	// No window within 30 days of 2026-11-30; from 2026-12-01 the 2026-12-30
	// opening window is in range.
	h.clock.stop = time.Date(2026, 12, 30, 9, 5, 0, 0, time.FixedZone("KST", 9*3600))
	h.run(t)
	if calls := h.session.Calls(); len(calls) == 0 || calls[0] != "sub H0STANC0:005930" {
		t.Fatalf("Run stopped instead of waiting for a window: %v", calls)
	}
}

// CodeRabbit r4737007303: a frame that arrives after Run closed the collector
// is not queued behind the final drain.
func TestHandleAfterCloseQueuesNothing(t *testing.T) {
	h := newHarness(t, 10, 10, nil)
	h.collector.active[Registration{TR: TRKRX, Symbol: "005930"}] = true
	h.collector.batchID = testBatch
	h.collector.closed = true
	h.collector.Handle(frameEvent(t, "h0stanc0_one.txt", kstAt(8, 59, 58, 0)))
	if len(h.collector.queue) != 0 {
		t.Fatalf("queued %d rows after close", len(h.collector.queue))
	}
}
