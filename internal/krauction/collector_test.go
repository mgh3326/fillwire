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
	"github.com/mgh3326/fillwire/internal/ratebudget"
)

type fakeSession struct {
	mu        sync.Mutex
	calls     []string
	failOn    map[string]bool // "tr:key" whose Subscribe fails
	unsubFail bool            // the socket is gone: unsubscribe writes fail
	// wire is what the server holds; reject makes an unsubscribe of a pair
	// it does not hold come back as a KIS rejection.
	wire   map[string]bool
	reject bool
	// refuse makes the next n unsubscribes of a pair come back as a KIS
	// refusal while the pair stays live (a generic rt_cd != 0).
	refuse map[string]int
	// block makes every unsubscribe wait for its context.
	block bool
}

func (s *fakeSession) record(call string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls = append(s.calls, call)
}

func (s *fakeSession) Subscribe(_ context.Context, tr, key string) error {
	s.record("sub " + tr + ":" + key)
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
	if s.unsubFail {
		return errors.New("unsubscribe failed")
	}
	if s.reject && !s.wire[tr+":"+key] {
		return &ws.SubscribeError{TR: tr, RTCD: "1", Msg1: "not subscribed"}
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
// reconcile, before the window ends; a failed unsubscribe at the end keeps
// the slot charged.
func TestCollectorDemotionAndStuckUnsubscribe(t *testing.T) {
	uni := fakeUniverse{rows: []UniverseRow{
		{Symbol: "005930", Name: "삼성전자"}, {Symbol: "005935", Name: "삼성전자우"},
	}}
	h := newHarness(t, 10, 10, uni)
	h.at(kstAt(8, 40, 0, 0), func() { h.slots.Release("auction-H0STANC0-005935") })
	h.at(kstAt(8, 50, 0, 0), func() { h.session.set(func(s *fakeSession) { s.unsubFail = true }) })
	h.run(t)
	calls := h.session.Calls()
	if len(calls) < 4 || calls[2] != "unsub H0STANC0:005935" || calls[3] != "unsub H0STANC0:005930" {
		t.Fatalf("calls %v", calls)
	}
	// The unconfirmed removal is retried between windows.
	for _, call := range calls[4:] {
		if call != "unsub H0STANC0:005930" {
			t.Fatalf("retry calls %v", calls[4:])
		}
	}
	if len(calls) < 6 {
		t.Fatalf("no retry of the unconfirmed removal: %v", calls)
	}
	held := h.slots.Held()
	if len(held) != 2 || !slices.ContainsFunc(held, func(x ratebudget.Held) bool { return x.ID == "auction-H0STANC0-005930" }) {
		t.Fatalf("a stuck registration must keep its slot: %+v", held)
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

// Review r4736933871: a window that closes while the socket is gone keeps
// the slots charged only until a later removal proves the pairs gone, not
// for the rest of the process.
func TestCollectorReleasesStaleSlotsOnceRemovalIsConfirmed(t *testing.T) {
	uni := fakeUniverse{rows: []UniverseRow{{Symbol: "005930", Name: "삼성전자"}, {Symbol: "005935", Name: "삼성전자우"}}}
	h := newHarness(t, 10, 10, uni)
	h.at(kstAt(9, 0, 0, 0), func() { h.session.set(func(s *fakeSession) { s.unsubFail = true }) })
	h.at(kstAt(9, 0, 31, 0), func() {
		if got := heldIDs(h.slots); len(got) != 3 {
			t.Errorf("stuck removals must stay charged while unconfirmed: %v", got)
		}
	})
	h.at(kstAt(9, 2, 0, 0), func() { h.session.set(func(s *fakeSession) { s.unsubFail = false }) })
	h.run(t)
	if got := heldIDs(h.slots); !slices.Equal(got, []string{"fills"}) {
		t.Fatalf("slots after the confirmed retry %v", got)
	}
	if live := h.session.live(); len(live) != 0 {
		t.Fatalf("still live %v", live)
	}
}

// Review r4736933871 and r4736933875: after a reconnect the collector
// sweeps what it does not want. A KIS rejection of the removal proves the
// pair gone (the slot is released), and a pair that the restore brought
// back after its removal is removed again.
func TestCollectorReconnectSweep(t *testing.T) {
	uni := fakeUniverse{rows: []UniverseRow{{Symbol: "005930", Name: "삼성전자"}, {Symbol: "005935", Name: "삼성전자우"}}}
	h := newHarness(t, 10, 10, uni)
	h.clock.stop = kstAt(9, 1, 0, 0)
	waitFor := func(what string, ok func() bool) {
		deadline := time.Now().Add(2 * time.Second)
		for !ok() {
			if time.Now().After(deadline) {
				t.Fatalf("timed out waiting for %s: calls %v", what, h.session.Calls())
			}
			time.Sleep(time.Millisecond)
		}
	}
	// The window closes during reconnect backoff: the removals fail.
	h.at(kstAt(8, 59, 59, 0), func() { h.session.set(func(s *fakeSession) { s.unsubFail = true }) })
	h.at(kstAt(9, 0, 31, 0), func() {
		// The new socket comes up. 005930 was dropped from the restore
		// list; 005935 was being restored when the removal ran and is back.
		h.session.set(func(s *fakeSession) {
			s.unsubFail, s.reject = false, true
			s.wire = map[string]bool{"H0STANC0:005935": true}
		})
		h.collector.Reconnected()
		waitFor("the sweep", func() bool {
			return len(h.session.live()) == 0 && slices.Equal(heldIDs(h.slots), []string{"fills"})
		})
	})
	h.run(t)
	if got := heldIDs(h.slots); !slices.Equal(got, []string{"fills"}) {
		t.Fatalf("slots %v", got)
	}
}

// Review r4736933875: the window closed cleanly (removals acknowledged, slots
// released), but a reconnect restore that overlapped the close brought a
// pair back. The sweep after the reconnect notice removes it.
func TestCollectorReconnectRemovesRevivedPair(t *testing.T) {
	uni := fakeUniverse{rows: []UniverseRow{{Symbol: "005930", Name: "삼성전자"}}}
	h := newHarness(t, 10, 10, uni)
	h.clock.stop = kstAt(9, 1, 0, 0)
	h.at(kstAt(9, 0, 31, 0), func() {
		if got := heldIDs(h.slots); !slices.Equal(got, []string{"fills"}) {
			t.Errorf("a clean close must release its slots: %v", got)
		}
		h.session.set(func(s *fakeSession) { s.wire = map[string]bool{"H0STANC0:005930": true} })
		h.collector.Reconnected()
		deadline := time.Now().Add(2 * time.Second)
		for len(h.session.live()) != 0 {
			if time.Now().After(deadline) {
				t.Errorf("revived pair still live: %v", h.session.live())
				return
			}
			time.Sleep(time.Millisecond)
		}
	})
	h.run(t)
	// The close removed the pair, and the sweep removed it again.
	calls := h.session.Calls()
	if n := len(calls); calls[n-1] != "unsub H0STANC0:005930" || calls[n-2] != "unsub H0STANC0:005930" {
		t.Fatalf("calls %v", calls)
	}
}

func waitUntil(t *testing.T, what string, ok func() bool) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for !ok() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(time.Millisecond)
	}
}

// Review r4737043217: a refused unsubscribe is not proof the pair is gone
// (go-kis reports every nonzero rt_cd as a SubscribeError). The slot stays
// charged while the pair is live, and is released once a success ACK proves
// the removal.
func TestCollectorRefusedRemovalIsNotProof(t *testing.T) {
	uni := fakeUniverse{rows: []UniverseRow{{Symbol: "005930", Name: "삼성전자"}}}
	h := newHarness(t, 10, 10, uni)
	// Refused at the close and again at the first retry, both while live.
	h.session.set(func(s *fakeSession) { s.refuse = map[string]int{"H0STANC0:005930": 2} })
	h.at(kstAt(9, 0, 31, 0), func() {
		if got := heldIDs(h.slots); !slices.Contains(got, "auction-H0STANC0-005930") || len(h.session.live()) != 1 {
			t.Errorf("a refused removal released the slot of a live pair: slots %v live %v", got, h.session.live())
		}
	})
	h.run(t)
	if got := heldIDs(h.slots); !slices.Equal(got, []string{"fills"}) || len(h.session.live()) != 0 {
		t.Fatalf("after the confirmed retry: slots %v live %v", got, h.session.live())
	}
}

// Review r4737043398: a second reconnect whose restore revives the pair
// again after the first sweep is swept too.
func TestCollectorOverlappingReconnectsSweepAgain(t *testing.T) {
	uni := fakeUniverse{rows: []UniverseRow{{Symbol: "005930", Name: "삼성전자"}}}
	h := newHarness(t, 10, 10, uni)
	h.clock.stop = kstAt(9, 1, 0, 0)
	revive := func() { h.session.set(func(s *fakeSession) { s.wire = map[string]bool{"H0STANC0:005930": true} }) }
	h.at(kstAt(9, 0, 31, 0), func() {
		revive()
		h.collector.Reconnected()
		waitUntil(t, "the first sweep", func() bool { return len(h.session.live()) == 0 })
		revive()
		h.collector.Reconnected()
		waitUntil(t, "the second sweep", func() bool { return len(h.session.live()) == 0 })
	})
	h.run(t)
}

// Review r4737043209: a revived pair whose post-reconnect removal cannot be
// confirmed keeps a charged slot.
func TestCollectorUnconfirmedRevivalStaysCharged(t *testing.T) {
	uni := fakeUniverse{rows: []UniverseRow{{Symbol: "005930", Name: "삼성전자"}}}
	h := newHarness(t, 10, 10, uni)
	h.clock.stop = kstAt(9, 1, 0, 0)
	h.at(kstAt(9, 0, 31, 0), func() {
		h.session.set(func(s *fakeSession) {
			s.wire = map[string]bool{"H0STANC0:005930": true}
			s.unsubFail = true
		})
		h.collector.Reconnected()
		waitUntil(t, "the sweep to charge the slot", func() bool {
			return slices.Contains(heldIDs(h.slots), "auction-H0STANC0-005930")
		})
	})
	h.run(t)
}

// Review r4737043419: the sweep stops when its context ends instead of
// waiting out every silent request.
func TestCollectorSweepIsCancellationAware(t *testing.T) {
	h := newHarness(t, 50, 40, nil)
	h.session.set(func(s *fakeSession) { s.block = true })
	h.collector.mu.Lock()
	for i := 0; i < 10; i++ {
		h.collector.removed[Registration{TR: TRKRX, Symbol: fmt.Sprintf("00593%d", i)}] = true
	}
	h.collector.retainUntil = h.clock.Now().Add(time.Hour)
	h.collector.mu.Unlock()
	ctx, cancel := context.WithCancel(context.Background())
	time.AfterFunc(50*time.Millisecond, cancel)
	started := time.Now()
	h.collector.sweep(ctx, h.session, true)
	if took := time.Since(started); took > time.Second {
		t.Fatalf("sweep took %v after cancellation", took)
	}
}
