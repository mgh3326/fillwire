package kistape

import (
	"context"
	"errors"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/mgh3326/fillwire/internal/gokis/kis/ws"
)

// discoveredFeed is a promoted set the test changes between minutes.
type discoveredFeed struct {
	mu      sync.Mutex
	targets []Target
	err     error
}

func (f *discoveredFeed) set(err error, targets ...Target) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.targets, f.err = targets, err
}

func (f *discoveredFeed) read() ([]Target, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]Target(nil), f.targets...), f.err
}

func priorities(t *testing.T, lane *Lane) map[string]int {
	t.Helper()
	out := map[string]int{}
	for _, held := range lane.cfg.Slots.Held() {
		out[held.ID] = held.Priority
	}
	return out
}

// The 2026-12-01 shape: 두산에너빌리티 moves in the NXT pre-market. The
// discovered movers take only the budget the fixed targets leave, at the
// lowest priority, NXT book first; they follow the promoted set minute by
// minute, any other registration can evict them, and they are recorded
// with origin "discovery".
func TestDiscoveredMoversUseTheLeftoverBudget(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		at := nxtAt(8, 9)
		now := func() time.Time { return at.Add(time.Since(start)) }
		// 3 fixed session reservations + 2 for 005930 leave 3 slots.
		slots := sharedBudget(t, 8, "fills")
		feed := &discoveredFeed{}
		feed.set(nil,
			Target{Market: MarketKR, Symbol: "005930", Venue: "KRX", NXTEligible: true}, // already a fixed target
			Target{Market: MarketKR, Symbol: "034020", Venue: "KRX", NXTEligible: true},
			Target{Market: MarketKR, Symbol: "439260", Venue: "KRX", NXTEligible: true},
		)
		lane, sink, dir := newLane(t, []Target{{Market: MarketKR, Symbol: "005930", Venue: "KRX"}}, slots, now)
		lane.cfg.Discovered = feed.read
		defer lane.Close()
		session := &fakeSession{}
		lane.Attach(context.Background(), session)
		synctest.Wait()

		want := []string{"H0STASP0:005930", "H0STCNT0:005930", "H0NXASP0:034020", "H0STASP0:034020", "H0STCNT0:034020"}
		if got := session.calls(); !slices.Equal(got, want) {
			t.Fatalf("subscriptions %v, want %v (439260 waits for budget)", got, want)
		}
		held := priorities(t, lane)
		for _, id := range []string{"tape-H0NXASP0-034020", "tape-H0STASP0-034020", "tape-H0STCNT0-034020"} {
			if held[id] != DiscoveredPriority {
				t.Fatalf("slot %s priority %d, held %v", id, held[id], held)
			}
		}
		if held["tape-H0STASP0-005930"] != 0 {
			t.Fatalf("fixed slot changed: %v", held)
		}
		// 439260 does not fit the free slots and is not even attempted.
		if stats := lane.Stats(); stats.Discovered != 2 || stats.Refused != 0 {
			t.Fatalf("stats discovered %d refused %d", stats.Discovered, stats.Refused)
		}

		// A discovered trade is recorded with its origin.
		lane.Handle(ws.Event{TR: TRKRTrade, Raw: krTradeFrame(t, "034020", "080930"), ReceivedAt: now()})
		synctest.Wait()

		// 034020 is demoted upstream: next minute its slots go to 439260.
		feed.set(nil, Target{Market: MarketKR, Symbol: "439260", Venue: "KRX", NXTEligible: true})
		time.Sleep(time.Minute)
		synctest.Wait()
		if got := session.unsubs(); !slices.Equal(sorted(got), []string{"H0NXASP0:034020", "H0STASP0:034020", "H0STCNT0:034020"}) {
			t.Fatalf("unsubscriptions %v", got)
		}
		if got := session.calls(); !slices.Equal(got[len(got)-3:], []string{"H0NXASP0:439260", "H0STASP0:439260", "H0STCNT0:439260"}) {
			t.Fatalf("subscriptions %v", got)
		}

		// Any other lane's admission evicts a discovered registration and
		// never the fixed ones.
		victim, err := slots.Admit("existing-lane", -1)
		if err != nil || victim != "tape-H0NXASP0-439260" {
			t.Fatalf("admission evicted %q (%v)", victim, err)
		}
		synctest.Wait()
		// The discovery never takes it back while the budget is full.
		time.Sleep(time.Minute)
		synctest.Wait()
		if _, err := slots.Admit("tape-probe", DiscoveredPriority); err == nil {
			t.Fatal("a discovered admission evicted another entry")
		}

		// The promoted set becomes unreadable (the discovery loop stopped):
		// every discovered registration is dropped and its slots released.
		feed.set(errors.New("krdiscovery: state file is stale"))
		time.Sleep(time.Minute)
		synctest.Wait()
		for id := range priorities(t, lane) {
			if id == "tape-H0STASP0-439260" || id == "tape-H0STCNT0-439260" {
				t.Fatalf("discovered slot %s still held after the set lapsed", id)
			}
		}
		if lane.Stats().Discovered != 0 {
			t.Fatal("discovered count after lapse")
		}
		lane.Close()
		sink.Close()
		lines := readDayFile(t, dir, StreamTrade, at.UTC().Format("2006-01-02"), MarketKR)
		if len(lines) != 1 || lines[0].Symbol != "034020" || lines[0].Origin != OriginDiscovery {
			t.Fatalf("trade lines %+v", lines)
		}
	})
}

func sorted(in []string) []string {
	out := slices.Clone(in)
	slices.Sort(out)
	return out
}

// od-193adbd2f1 / od-3adc89b2bb: the [kis_quotes] lane admits only into free
// capacity, so discovered movers leave room for its unheld slots, and give
// slots back when that room shrinks.
func TestDiscoveredMoversLeaveQuoteHeadroom(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		at := nxtAt(8, 9)
		now := func() time.Time { return at.Add(time.Since(start)) }
		// 3 session reservations + 2 for 005930 leave 5 free slots.
		slots := sharedBudget(t, 10, "fills")
		feed := &discoveredFeed{}
		feed.set(nil,
			Target{Market: MarketKR, Symbol: "034020", Venue: "KRX", NXTEligible: true},
			Target{Market: MarketKR, Symbol: "439260", Venue: "KRX", NXTEligible: true},
		)
		quote := []string{"H0STCNT0|000660", "H0STASP0|000660"}
		var keep atomic.Value
		keep.Store(quote)
		lane, _, _ := newLane(t, []Target{{Market: MarketKR, Symbol: "005930", Venue: "KRX"}}, slots, now)
		lane.cfg.Discovered = feed.read
		lane.cfg.Keep = func() []string { return keep.Load().([]string) }
		defer lane.Close()
		lane.Attach(context.Background(), &fakeSession{})
		synctest.Wait()
		if free := slots.Free(); free != 2 {
			t.Fatalf("free slots %d, want the 2 the quote lane needs", free)
		}
		for _, id := range quote {
			if victim, err := slots.Admit(id, 1); err != nil || victim != "" {
				t.Fatalf("quote admission %s: victim %q err %v", id, victim, err)
			}
		}
		// No quote lane configured: discovery may use every slot.
		keep.Store([]string{})
		slots.Release(quote[0])
		slots.Release(quote[1])
		time.Sleep(time.Minute)
		synctest.Wait()
		if free := slots.Free(); free != 0 {
			t.Fatalf("free %d with nothing kept, want discovery to use all 5", free)
		}
		// The quote room is needed again: discovery gives back its weakest.
		keep.Store(quote)
		time.Sleep(time.Minute)
		synctest.Wait()
		if free := slots.Free(); free != 2 {
			t.Fatalf("free %d after the kept room grew, want 2 given back", free)
		}
		held := priorities(t, lane)
		for _, id := range []string{"tape-H0NXASP0-034020", "tape-H0STASP0-034020", "tape-H0STCNT0-034020"} {
			if _, ok := held[id]; !ok {
				t.Fatalf("strongest mover lost %s: %v", id, held)
			}
		}
	})
}

// refSession models fillwire's kisSession: one wire registration per pair,
// shared by reference count. Unsubscribe drops the caller's reference even
// when the wire call fails (go-kis forgets the pair either way);
// UnsubscribeUnheld reaches the wire only while nobody holds the pair.
type refSession struct {
	mu         sync.Mutex
	refs       map[string]int
	wireSubs   []string
	wireUnsubs []string
	failUnsub  bool
}

func (s *refSession) Subscribe(_ context.Context, tr, key string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	id := tr + ":" + key
	if s.refs[id] > 0 {
		s.refs[id]++
		return nil
	}
	s.wireSubs = append(s.wireSubs, id)
	s.refs[id] = 1
	return nil
}

func (s *refSession) Unsubscribe(_ context.Context, tr, key string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	id := tr + ":" + key
	if s.refs[id] > 1 {
		s.refs[id]--
		return nil
	}
	delete(s.refs, id)
	if s.failUnsub {
		return errors.New("ack timeout")
	}
	s.wireUnsubs = append(s.wireUnsubs, id)
	return nil
}

func (s *refSession) UnsubscribeUnheld(_ context.Context, tr, key string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	id := tr + ":" + key
	if s.refs[id] > 0 {
		return nil
	}
	if s.failUnsub {
		return errors.New("ack timeout")
	}
	s.wireUnsubs = append(s.wireUnsubs, id)
	return nil
}

func (s *refSession) setFail(fail bool) { s.mu.Lock(); s.failUnsub = fail; s.mu.Unlock() }

func (s *refSession) count(list *[]string, id string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := 0
	for _, x := range *list {
		if x == id {
			n++
		}
	}
	return n
}

// r4748055773 / r4748063262: a failed unsubscribe leaves the tape with no
// session reference. A symbol promoted again subscribes again (a real
// reference); a pair left behind is cleaned up with UnsubscribeUnheld, which
// never takes another lane's reference, and its slot is released only then.
func TestDiscoveredCleanupRespectsSessionReferences(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		at := nxtAt(10, 0)
		now := func() time.Time { return at.Add(time.Since(start)) }
		slots := sharedBudget(t, 10, "fills")
		feed := &discoveredFeed{}
		mover := Target{Market: MarketKR, Symbol: "454910", Venue: "KRX"}
		feed.set(nil, mover)
		lane, _, _ := newLane(t, []Target{{Market: MarketKR, Symbol: "005930", Venue: "KRX"}}, slots, now)
		lane.cfg.Discovered = feed.read
		defer lane.Close()
		session := &refSession{refs: map[string]int{}}
		lane.Attach(context.Background(), session)
		synctest.Wait()
		trade := "H0STCNT0:454910"
		held := func(id string) bool { _, ok := priorities(t, lane)[id]; return ok }

		// Demoted; the unsubscribe fails after the session dropped the
		// reference. The slot stays charged.
		session.setFail(true)
		feed.set(nil)
		time.Sleep(time.Minute)
		synctest.Wait()
		if !held("tape-H0STCNT0-454910") {
			t.Fatal("slot released although the broker may still hold the registration")
		}
		// Promoted again: the tape must subscribe again, not assume the feed.
		session.setFail(false)
		feed.set(nil, mover)
		time.Sleep(time.Minute)
		synctest.Wait()
		if n := session.count(&session.wireSubs, trade); n != 2 {
			t.Fatalf("wire subscribes for %s = %d, want 2 (re-promotion reacquires the feed)", trade, n)
		}
		lane.Handle(ws.Event{TR: TRKRTrade, Raw: krTradeFrame(t, "454910", "100230"), ReceivedAt: now()})
		synctest.Wait()
		if lane.Stats().Written == 0 {
			t.Fatal("re-promoted mover not recorded")
		}

		// Another lane takes the same pair, then the mover is demoted with a
		// failing unsubscribe: the cleanup must not remove the other lane's feed.
		session.Subscribe(context.Background(), "H0STCNT0", "454910")
		session.setFail(true)
		feed.set(nil)
		time.Sleep(time.Minute)
		synctest.Wait()
		session.setFail(false)
		time.Sleep(time.Minute)
		synctest.Wait()
		if session.count(&session.wireUnsubs, trade) != 0 {
			t.Fatal("tape cleanup unsubscribed a pair another lane holds")
		}
		session.mu.Lock()
		refs := session.refs[trade]
		session.mu.Unlock()
		if refs != 1 || held("tape-H0STCNT0-454910") {
			t.Fatalf("other lane refs %d, tape slot held %v", refs, held("tape-H0STCNT0-454910"))
		}
	})
}

// r4748055766 / r4748063270: replacing a mover whose unsubscribe failed
// cannot spend the room kept for the quote lane: every discovered admission
// is checked against the kept ids under the budget lock.
func TestDiscoveredReplacementKeepsQuoteRoom(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		at := nxtAt(8, 9)
		now := func() time.Time { return at.Add(time.Since(start)) }
		slots := sharedBudget(t, 10, "fills") // 5 free after 005930
		keep := []string{"H0STCNT0|000660", "H0STASP0|000660"}
		feed := &discoveredFeed{}
		feed.set(nil, Target{Market: MarketKR, Symbol: "034020", Venue: "KRX", NXTEligible: true})
		lane, _, _ := newLane(t, []Target{{Market: MarketKR, Symbol: "005930", Venue: "KRX"}}, slots, now)
		lane.cfg.Discovered = feed.read
		lane.cfg.Keep = func() []string { return keep }
		defer lane.Close()
		session := &refSession{refs: map[string]int{}}
		lane.Attach(context.Background(), session)
		synctest.Wait()
		if free := slots.Free(); free != 2 {
			t.Fatalf("free %d, want the 2 kept for the quote", free)
		}
		session.setFail(true)
		feed.set(nil, Target{Market: MarketKR, Symbol: "439260", Venue: "KRX", NXTEligible: true})
		time.Sleep(time.Minute)
		synctest.Wait()
		if free := slots.Free(); free != 2 {
			t.Fatalf("free %d after the replacement, want the quote's 2 untouched", free)
		}
		for _, id := range keep {
			if victim, err := slots.Admit(id, 1); err != nil || victim != "" {
				t.Fatalf("quote admission %s: %q %v", id, victim, err)
			}
		}
	})
}
