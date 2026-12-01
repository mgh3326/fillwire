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

// r4747816575: a failed unsubscribe on demotion keeps the slot charged only
// until a retry succeeds; a symbol promoted again meanwhile is taken back.
func TestDiscoveredUnsubscribeFailureIsRetried(t *testing.T) {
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
		session := &fakeSession{}
		lane.Attach(context.Background(), session)
		synctest.Wait()
		held := func(id string) bool { _, ok := priorities(t, lane)[id]; return ok }
		if !held("tape-H0STASP0-454910") {
			t.Fatal("mover not admitted")
		}

		// Demoted while the session refuses unsubscribes: the slots stay charged.
		session.mu.Lock()
		session.unsubscribeErr = errors.New("socket busy")
		session.mu.Unlock()
		feed.set(nil)
		time.Sleep(time.Minute)
		synctest.Wait()
		if !held("tape-H0STASP0-454910") || !held("tape-H0STCNT0-454910") {
			t.Fatal("slot released although the wire registration may be live")
		}

		// Promoted again before the retry: taken back, no new subscribe.
		feed.set(nil, mover)
		calls := len(session.calls())
		time.Sleep(time.Minute)
		synctest.Wait()
		if len(session.calls()) != calls {
			t.Fatalf("re-promoted mover subscribed again: %v", session.calls()[calls:])
		}
		lane.Handle(ws.Event{TR: TRKRTrade, Raw: krTradeFrame(t, "454910", "100130"), ReceivedAt: now()})
		synctest.Wait()
		if lane.Stats().Written == 0 {
			t.Fatal("taken-back registration does not record")
		}

		// Demoted again; the first unsubscribe fails, the retry succeeds and
		// releases the slots.
		feed.set(nil)
		time.Sleep(time.Minute)
		synctest.Wait()
		session.mu.Lock()
		session.unsubscribeErr = nil
		session.mu.Unlock()
		time.Sleep(time.Minute)
		synctest.Wait()
		if held("tape-H0STASP0-454910") || held("tape-H0STCNT0-454910") {
			t.Fatalf("slots still charged after a successful retry: %v", priorities(t, lane))
		}
		if got := sorted(session.unsubs()); !slices.Equal(got, []string{"H0STASP0:454910", "H0STCNT0:454910"}) {
			t.Fatalf("unsubscriptions %v", got)
		}
	})
}

// od-193adbd2f1 / od-3adc89b2bb: the [kis_quotes] lane admits only into free
// capacity, so discovered movers leave its unheld slots free, and give
// slots back when that headroom grows.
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
		var headroom atomic.Int32
		headroom.Store(2) // one quote symbol, book and trade, not held yet
		lane, _, _ := newLane(t, []Target{{Market: MarketKR, Symbol: "005930", Venue: "KRX"}}, slots, now)
		lane.cfg.Discovered = feed.read
		lane.cfg.Headroom = func() int { return int(headroom.Load()) }
		defer lane.Close()
		lane.Attach(context.Background(), &fakeSession{})
		synctest.Wait()
		if free := slots.Free(); free != 2 {
			t.Fatalf("free slots %d, want the 2 the quote lane needs", free)
		}
		// The quote lane attaches: both its registrations fit.
		for _, id := range []string{"H0STCNT0|000660", "H0STASP0|000660"} {
			if victim, err := slots.Admit(id, 1); err != nil || victim != "" {
				t.Fatalf("quote admission %s: victim %q err %v", id, victim, err)
			}
		}
		headroom.Store(0)
		// The quote lane lets go and needs its room back later: discovery
		// shrinks to leave it.
		slots.Release("H0STCNT0|000660")
		slots.Release("H0STASP0|000660")
		time.Sleep(time.Minute)
		synctest.Wait()
		if free := slots.Free(); free != 0 {
			t.Fatalf("free %d after headroom 0, want discovery to use all 5", free)
		}
		headroom.Store(2)
		time.Sleep(time.Minute)
		synctest.Wait()
		if free := slots.Free(); free != 2 {
			t.Fatalf("free %d after headroom grew, want 2 given back", free)
		}
		held := priorities(t, lane)
		for _, id := range []string{"tape-H0NXASP0-034020", "tape-H0STASP0-034020", "tape-H0STCNT0-034020"} {
			if _, ok := held[id]; !ok {
				t.Fatalf("strongest mover lost %s: %v", id, held)
			}
		}
	})
}
