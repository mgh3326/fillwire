package kistape

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/mgh3326/fillwire/internal/book"
	"github.com/mgh3326/fillwire/internal/gokis/kis/ws"
	"github.com/mgh3326/fillwire/internal/kst"
	"github.com/mgh3326/fillwire/internal/marketminute"
	"github.com/mgh3326/fillwire/internal/ratebudget"
)

func nxtAt(hour, minute int) time.Time {
	return time.Date(2026, 11, 30, hour, minute, 0, 0, kst.Zone)
}

func TestNXTSessionCalendar(t *testing.T) {
	calendar, err := marketminute.LoadCalendar([]byte(`{"kr_closed":["2026-12-25","2026-12-31","2027-01-01"],"kr_sessions":{"2026-11-19":{"open":"10:00","close":"16:30"}}}`))
	if err != nil {
		t.Fatal(err)
	}
	date := func(y int, m time.Month, d, hour, minute int) time.Time {
		return time.Date(y, m, d, hour, minute, 0, 0, kst.Zone)
	}
	for _, tc := range []struct {
		name   string
		at     time.Time
		active bool
		next   time.Time
	}{
		{"closed run", date(2026, 12, 24, 20, 0), false, date(2026, 12, 28, 8, 0)},
		{"new year pre skipped", date(2027, 1, 4, 8, 10), false, date(2027, 1, 4, 15, 40)},
		{"new year after active", date(2027, 1, 4, 15, 40), true, date(2027, 1, 4, 20, 0)},
		{"exam pre skipped", date(2026, 11, 19, 8, 10), false, date(2026, 11, 19, 16, 40)},
		{"exam after active", date(2026, 11, 19, 16, 40), true, date(2026, 11, 19, 20, 0)},
		{"ordinary day unchanged", date(2026, 11, 30, 8, 0), true, date(2026, 11, 30, 8, 50)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			active, next := nxtSession(tc.at.UTC(), calendar)
			if active != tc.active || !next.Equal(tc.next) {
				t.Fatalf("active=%v next=%v, want %v %v", active, next, tc.active, tc.next)
			}
		})
	}
}

func TestNXTClosedDayDoesNotSubscribeOrTakeSlot(t *testing.T) {
	calendar, err := marketminute.LoadCalendar([]byte(`{"kr_closed":["2026-12-25"]}`))
	if err != nil {
		t.Fatal(err)
	}
	at := time.Date(2026, 12, 25, 8, 10, 0, 0, kst.Zone)
	slots := sharedBudget(t, 8, "fills")
	targets := []Target{{Market: MarketKR, Symbol: "005930", Venue: "KRX", NXTEligible: true}}
	lane, _, _ := newLane(t, targets, slots, func() time.Time { return at })
	lane.cfg.Calendar = calendar
	var logs bytes.Buffer
	lane.cfg.Logger = slog.New(slog.NewTextHandler(&logs, nil))
	defer lane.Close()
	session := &fakeSession{}
	baseCalls, baseHeld := len(session.calls()), len(slots.Held())
	for _, closedAt := range []time.Time{
		time.Date(2026, 12, 25, 8, 10, 0, 0, kst.Zone),
		time.Date(2026, 12, 25, 16, 0, 0, 0, kst.Zone),
	} {
		at = closedAt
		lane.updateNXT(context.Background(), session, targets)
		if len(session.calls()) != baseCalls || len(slots.Held()) != baseHeld {
			t.Fatalf("closed at %v: subscriptions=%v held=%v", at, session.calls(), slots.Held())
		}
	}
	if strings.Contains(strings.ToLower(logs.String()), "stale") {
		t.Fatalf("closed day produced stale warning: %s", logs.String())
	}
	at = time.Date(2026, 12, 28, 8, 0, 0, 0, kst.Zone)
	lane.updateNXT(context.Background(), session, targets)
	if got := session.calls(); len(got) != baseCalls+1 || got[len(got)-1] != "H0NXASP0:005930" {
		t.Fatalf("next trading day subscriptions = %v", got)
	}
	if len(slots.Held()) != baseHeld+1 {
		t.Fatalf("next trading day held slots = %v", slots.Held())
	}
}

func TestNXTCalendarSchedulerUsesClosedDays(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		calendar, err := marketminute.LoadCalendar([]byte(`{"kr_closed":["2026-12-25"]}`))
		if err != nil {
			t.Fatal(err)
		}
		base := time.Date(2026, 12, 25, 8, 10, 0, 0, kst.Zone)
		started := time.Now()
		now := func() time.Time { return base.Add(time.Since(started)) }
		targets := []Target{{Market: MarketKR, Symbol: "005930", Venue: "KRX", NXTEligible: true}}
		slots := sharedBudget(t, 8, "fills")
		lane, _, _ := newLane(t, targets, slots, now)
		lane.cfg.Calendar = calendar
		session := &fakeSession{}
		defer lane.Close()
		lane.Attach(context.Background(), session)
		synctest.Wait()
		baseHeld := len(slots.Held())
		assertNoNXT := func(at string) {
			t.Helper()
			if got := session.calls(); slices.Contains(got, "H0NXASP0:005930") {
				t.Fatalf("NXT subscribed at %s: %v", at, got)
			}
			if len(slots.Held()) != baseHeld {
				t.Fatalf("NXT slot taken at %s: %v", at, slots.Held())
			}
		}
		assertNoNXT("2026-12-25 08:10")
		time.Sleep(7*time.Hour + 50*time.Minute)
		synctest.Wait()
		assertNoNXT("2026-12-25 16:00")
		time.Sleep(64 * time.Hour)
		synctest.Wait()
		if got := session.calls(); !slices.Contains(got, "H0NXASP0:005930") {
			t.Fatalf("NXT not subscribed at 2026-12-28 08:00: %v", got)
		}
		if len(slots.Held()) != baseHeld+1 {
			t.Fatalf("Monday NXT slot count=%d, want %d: %v", len(slots.Held()), baseHeld+1, slots.Held())
		}
	})
}

func TestNXTStaleWarningFollowsActualSubscription(t *testing.T) {
	for _, tc := range []struct {
		name string
		at   time.Time
		want bool
	}{
		{name: "open", at: time.Date(2026, 12, 28, 8, 10, 0, 0, kst.Zone), want: true},
		{name: "closed", at: time.Date(2026, 12, 25, 8, 10, 0, 0, kst.Zone)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				calendar, err := marketminute.LoadCalendar([]byte(`{"kr_closed":["2026-12-25"]}`))
				if err != nil {
					t.Fatal(err)
				}
				started := time.Now()
				now := func() time.Time { return tc.at.Add(time.Since(started)) }
				targets := []Target{{Market: MarketKR, Symbol: "005930", Venue: "KRX", NXTEligible: true}}
				slots := sharedBudget(t, 8, "fills")
				lane, _, _ := newLane(t, targets, slots, now)
				lane.cfg.Calendar = calendar
				var logs bytes.Buffer
				lane.cfg.Logger = slog.New(slog.NewTextHandler(&logs, nil))
				session := &fakeSession{}
				defer lane.Close()
				lane.Attach(context.Background(), session)
				synctest.Wait()
				time.Sleep(6 * time.Minute)
				synctest.Wait()
				got := logs.String()
				hasWarning := strings.Contains(got, "KIS 기록 스트림 정체") && strings.Contains(got, "H0NXASP0:005930")
				if hasWarning != tc.want {
					t.Fatalf("stale warning present=%v want=%v logs=%s", hasWarning, tc.want, got)
				}
			})
		})
	}
}

type nxtHolidayRecoverySession struct{ fakeSession }

func (s *nxtHolidayRecoverySession) UnsubscribeUnheld(ctx context.Context, tr, key string) error {
	if tr == TRNXTBook {
		return &ws.SubscribeError{TR: tr, RTCD: "1"}
	}
	return s.fakeSession.UnsubscribeUnheld(ctx, tr, key)
}

func TestNXTStaleRecoveryWaitsForCalendarWindow(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		calendar, err := marketminute.LoadCalendar([]byte(`{"kr_closed":["2026-12-25"]}`))
		if err != nil {
			t.Fatal(err)
		}
		base := time.Date(2026, 12, 25, 8, 10, 0, 0, kst.Zone)
		started := time.Now()
		now := func() time.Time { return base.Add(time.Since(started)) }
		targets := []Target{{Market: MarketKR, Symbol: "005930", Venue: "KRX", NXTEligible: true}}
		slots := sharedBudget(t, 8, "fills")
		lane, _, _ := newLane(t, targets, slots, now)
		lane.cfg.Calendar = calendar
		lane.cfg.FetchTargets = func(context.Context) ([]Target, error) { return targets, nil }
		lane.cfg.RefreshInterval = 7 * 24 * time.Hour
		session := &nxtHolidayRecoverySession{}
		defer lane.Close()
		lane.Attach(context.Background(), session)
		synctest.Wait()
		key := regKey{TRNXTBook, "005930"}
		lane.mu.Lock()
		lane.stale[key] = true
		lane.mu.Unlock()

		lane.Reconnected()
		synctest.Wait()
		if got := session.calls(); slices.Contains(got, "H0NXASP0:005930") {
			t.Fatalf("NXT recovery probe subscribed during closed morning: %v", got)
		}
		if held := slots.Held(); slices.ContainsFunc(held, func(h ratebudget.Held) bool { return h.ID == slotID(TRNXTBook, "005930") }) {
			t.Fatalf("closed-day recovery took the NXT slot: %v", held)
		}

		time.Sleep(7*time.Hour + 50*time.Minute)
		synctest.Wait()
		lane.Reconnected()
		synctest.Wait()
		if got := session.calls(); slices.Contains(got, "H0NXASP0:005930") {
			t.Fatalf("NXT recovery probe subscribed during closed afternoon: %v", got)
		}
		if held := slots.Held(); slices.ContainsFunc(held, func(h ratebudget.Held) bool { return h.ID == slotID(TRNXTBook, "005930") }) {
			t.Fatalf("closed-afternoon recovery took the NXT slot: %v", held)
		}

		time.Sleep(64 * time.Hour)
		synctest.Wait()
		got := session.calls()
		nxtCalls := 0
		for _, call := range got {
			if call == "H0NXASP0:005930" {
				nxtCalls++
			}
		}
		if nxtCalls != 2 {
			t.Fatalf("NXT recovery and open subscriptions at next window = %v, want probe and active subscription", got)
		}
		if held := slots.Held(); !slices.ContainsFunc(held, func(h ratebudget.Held) bool { return h.ID == slotID(TRNXTBook, "005930") }) {
			t.Fatalf("next-window subscription did not hold the NXT slot: %v", held)
		}
	})
}

// nxtBookRecord builds the field groups in KIS's 65-column asking_price_nxt
// sample (pinned in book.ParseNXTFrame). Prices, quantities and totals differ
// across the groups. The six midpoint fields distinguish it from KRX's layout.
func nxtBookRecord(symbol, hour string) string {
	fields := []string{symbol, hour, "0"}
	for _, base := range []int{71000, 70000, 100, 200} {
		for level := range 10 {
			fields = append(fields, strconv.Itoa(base+level))
		}
	}
	fields = append(fields, "1045", "2045")
	for range 14 {
		fields = append(fields, "0")
	}
	fields = append(fields, "70500", "11", "1", "70550", "22", "2")
	return strings.Join(fields, "^")
}

// liveNXTFrame is a production H0NXASP0 frame (pi, received
// 2026-11-30T23:00:01.335Z): 62 fields per record, not the sample's 65.
const liveNXTFrame = "0|H0NXASP0|001|000660^080001^0^1259000^1260000^1262000^1263000^1264000^1265000^1266000^1268000^1269000^1270000^1250000^1249000^1248000^1247000^1246000^1245000^1244000^1243000^1241000^1240000^80^23^70^12^37^122^25^1^64^5^348^136^1^1^412^451^1000^105^296^153^439^2903^0^0^0^0^0^-1237000^5^-100.00^1075^-41^616^0^0^^0^0^0"

// preOpenNXTRecord builds a 62-field pre-open record like the production
// 08:00:00 frame for 000270: every price and size is 0 and only the expected
// price (ANTC_CNPR, field 47) is set.
func preOpenNXTRecord(symbol, hour string) string {
	fields := []string{symbol, hour, "0"}
	for range 42 {
		fields = append(fields, "0")
	}
	fields = append(fields, "0", "0", "98500", "0", "0", "0", "3", "0.00", "0", "0", "0", "0", "0", "", "0", "0", "0")
	return strings.Join(fields, "^")
}

func TestNXTSessionBoundaries(t *testing.T) {
	for _, testcase := range []struct {
		at, next time.Time
		active   bool
	}{
		{nxtAt(7, 59), nxtAt(8, 0), false},
		{nxtAt(8, 0), nxtAt(8, 50), true},
		{nxtAt(8, 50), nxtAt(15, 40), false},
		{nxtAt(15, 39), nxtAt(15, 40), false},
		{nxtAt(15, 40), nxtAt(20, 0), true},
		{nxtAt(20, 0), nxtAt(8, 0).AddDate(0, 0, 1), false},
		{nxtAt(20, 0).AddDate(0, 0, 4), nxtAt(8, 0).AddDate(0, 0, 7), false},
	} {
		active, next := nxtSession(testcase.at.UTC())
		if active != testcase.active || !next.Equal(testcase.next) {
			t.Errorf("%v: active=%v next=%v, want %v %v", testcase.at, active, next, testcase.active, testcase.next)
		}
	}
}

func TestNXTBookFrame(t *testing.T) {
	record := nxtBookRecord("005930", "154000")
	raw := []byte("0|H0NXASP0|001|" + record)
	frame, err := book.ParseNXTFrame(raw)
	if err != nil || len(frame.Books) != 1 {
		t.Fatalf("frame = %+v, error = %v", frame, err)
	}
	snapshot := frame.Books[0]
	if snapshot.Asks[0] != (book.Level{Price: 71000, Qty: 100}) ||
		snapshot.Bids[9] != (book.Level{Price: 70009, Qty: 209}) ||
		snapshot.TotalAsk != 1045 || snapshot.TotalBid != 2045 {
		t.Fatalf("snapshot = %+v", snapshot)
	}
	if _, err := book.ParseFrame(raw); !errors.Is(err, book.ErrUnsupportedTR) {
		t.Fatalf("KRX parser accepted NXT: %v", err)
	}
	short := []byte("0|H0NXASP0|001|" + strings.Join(strings.Split(record, "^")[:59], "^"))
	if _, err := book.ParseNXTFrame(short); !errors.Is(err, book.ErrMalformed) {
		t.Fatalf("short NXT record error = %v", err)
	}
}

func TestNXTLiveBookFrame(t *testing.T) {
	frame, err := book.ParseNXTFrame([]byte(liveNXTFrame))
	if err != nil || len(frame.Books) != 1 {
		t.Fatalf("frame = %+v, error = %v", frame, err)
	}
	snapshot := frame.Books[0]
	// The ten ask sizes sum to the total ask (439) and the ten bid sizes to
	// the total bid (2903), which fixes the size offsets.
	if snapshot.Symbol != "000660" || snapshot.Hour != "080001" ||
		snapshot.Asks[0] != (book.Level{Price: 1259000, Qty: 80}) ||
		snapshot.Bids[0] != (book.Level{Price: 1250000, Qty: 348}) ||
		snapshot.Asks[9] != (book.Level{Price: 1270000, Qty: 5}) ||
		snapshot.Bids[9] != (book.Level{Price: 1240000, Qty: 153}) ||
		snapshot.TotalAsk != 439 || snapshot.TotalBid != 2903 {
		t.Fatalf("snapshot = %+v", snapshot)
	}

	preOpen, err := book.ParseNXTFrame([]byte("0|H0NXASP0|001|" + preOpenNXTRecord("000270", "080000")))
	if err != nil || len(preOpen.Books) != 1 {
		t.Fatalf("pre-open frame = %+v, error = %v", preOpen, err)
	}
	if empty := preOpen.Books[0]; empty.Symbol != "000270" || empty.Asks[0] != (book.Level{}) ||
		empty.Bids[0] != (book.Level{}) || empty.TotalAsk != 0 || empty.TotalBid != 0 {
		t.Fatalf("pre-open snapshot = %+v", empty)
	}

	fields := strings.Split(strings.SplitN(liveNXTFrame, "|", 4)[3], "^")
	for _, width := range []int{61, 63, 64, 66} {
		record := slices.Clone(fields)
		for len(record) < width {
			record = append(record, "0")
		}
		raw := "0|H0NXASP0|001|" + strings.Join(record[:width], "^")
		if _, err := book.ParseNXTFrame([]byte(raw)); !errors.Is(err, book.ErrMalformed) {
			t.Errorf("%d-field NXT record error = %v", width, err)
		}
	}
}

func TestNXTLiveBookTape(t *testing.T) {
	at := nxtAt(8, 0).UTC()
	targets := []Target{
		{Market: MarketKR, Symbol: "000660", Venue: "KRX", NXTEligible: true},
		{Market: MarketKR, Symbol: "000270", Venue: "KRX", NXTEligible: true},
	}
	session := &fakeSession{}
	slots := sharedBudget(t, 9, "fills")
	lane, sink, dir := newLane(t, targets, slots, func() time.Time { return at })
	defer lane.Close()
	lane.Attach(context.Background(), session)
	waitForNXT(t, func() bool {
		stats := lane.Stats().Symbols
		return stats["H0NXASP0:000660"] != nil && stats["H0NXASP0:000270"] != nil
	})
	preOpen := "0|H0NXASP0|001|" + preOpenNXTRecord("000270", "080000")
	lane.Handle(ws.Event{TR: TRNXTBook, Raw: []byte(preOpen), ReceivedAt: at})
	lane.Handle(ws.Event{TR: TRNXTBook, Raw: []byte(liveNXTFrame), ReceivedAt: at.Add(time.Second)})
	lane.Close()
	if err := sink.Close(); err != nil {
		t.Fatal(err)
	}
	lines := readDayFile(t, dir, StreamBook, at.Format(time.DateOnly), MarketKR)
	if len(lines) != 2 {
		t.Fatalf("lines = %+v", lines)
	}
	for i, want := range []struct{ symbol, hour, raw string }{
		{"000270", "080000", preOpen},
		{"000660", "080001", liveNXTFrame},
	} {
		line := lines[i]
		if line.Kind != "book" || line.Venue != "NXT" || line.Market != "kr" || line.TR != "H0NXASP0" ||
			line.Symbol != want.symbol || line.ProviderTime["hour"] != want.hour || line.Raw != want.raw {
			t.Errorf("line %d = %+v", i, line)
		}
	}
}

func TestNXTBookTape(t *testing.T) {
	at := nxtAt(8, 0).UTC()
	targets := []Target{
		{Market: MarketKR, Symbol: "005930", Venue: "KRX", NXTEligible: true},
		{Market: MarketKR, Symbol: "000660", Venue: "KRX"},
	}
	for _, capacity := range []int{7, 8} {
		t.Run(strconv.Itoa(capacity), func(t *testing.T) {
			session := &fakeSession{}
			slots := sharedBudget(t, capacity, "fills")
			lane, sink, dir := newLane(t, targets, slots, func() time.Time { return at })
			defer lane.Close()
			if result := lane.Attach(context.Background(), session); result != (AttachResult{Admitted: 4}) {
				t.Fatalf("attach = %+v", result)
			}
			want := []string{"H0STASP0:005930", "H0STCNT0:005930", "H0STASP0:000660", "H0STCNT0:000660"}
			want = append(want, "H0NXASP0:005930")
			waitForNXT(t, func() bool { return lane.Stats().Symbols["H0NXASP0:005930"] != nil })
			if got := session.calls(); !slices.Equal(got, want) {
				t.Fatalf("subscribe = %v, want %v", got, want)
			}
			var wantRemoved []string
			if capacity == 7 {
				wantRemoved = []string{TRKRTrade + ":005930"}
			}
			if got := session.unsubs(); !slices.Equal(got, wantRemoved) {
				t.Fatalf("unsubscribe = %v, want %v", got, wantRemoved)
			}
			raw := "0|H0NXASP0|002|" + nxtBookRecord("005930", "080000") + "^" + nxtBookRecord("000660", "080001")
			lane.Handle(ws.Event{TR: TRNXTBook, Raw: []byte(raw), ReceivedAt: at})
			lane.Handle(ws.Event{TR: TRNXTBook, Raw: []byte(raw), ReceivedAt: nxtAt(8, 50).UTC()})
			lane.Close()
			if err := sink.Close(); err != nil {
				t.Fatal(err)
			}
			lines := readDayFile(t, dir, StreamBook, at.Format(time.DateOnly), MarketKR)
			if len(lines) != 1 {
				t.Fatalf("lines = %+v", lines)
			}
			line := lines[0]
			if line.Kind != "book" || line.Venue != "NXT" || line.Market != "kr" || line.Session != "live" ||
				line.Symbol != "005930" || line.TR != "H0NXASP0" || line.Raw != raw ||
				line.ProviderTime["hour"] != "080000" || !line.ReceivedAt.Equal(at) {
				t.Fatalf("book line = %+v", line)
			}
		})
	}
}

func waitForNXT(t *testing.T, ready func() bool) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for !ready() {
		if time.Now().After(deadline) {
			t.Fatal("NXT subscription did not settle")
		}
		time.Sleep(time.Millisecond)
	}
}

func TestNXTBookWindowReleasesSharedSlot(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		beforeOpen := nxtAt(8, 0).Add(-time.Second)
		now := func() time.Time { return beforeOpen.Add(time.Since(start)) }
		slots := sharedBudget(t, 6, "fills")
		targets := []Target{{Market: MarketKR, Symbol: "005930", Venue: "KRX", NXTEligible: true}}
		lane, _, _ := newLane(t, targets, slots, now)
		defer lane.Close()
		session := &fakeSession{}
		lane.Attach(context.Background(), session)
		synctest.Wait()
		if len(session.calls()) != 2 {
			t.Fatalf("subscriptions before open = %v", session.calls())
		}

		time.Sleep(time.Second)
		synctest.Wait()
		if got := session.calls(); len(got) != 3 || got[2] != "H0NXASP0:005930" {
			t.Fatalf("subscriptions at open = %v", got)
		}

		time.Sleep(50 * time.Minute)
		synctest.Wait()
		if got := session.unsubs(); !slices.Equal(got, []string{"H0NXASP0:005930"}) || len(slots.Held()) != 5 {
			t.Fatalf("at end: unsubscriptions = %v, slots = %v", got, slots.Held())
		}

		time.Sleep(6*time.Hour + 50*time.Minute)
		synctest.Wait()
		if got := session.calls(); len(got) != 4 || got[3] != "H0NXASP0:005930" {
			t.Fatalf("subscriptions at afternoon open = %v", got)
		}
		victim, err := slots.Admit("existing-lane", 0)
		if err != nil || victim != slotID(TRNXTBook, "005930") {
			t.Fatalf("priority-0 admission evicted %q, error = %v", victim, err)
		}
		synctest.Wait()
		if got := session.unsubs(); !slices.Equal(got, []string{"H0NXASP0:005930", "H0NXASP0:005930"}) {
			t.Fatalf("unsubscriptions after demotion = %v", got)
		}
	})
}

type lendingSession struct {
	mu                             sync.Mutex
	t                              *testing.T
	held                           map[string]bool
	fixed, limit                   int
	failSubscribe, failUnsubscribe string
	trace                          []string
	rejectUnheld                   bool
}

func (s *lendingSession) Subscribe(_ context.Context, tr, key string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	id := tr + ":" + key
	s.trace = append(s.trace, "+"+id)
	if id == s.failSubscribe {
		return errors.New("subscribe failed")
	}
	s.held[id] = true
	if got := len(s.held) + s.fixed; got > s.limit {
		s.t.Errorf("wire registrations after subscribing %s = %d, limit %d", id, got, s.limit)
	}
	return nil
}

func (s *lendingSession) Unsubscribe(_ context.Context, tr, key string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	id := tr + ":" + key
	s.trace = append(s.trace, "-"+id)
	if id == s.failUnsubscribe {
		return errors.New("unsubscribe failed")
	}
	delete(s.held, id)
	return nil
}

func (s *lendingSession) UnsubscribeUnheld(ctx context.Context, tr, key string) error {
	s.mu.Lock()
	reject := s.rejectUnheld
	s.mu.Unlock()
	if reject && tr == TRKRTrade {
		return &ws.SubscribeError{TR: tr, RTCD: "1"}
	}
	return s.Unsubscribe(ctx, tr, key)
}

func (s *lendingSession) operations() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.trace)
}

func (s *lendingSession) setFailures(subscribe, unsubscribe string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.failSubscribe, s.failUnsubscribe = subscribe, unsubscribe
}

func (s *lendingSession) check(t *testing.T, slots *ratebudget.Slots, books, trades, nxt int) {
	t.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	counts := make(map[string]int)
	for id := range s.held {
		tr, key, _ := strings.Cut(id, ":")
		counts[tr]++
		if !slices.ContainsFunc(slots.Held(), func(h ratebudget.Held) bool { return h.ID == slotID(tr, key) }) {
			t.Errorf("missing budget slot for %s", id)
		}
	}
	if counts[TRKRBook] != books || counts[TRKRTrade] != trades || counts[TRNXTBook] != nxt {
		t.Errorf("wire holds %d KRX books, %d KRX trades and %d NXT books, want %d, %d and %d",
			counts[TRKRBook], counts[TRKRTrade], counts[TRNXTBook], books, trades, nxt)
	}
	if got := len(slots.Held()); got != len(s.held)+s.fixed {
		t.Errorf("budget holds %d slots, wire holds %d including fixed", got, len(s.held)+s.fixed)
	}
}

func TestNXTSlotLendingWindows(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		beforeOpen := nxtAt(8, 0).Add(-time.Second)
		now := func() time.Time { return beforeOpen.Add(time.Since(start)) }
		slots := sharedBudget(t, 40, "fills")
		targets := lendingTargets(18)
		lane, _, _ := newLane(t, targets, slots, now)
		defer lane.Close()
		session := &lendingSession{t: t, held: make(map[string]bool), fixed: 3, limit: 40}
		lane.Attach(t.Context(), session)
		synctest.Wait()
		session.check(t, slots, 18, 18, 0)
		for _, step := range []struct{ hour, minute, trades, nxt int }{
			{8, 0, 1, 18},
			{8, 50, 18, 0},
			{15, 40, 1, 18},
			{20, 0, 18, 0},
		} {
			before := len(session.operations())
			time.Sleep(nxtAt(step.hour, step.minute).Sub(now()))
			synctest.Wait()
			t.Logf("checking %02d:%02d", step.hour, step.minute)
			session.check(t, slots, 18, step.trades, step.nxt)
			if step.nxt == 0 {
				changes := session.operations()[before:]
				if len(changes) != 35 {
					t.Fatalf("window close made %d wire operations, want 35", len(changes))
				}
				for _, change := range changes[:18] {
					if !strings.HasPrefix(change, "-"+TRNXTBook+":") {
						t.Fatalf("expected all NXT books to be removed first: %v", changes)
					}
				}
				for i, change := range changes[18:] {
					want := "+" + TRKRTrade + ":" + targets[i+1].Symbol
					if change != want {
						t.Errorf("restoration %d = %s, want %s", i, change, want)
					}
				}
			}
		}
	})
}

func lendingTargets(n int) []Target {
	targets := make([]Target, 0, n)
	for i := 1; i <= n; i++ {
		targets = append(targets, Target{Market: MarketKR, Venue: "KRX", Symbol: fmt.Sprintf("%06d", i), NXTEligible: true})
	}
	return targets
}

func TestNXTSlotLendingStartsInsideWindow(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		slots := sharedBudget(t, 40, "fills")
		lane, _, _ := newLane(t, lendingTargets(18), slots, func() time.Time { return nxtAt(8, 20) })
		defer lane.Close()
		session := &lendingSession{t: t, held: make(map[string]bool), fixed: 3, limit: 40}
		lane.Attach(t.Context(), session)
		synctest.Wait()
		session.check(t, slots, 18, 1, 18)
	})
}

func TestNXTSlotLendingPreservesAfternoonTradesForMinuteBars(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		now := func() time.Time { return nxtAt(8, 0).Add(time.Since(start)) }
		slots := sharedBudget(t, 5, "fills")
		lane, _, _ := newLane(t, lendingTargets(1), slots, now)
		lane.cfg.PreserveAfternoonTrades = true
		defer lane.Close()
		session := &lendingSession{t: t, held: make(map[string]bool), fixed: 3, limit: 5}
		lane.Attach(t.Context(), session)
		synctest.Wait()
		session.check(t, slots, 1, 0, 1)
		time.Sleep(50 * time.Minute)
		synctest.Wait()
		time.Sleep(6*time.Hour + 50*time.Minute)
		synctest.Wait()
		session.check(t, slots, 1, 1, 0)
	})
}

func TestNXTSlotLendingRefreshAndRecovery(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		targets := lendingTargets(2)
		slots := sharedBudget(t, 7, "fills")
		if err := slots.AdmitWithoutDemotion("zz-quote", 0); err != nil {
			t.Fatal(err)
		}
		lane, _, _ := newLane(t, targets[:1], slots, func() time.Time { return nxtAt(8, 20) })
		var desiredMu sync.Mutex
		desired := targets[:1]
		lane.cfg.FetchTargets = func(context.Context) ([]Target, error) {
			desiredMu.Lock()
			defer desiredMu.Unlock()
			return desired, nil
		}
		lane.cfg.RefreshInterval = time.Minute
		defer lane.Close()
		session := &lendingSession{t: t, held: make(map[string]bool), fixed: 4, limit: 7}
		lane.Attach(t.Context(), session)
		synctest.Wait()
		session.check(t, slots, 1, 1, 1)

		// Replace the initial target with two new symbols. The first gets
		// a regular pair, the second gets a book, and the first lends.
		desiredMu.Lock()
		desired = lendingTargets(3)[1:]
		desiredMu.Unlock()
		time.Sleep(time.Minute)
		synctest.Wait()
		session.check(t, slots, 2, 0, 1)
		if !slices.Contains(session.operations(), "+"+TRNXTBook+":000002") {
			t.Fatalf("first new target did not lend: %v", session.operations())
		}

		// Force the stale recovery path to encounter a lent trade. Even
		// with a free slot and a rejected cleanup, it must not probe it.
		lane.mu.Lock()
		lane.stale[regKey{TRKRTrade, "000002"}] = true
		lane.mu.Unlock()
		if _, err := slots.Reserve("temporary", 0); err != nil {
			t.Fatal(err)
		}
		synctest.Wait() // NXT was displaced, but the trade is still lent.
		slots.Release("temporary")
		session.mu.Lock()
		session.rejectUnheld = true
		session.mu.Unlock()
		before := len(session.operations())
		if lane.Stats().Symbols[TRKRTrade+":000002"].Stale {
			t.Error("lent trade reported as stale")
		}
		lane.Reconnected()
		synctest.Wait()
		time.Sleep(time.Minute)
		synctest.Wait()
		if slices.Contains(session.operations()[before:], "+"+TRKRTrade+":000002") {
			t.Fatalf("lent trade resubscribed: %v", session.operations()[before:])
		}
		if !slices.ContainsFunc(slots.Held(), func(h ratebudget.Held) bool { return h.ID == "zz-quote" && h.Priority == 0 }) {
			t.Fatal("quote was demoted")
		}
	})
}

func TestNXTSlotLendingRollsBackFailedExchange(t *testing.T) {
	for _, failTradeRemoval := range []bool{true, false} {
		name := "NXT subscribe fails"
		if failTradeRemoval {
			name = "trade unsubscribe fails"
		}
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				slots := sharedBudget(t, 5, "fills")
				lane, _, _ := newLane(t, lendingTargets(1), slots, func() time.Time { return nxtAt(8, 20) })
				defer lane.Close()
				trade, nxt := TRKRTrade+":000001", TRNXTBook+":000001"
				session := &lendingSession{t: t, held: make(map[string]bool), fixed: 3, limit: 5}
				want := []string{"-" + trade}
				if failTradeRemoval {
					session.failUnsubscribe = trade
				} else {
					session.failSubscribe = nxt
					want = append(want, "+"+nxt, "-"+nxt, "+"+trade)
				}
				lane.Attach(t.Context(), session)
				synctest.Wait()
				session.check(t, slots, 1, 1, 0)
				if got := session.operations()[2:]; !slices.Equal(got, want) {
					t.Fatalf("failed exchange operations = %v, want %v", got, want)
				}
				session.setFailures("", "")
				time.Sleep(time.Minute)
				synctest.Wait()
				session.check(t, slots, 1, 0, 1)
			})
		})
	}
}

func TestNXTSlotLendingRefreshDropsLoan(t *testing.T) {
	for _, remove := range []bool{true, false} {
		name := "eligibility lost"
		if remove {
			name = "target removed"
		}
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				targets := lendingTargets(1)
				slots := sharedBudget(t, 5, "fills")
				start := time.Now()
				now := func() time.Time { return nxtAt(8, 20).Add(time.Since(start)) }
				lane, _, _ := newLane(t, targets, slots, now)
				desired := slices.Clone(targets)
				desired[0].NXTEligible = false
				if remove {
					desired[0].Symbol = "000002"
				}
				lane.cfg.FetchTargets = func(context.Context) ([]Target, error) { return desired, nil }
				lane.cfg.RefreshInterval = time.Minute
				defer lane.Close()
				session := &lendingSession{t: t, held: make(map[string]bool), fixed: 3, limit: 5}
				lane.Attach(t.Context(), session)
				synctest.Wait()
				session.check(t, slots, 1, 0, 1)
				before := len(session.operations())
				time.Sleep(time.Minute)
				synctest.Wait()
				session.check(t, slots, len(desired), len(desired), 0)
				if !remove {
					want := []string{"-" + TRNXTBook + ":000001", "+" + TRKRTrade + ":000001"}
					if got := session.operations()[before:]; !slices.Equal(got, want) {
						t.Errorf("eligibility changes = %v, want %v", got, want)
					}
				}
				if remove && slices.Contains(session.operations()[before:], "+"+TRKRTrade+":000001") {
					t.Errorf("removed trade resubscribed: %v", session.operations()[before:])
				}
				time.Sleep(29 * time.Minute)
				synctest.Wait()
				session.check(t, slots, len(desired), len(desired), 0)
				if remove && slices.Contains(session.operations()[before:], "+"+TRKRTrade+":000001") {
					t.Errorf("removed trade resubscribed at window close: %v", session.operations()[before:])
				}
			})
		})
	}
}

func TestNXTSlotLendingRetriesRestorationAfterWindow(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		now := func() time.Time { return nxtAt(8, 49).Add(time.Since(start)) }
		slots := sharedBudget(t, 5, "fills")
		lane, _, _ := newLane(t, lendingTargets(1), slots, now)
		defer lane.Close()
		session := &lendingSession{t: t, held: make(map[string]bool), fixed: 3, limit: 5}
		lane.Attach(t.Context(), session)
		synctest.Wait()
		session.check(t, slots, 1, 0, 1)
		session.setFailures("", TRNXTBook+":000001")
		time.Sleep(time.Minute)
		synctest.Wait()
		session.check(t, slots, 1, 0, 1)
		session.setFailures("", "")
		time.Sleep(time.Minute)
		synctest.Wait()
		session.check(t, slots, 1, 1, 0)
	})
}

func TestNXTSlotLendingRefreshReclaimsForBookOnly(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		targets := lendingTargets(3)
		slots := sharedBudget(t, 7, "fills")
		lane, _, _ := newLane(t, targets[:2], slots, func() time.Time { return nxtAt(8, 20) })
		lane.cfg.FetchTargets = func(context.Context) ([]Target, error) { return targets, nil }
		lane.cfg.RefreshInterval = time.Minute
		defer lane.Close()
		session := &lendingSession{t: t, held: make(map[string]bool), fixed: 3, limit: 7}
		lane.Attach(t.Context(), session)
		synctest.Wait()
		session.check(t, slots, 2, 0, 2)
		before := len(session.operations())
		time.Sleep(time.Minute)
		synctest.Wait()
		session.check(t, slots, 3, 0, 1)
		want := []string{"-" + TRNXTBook + ":000002", "+" + TRKRBook + ":000003"}
		if got := session.operations()[before:]; !slices.Equal(got, want) {
			t.Errorf("refresh operations = %v, want %v", got, want)
		}
	})
}

func TestNXTSlotLendingSurvivesOpeningAuction(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		now := func() time.Time { return nxtAt(8, 0).Add(time.Since(start)) }
		slots := sharedBudget(t, 40, "fills")
		lane, _, _ := newLane(t, lendingTargets(18), slots, now)
		lane.cfg.PreserveAfternoonTrades = true
		defer lane.Close()
		session := &lendingSession{t: t, held: make(map[string]bool), fixed: 3, limit: 40}
		lane.Attach(t.Context(), session)
		synctest.Wait()
		session.check(t, slots, 18, 1, 18)

		time.Sleep(29 * time.Minute)
		synctest.Wait()
		// The opening auction uses priority 0 and holds its slots through
		// 09:00:30. Only the NXT book in the spare slot can be demoted.
		for i := range 4 {
			id := fmt.Sprintf("auction-%d", i)
			if _, err := slots.Admit(id, 0); err == nil {
				synctest.Wait()
				session.mu.Lock()
				session.fixed++
				session.mu.Unlock()
			}
		}
		session.check(t, slots, 18, 1, 17)
		time.Sleep(21 * time.Minute)
		synctest.Wait()
		session.check(t, slots, 18, 18, 0)
		time.Sleep(10*time.Minute + 30*time.Second)
		synctest.Wait()
		session.check(t, slots, 18, 18, 0)
	})
}

type rejectedNXTSession struct {
	lendingSession
	subscribeAttempts, cleanupAttempts int
	acceptFirst                        bool
}

func (s *rejectedNXTSession) Subscribe(ctx context.Context, tr, key string) error {
	if tr == TRNXTBook {
		s.mu.Lock()
		s.subscribeAttempts++
		reject := !s.acceptFirst || s.subscribeAttempts > 1
		s.mu.Unlock()
		if reject {
			return &ws.SubscribeError{TR: tr, RTCD: "1"}
		}
	}
	return s.lendingSession.Subscribe(ctx, tr, key)
}

func (s *rejectedNXTSession) UnsubscribeUnheld(ctx context.Context, tr, key string) error {
	if tr == TRNXTBook {
		s.mu.Lock()
		s.cleanupAttempts++
		s.mu.Unlock()
		return &ws.SubscribeError{TR: tr, RTCD: "1"}
	}
	return s.lendingSession.UnsubscribeUnheld(ctx, tr, key)
}

func (s *rejectedNXTSession) attempts() (subscribe, cleanup int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.subscribeAttempts, s.cleanupAttempts
}

func TestNXTSlotLendingRestoresTradeOnDefiniteRejection(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		now := func() time.Time { return nxtAt(8, 48).Add(time.Since(start)) }
		slots := sharedBudget(t, 5, "fills")
		targets := lendingTargets(1)
		lane, _, _ := newLane(t, targets, slots, now)
		lane.cfg.FetchTargets = func(context.Context) ([]Target, error) { return targets, nil }
		lane.cfg.RefreshInterval = time.Minute
		defer lane.Close()
		session := &rejectedNXTSession{lendingSession: lendingSession{
			t: t, held: make(map[string]bool), fixed: 3, limit: 5,
		}}
		lane.Attach(t.Context(), session)
		synctest.Wait()
		session.check(t, slots, 1, 1, 0)
		if subscribe, cleanup := session.attempts(); subscribe != 1 || cleanup != 0 {
			t.Errorf("definite rejection: %d subscribe attempts, %d cleanup attempts", subscribe, cleanup)
		}

		time.Sleep(time.Minute)
		synctest.Wait()
		lane.Reconnected()
		synctest.Wait()
		session.check(t, slots, 1, 1, 0)
		if subscribe, _ := session.attempts(); subscribe != 1 {
			t.Errorf("NXT retried before the window closed: %d attempts", subscribe)
		}

		time.Sleep(time.Minute)
		synctest.Wait()
		session.check(t, slots, 1, 1, 0)
		time.Sleep(6*time.Hour + 50*time.Minute)
		synctest.Wait()
		session.check(t, slots, 1, 1, 0)
		if subscribe, _ := session.attempts(); subscribe != 2 {
			t.Errorf("NXT attempts after the next window opened = %d, want 2", subscribe)
		}
	})
}

type lostNXTUnsubscribeAckSession struct {
	lendingSession
}

func (s *lostNXTUnsubscribeAckSession) Unsubscribe(ctx context.Context, tr, key string) error {
	err := s.lendingSession.Unsubscribe(ctx, tr, key)
	if tr == TRNXTBook && err == nil {
		s.mu.Lock()
		defer s.mu.Unlock()
		if s.failUnsubscribe == "lose next ACK" {
			s.failUnsubscribe = ""
			return context.DeadlineExceeded
		}
	}
	return err
}

func (s *lostNXTUnsubscribeAckSession) UnsubscribeUnheld(ctx context.Context, tr, key string) error {
	s.mu.Lock()
	held := s.held[tr+":"+key]
	s.mu.Unlock()
	if tr == TRNXTBook && !held {
		return &ws.SubscribeError{TR: tr, RTCD: "1"}
	}
	return s.lendingSession.UnsubscribeUnheld(ctx, tr, key)
}

func TestNXTSlotLendingRecoversLostClosingAck(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		now := func() time.Time { return nxtAt(8, 49).Add(time.Since(start)) }
		slots := sharedBudget(t, 5, "fills")
		lane, _, _ := newLane(t, lendingTargets(1), slots, now)
		defer lane.Close()
		session := &lostNXTUnsubscribeAckSession{lendingSession: lendingSession{
			t: t, held: make(map[string]bool), fixed: 3, limit: 5, failUnsubscribe: "lose next ACK",
		}}
		lane.Attach(t.Context(), session)
		synctest.Wait()
		session.check(t, slots, 1, 0, 1)
		time.Sleep(2 * time.Minute)
		synctest.Wait()
		session.check(t, slots, 1, 1, 0)
	})
}

func TestNXTSlotLendingRestoresTradeOnRejectedReadmission(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		slots := sharedBudget(t, 5, "fills")
		targets := lendingTargets(1)
		lane, _, _ := newLane(t, targets, slots, func() time.Time { return nxtAt(8, 20) })
		lane.cfg.FetchTargets = func(context.Context) ([]Target, error) { return targets, nil }
		lane.cfg.RefreshInterval = time.Minute
		defer lane.Close()
		session := &rejectedNXTSession{acceptFirst: true, lendingSession: lendingSession{
			t: t, held: make(map[string]bool), fixed: 3, limit: 5,
		}}
		lane.Attach(t.Context(), session)
		synctest.Wait()
		session.check(t, slots, 1, 0, 1)

		if victim, err := slots.Reserve("temporary", 0); err != nil || victim != slotID(TRNXTBook, "000001") {
			t.Fatalf("displace NXT book: victim=%s err=%v", victim, err)
		}
		synctest.Wait()
		slots.Release("temporary")
		time.Sleep(time.Minute)
		synctest.Wait()
		session.check(t, slots, 1, 1, 0)
		time.Sleep(time.Minute)
		synctest.Wait()
		session.check(t, slots, 1, 1, 0)
		if subscribe, cleanup := session.attempts(); subscribe != 2 || cleanup != 0 {
			t.Errorf("readmission rejection: %d subscribe attempts, %d cleanup attempts", subscribe, cleanup)
		}
	})
}

func TestNXTSlotLendingRefreshReclaimsSpareSlotFirst(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		targets := lendingTargets(3)
		slots := sharedBudget(t, 8, "fills")
		lane, _, _ := newLane(t, targets[:2], slots, func() time.Time { return nxtAt(8, 20) })
		lane.cfg.FetchTargets = func(context.Context) ([]Target, error) { return targets, nil }
		lane.cfg.RefreshInterval = time.Minute
		defer lane.Close()
		session := &lendingSession{t: t, held: make(map[string]bool), fixed: 3, limit: 8}
		lane.Attach(t.Context(), session)
		synctest.Wait()
		session.check(t, slots, 2, 1, 2)
		before := len(session.operations())

		time.Sleep(time.Minute)
		synctest.Wait()
		session.check(t, slots, 3, 0, 2)
		want := []string{
			"-" + TRNXTBook + ":000001",
			"+" + TRKRBook + ":000003",
			"-" + TRKRTrade + ":000001",
			"+" + TRNXTBook + ":000001",
		}
		if got := session.operations()[before:]; !slices.Equal(got, want) {
			t.Errorf("refresh operations = %v, want %v", got, want)
		}
	})
}
