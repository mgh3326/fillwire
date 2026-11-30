package kistape

import (
	"context"
	"errors"
	"slices"
	"strconv"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/mgh3326/fillwire/internal/book"
	"github.com/mgh3326/fillwire/internal/gokis/kis/ws"
	"github.com/mgh3326/fillwire/internal/kst"
)

func nxtAt(hour, minute int) time.Time {
	return time.Date(2026, 11, 30, hour, minute, 0, 0, kst.Zone)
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
			if capacity == 7 {
				waitForNXT(t, func() bool { return lane.Stats().Refused == 1 })
				if got := session.calls(); !slices.Equal(got, want) || len(session.unsubs()) != 0 {
					t.Fatalf("subscribe = %v, unsubscribe = %v", got, session.unsubs())
				}
				return
			}
			want = append(want, "H0NXASP0:005930")
			waitForNXT(t, func() bool { return lane.Stats().Symbols["H0NXASP0:005930"] != nil })
			if got := session.calls(); !slices.Equal(got, want) {
				t.Fatalf("subscribe = %v, want %v", got, want)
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
