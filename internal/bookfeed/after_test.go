package bookfeed

import (
	"testing"
	"time"

	"github.com/mgh3326/fillwire/internal/testutil"
)

func TestAfterReadsEveryBookOnceInOrder(t *testing.T) {
	_, client := testutil.Redis(t)
	at := time.Date(2026, 12, 21, 10, 0, 0, 0, KST)
	publish := func(bid int64, venue string) {
		s := Snapshot{Symbol: "005930", Exchange: at, Received: at, Source: "ws", Venue: venue}
		for i := range int64(5) {
			s.Bids[i].Price, s.Bids[i].Qty = bid-100*i, 10
			s.Asks[i].Price, s.Asks[i].Qty = bid+100*(i+1), 10
		}
		if err := Publish(t.Context(), client, s); err != nil {
			t.Fatal(err)
		}
	}
	if books, next, more, err := After(t.Context(), client, "005930", "0-0", 2); err != nil || len(books) != 0 || next != "0-0" || more {
		t.Fatalf("empty stream: %v %s %t %v", books, next, more, err)
	}
	publish(70000, "KRX")
	publish(69000, "KRX")
	publish(60000, VenueNXT)
	publish(70100, "KRX")
	var bids []int64
	id, more := "0-0", true
	for more {
		books, next, again, err := After(t.Context(), client, "005930", id, 2)
		if err != nil {
			t.Fatal(err)
		}
		for _, book := range books {
			bids = append(bids, book.Bids[0].Price)
		}
		id, more = next, again
	}
	if len(bids) != 3 || bids[0] != 70000 || bids[1] != 69000 || bids[2] != 70100 {
		t.Fatalf("bids %v", bids)
	}
}

func TestBeforeIgnoresTheRedisClock(t *testing.T) {
	server, client := testutil.Redis(t)
	fill := time.Date(2026, 12, 21, 10, 0, 0, 0, KST)
	server.SetTime(fill.Add(-time.Hour)) // ids run an hour behind the books
	for second := -700; second <= 2; second++ {
		at := fill.Add(time.Duration(second) * time.Second)
		s := Snapshot{Symbol: "005930", Exchange: at, Received: at, Source: "ws"}
		for i := range int64(5) {
			s.Bids[i].Price, s.Bids[i].Qty = 70000-100*i, 10
			s.Asks[i].Price, s.Asks[i].Qty = 70100+100*i, 10
		}
		if err := Publish(t.Context(), client, s); err != nil {
			t.Fatal(err)
		}
	}
	for since, want := range map[time.Time]int{fill: 8, fill.Add(-600 * time.Second): 608, fill.Add(-2 * time.Hour): 703} {
		id, err := Before(t.Context(), client, "005930", since, 5*time.Second)
		if err != nil {
			t.Fatal(err)
		}
		books, _, _, err := After(t.Context(), client, "005930", id, 1000)
		if err != nil || len(books) != want {
			t.Fatalf("since %s: %d books, want %d (%v)", since, len(books), want, err)
		}
	}
}
