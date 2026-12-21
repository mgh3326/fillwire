package bookfeed

import (
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"

	"github.com/mgh3326/fillwire/internal/book"
)

func TestNewestOrdersBooksAcrossProducers(t *testing.T) {
	base := time.Date(2026, 12, 21, 10, 0, 0, 0, KST)
	type entry struct {
		id                 string
		bid                int64
		exchange, received time.Duration
		venue              string
		broken             bool
	}
	const ms = time.Millisecond
	for _, test := range []struct {
		name    string
		entries []entry
		want    int64 // 0: no book
		wantErr bool
	}{
		{name: "empty stream"},
		{name: "older receipt written last", want: 68900, entries: []entry{
			{id: "100000-0", bid: 68900, exchange: 3000 * ms, received: 3100 * ms},
			{id: "100050-0", bid: 70900, exchange: 2000 * ms, received: 2100 * ms}}},
		{name: "repeated delayed writes", want: 68900, entries: []entry{
			{id: "100000-0", bid: 68900, exchange: 3000 * ms, received: 3100 * ms},
			{id: "100050-0", bid: 70900, exchange: 1000 * ms, received: 1100 * ms},
			{id: "104000-0", bid: 70800, exchange: 2000 * ms, received: 2100 * ms}}},
		{name: "same exchange second, later receipt first", want: 68900, entries: []entry{
			{id: "100000-0", bid: 68900, exchange: 3000 * ms, received: 3900 * ms},
			{id: "100050-0", bid: 70900, exchange: 3000 * ms, received: 3100 * ms}}},
		{name: "stale REST answer received later", want: 68900, entries: []entry{
			{id: "100000-0", bid: 68900, exchange: 3000 * ms, received: 3100 * ms},
			{id: "100500-0", bid: 70900, exchange: 0, received: 3500 * ms}}},
		{name: "in order", want: 70900, entries: []entry{
			{id: "100000-0", bid: 68900, exchange: 3000 * ms, received: 3100 * ms},
			{id: "101000-0", bid: 70900, exchange: 4000 * ms, received: 4100 * ms}}},
		{name: "NXT book is skipped", want: 68900, entries: []entry{
			{id: "100000-0", bid: 68900, exchange: 3000 * ms, received: 3100 * ms},
			{id: "100050-0", bid: 70900, exchange: 4000 * ms, received: 4100 * ms, venue: VenueNXT}}},
		{name: "broken entry beside a book", want: 68900, entries: []entry{
			{id: "100000-0", bid: 68900, exchange: 3000 * ms, received: 3100 * ms},
			{id: "100050-0", broken: true}}},
		{name: "only a broken entry", wantErr: true, entries: []entry{{id: "100000-0", broken: true}}},
		{name: "window edge is read", want: 68900, entries: []entry{
			{id: "100000-0", bid: 68900, exchange: 3000 * ms, received: 3100 * ms},
			{id: "105000-0", bid: 70900, exchange: 2000 * ms, received: 2100 * ms}}},
		{name: "written before the window", want: 70900, entries: []entry{
			{id: "99999-0", bid: 68900, exchange: 3000 * ms, received: 3100 * ms},
			{id: "105000-0", bid: 70900, exchange: 2000 * ms, received: 2100 * ms}}},
	} {
		t.Run(test.name, func(t *testing.T) {
			server := miniredis.RunT(t)
			client := redis.NewClient(&redis.Options{Addr: server.Addr()})
			t.Cleanup(func() { client.Close() })
			for _, e := range test.entries {
				s := Snapshot{Symbol: "005930", Exchange: base.Add(e.exchange), Received: base.Add(e.received), Source: "ws", Venue: e.venue}
				for i := range 5 {
					s.Bids[i] = book.Level{Price: e.bid - int64(i)*100, Qty: 1}
					s.Asks[i] = book.Level{Price: e.bid + int64(i+1)*100, Qty: 1}
				}
				values := s.Values()
				if e.broken {
					values = map[string]any{"symbol": "005930"}
				}
				if err := client.XAdd(t.Context(), &redis.XAddArgs{Stream: "book:kis:005930", ID: e.id, Values: values}).Err(); err != nil {
					t.Fatal(err)
				}
			}
			got, ok, err := Newest(t.Context(), client, "005930", 5*time.Second)
			if (err != nil) != test.wantErr || ok != (test.want != 0) || got.Bids[0].Price != test.want {
				t.Fatalf("bid %d ok %v err %v, want %d", got.Bids[0].Price, ok, err, test.want)
			}
		})
	}
}
