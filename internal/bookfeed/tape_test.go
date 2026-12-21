package bookfeed

import (
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"

	"github.com/mgh3326/fillwire/internal/book"
)

func TestLastTapeReadsOneProducerInWriteOrder(t *testing.T) {
	base := time.Date(2026, 12, 21, 10, 0, 0, 0, KST)
	type row struct {
		bid            int64
		venue, session string
		source         string
		received       time.Duration
		broken         bool
	}
	tape := func(bid int64, received time.Duration) row {
		return row{bid: bid, venue: "KRX", session: "live", source: "ws", received: received}
	}
	books := func(bid int64, source string) row { return row{bid: bid, source: source, received: time.Hour} }
	nxt := row{bid: 70900, venue: VenueNXT, session: "live", source: "ws"}
	brokenTape := row{venue: "KRX", session: "live", broken: true}
	many := func(first row, n int) []row {
		rows := []row{first}
		for range n {
			rows = append(rows, nxt)
		}
		return rows
	}
	for _, test := range []struct {
		name    string
		rows    []row
		want    int64 // 0: no book
		wantErr bool
	}{
		{name: "empty stream"},
		{name: "last row wins", rows: []row{tape(70900, 0), tape(68900, time.Second)}, want: 68900},
		{name: "host clock stepped back", rows: []row{tape(70900, time.Minute), tape(68900, 0)}, want: 68900},
		{name: "books producer writes later", rows: []row{tape(68900, 0), books(70900, "ws"), books(70800, "rest")}, want: 68900},
		{name: "only the books producer", rows: []row{books(70900, "ws")}},
		{name: "other KIS session", rows: []row{tape(68900, 0), {bid: 70900, venue: "KRX", session: "mock", source: "ws"}}, want: 68900},
		{name: "NXT row", rows: []row{tape(68900, 0), nxt}, want: 68900},
		{name: "past one page of NXT rows", rows: many(tape(68900, 0), 2*tapePage+5), want: 68900},
		{name: "beyond the scan bound", rows: many(tape(68900, 0), tapeScan)},
		{name: "broken last tape row", rows: []row{tape(70900, 0), brokenTape}, wantErr: true},
		{name: "broken row of another producer", rows: []row{tape(68900, 0), {broken: true}}, want: 68900},
	} {
		t.Run(test.name, func(t *testing.T) {
			server := miniredis.RunT(t)
			client := redis.NewClient(&redis.Options{Addr: server.Addr()})
			t.Cleanup(func() { client.Close() })
			for _, e := range test.rows {
				at := base.Add(e.received)
				s := Snapshot{Symbol: "005930", Exchange: at, Received: at, Source: e.source, Venue: e.venue, Session: e.session}
				for i := range 5 {
					s.Bids[i] = book.Level{Price: e.bid - int64(i)*100, Qty: 1}
					s.Asks[i] = book.Level{Price: e.bid + int64(i+1)*100, Qty: 1}
				}
				values := s.Values()
				if e.broken {
					values["bid_price_1"] = "x"
				}
				if err := client.XAdd(t.Context(), &redis.XAddArgs{Stream: "book:kis:005930", Values: values}).Err(); err != nil {
					t.Fatal(err)
				}
			}
			got, ok, err := LastTape(t.Context(), client, "005930", "live")
			if (err != nil) != test.wantErr || ok != (test.want != 0) || got.Bids[0].Price != test.want {
				t.Fatalf("bid %d ok %v err %v, want %d", got.Bids[0].Price, ok, err, test.want)
			}
		})
	}
	if _, _, err := LastTape(t.Context(), nil, "005930", ""); err == nil {
		t.Fatal("a missing session was accepted")
	}
}
