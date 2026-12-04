package stratruncmd

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/mgh3326/fillwire/internal/book"
	"github.com/mgh3326/fillwire/internal/bookfeed"
	"github.com/mgh3326/fillwire/internal/gokis/kis/ws"
	"github.com/mgh3326/fillwire/internal/kistape"
	"github.com/mgh3326/fillwire/internal/ratebudget"
	"github.com/mgh3326/fillwire/internal/recording"
	"github.com/redis/go-redis/v9"
)

// productionNXTFrame is a production H0NXASP0 frame (pi, received
// 2026-11-30T23:00:01.335Z), the same one internal/kistape parses.
const productionNXTFrame = "0|H0NXASP0|001|000660^080001^0^1259000^1260000^1262000^1263000^1264000^1265000^1266000^1268000^1269000^1270000^1250000^1249000^1248000^1247000^1246000^1245000^1244000^1243000^1241000^1240000^80^23^70^12^37^122^25^1^64^5^348^136^1^1^412^451^1000^105^296^153^439^2903^0^0^0^0^0^-1237000^5^-100.00^1075^-41^616^0^0^^0^0^0"

type tapeSession struct{}

func (tapeSession) Subscribe(context.Context, string, string) error         { return nil }
func (tapeSession) Unsubscribe(context.Context, string, string) error       { return nil }
func (tapeSession) UnsubscribeUnheld(context.Context, string, string) error { return nil }

// recordedKRXFrame is the first H0STASP0 frame of the book recorder's evidence
// fixture.
func recordedKRXFrame(t *testing.T) []byte {
	t.Helper()
	f, err := os.Open("../book/testdata/scenario.evidence.jsonl")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	scan := bufio.NewScanner(f)
	for scan.Scan() {
		var row struct{ TR, Raw string }
		if err := json.Unmarshal(scan.Bytes(), &row); err != nil {
			t.Fatal(err)
		}
		if row.TR == book.TRBook {
			return []byte(row.Raw)
		}
	}
	t.Fatal("no recorded H0STASP0 frame")
	return nil
}

// TestKISTapeBooksReadBackByStratrun mirrors recorded frames through the tape
// lane and reads them with the reader `stratrun -redis` uses.
func TestKISTapeBooksReadBackByStratrun(t *testing.T) {
	mini := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: mini.Addr()})
	defer client.Close()
	sink, err := recording.NewSink(t.TempDir(), kistape.StreamBook, kistape.StreamTrade)
	if err != nil {
		t.Fatal(err)
	}
	defer sink.Close()
	slots, err := ratebudget.NewSlots(10)
	if err != nil {
		t.Fatal(err)
	}
	krxReceived := time.Date(2026, 11, 2, 0, 0, 0, 250_000_000, time.UTC)
	nxtReceived := time.Date(2026, 11, 30, 23, 0, 1, 335_000_000, time.UTC)
	lane, err := kistape.New(kistape.Config{
		Targets: []kistape.Target{
			{Market: kistape.MarketKR, Symbol: "005930", Venue: "KRX"},
			{Market: kistape.MarketKR, Symbol: "000660", Venue: "KRX", NXTEligible: true},
		},
		Slots: slots, Session: "live", Sink: sink, Redis: client,
		Now: func() time.Time { return nxtReceived },
	})
	if err != nil {
		t.Fatal(err)
	}
	defer lane.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	lane.Attach(ctx, tapeSession{})
	// The NXT registration is added off the Attach goroutine.
	for lane.Stats().Symbols[book.TRNXTBook+":000660"] == nil {
		if ctx.Err() != nil {
			t.Fatal("NXT book was not subscribed")
		}
		time.Sleep(5 * time.Millisecond)
	}

	cases := []struct {
		tr, symbol, venue  string
		raw                []byte
		received, exchange time.Time
		bid, ask           string
		bidQty, askQty     int64
	}{
		{book.TRBook, "005930", "KRX", recordedKRXFrame(t), krxReceived,
			time.Date(2026, 11, 2, 0, 0, 0, 0, time.UTC), "71000", "71100", 20, 10},
		{book.TRNXTBook, "000660", "NXT", []byte(productionNXTFrame), nxtReceived,
			time.Date(2026, 11, 30, 23, 0, 1, 0, time.UTC), "1250000", "1259000", 348, 80},
	}
	for _, c := range cases {
		lane.Handle(ws.Event{TR: c.tr, Raw: c.raw, ReceivedAt: c.received})
	}
	for _, c := range cases {
		key := "book:kis:" + c.symbol
		var cursors sync.Map
		cursors.Store(key, "0-0")
		var got feedEvent
		read := errors.New("read one book")
		err := readRedisStreamsFrom(ctx, "redis://"+mini.Addr(), []string{key}, &cursors, func(event feedEvent) error {
			got = event
			return read
		})
		if !errors.Is(err, read) || got.redisError != nil || got.book == nil {
			t.Fatalf("%s: read %+v: %v", c.venue, got, err)
		}
		want := Book{Instrument: Instrument{"kr", c.venue, c.symbol}, At: c.exchange, Bid: c.bid, Ask: c.ask}
		if *got.book != want || !got.bookReceived.Equal(c.received) || got.bookEmpty ||
			got.bookBidDepth != c.bidQty || got.bookAskDepth != c.askQty {
			t.Errorf("%s: book %+v received %v depth %d/%d, want %+v %v %d/%d", c.venue,
				*got.book, got.bookReceived, got.bookBidDepth, got.bookAskDepth, want, c.received, c.bidQty, c.askQty)
		}

		rows, err := client.XRange(ctx, key, "-", "+").Result()
		if err != nil || len(rows) != 1 {
			t.Fatalf("%s: entries %v: %v", c.venue, rows, err)
		}
		snapshot, err := bookfeed.Decode(rows[0].Values)
		if err != nil {
			t.Fatal(err)
		}
		parse := book.ParseFrame
		if c.tr == book.TRNXTBook {
			parse = book.ParseNXTFrame
		}
		frame, err := parse(c.raw)
		if err != nil {
			t.Fatal(err)
		}
		if snapshot.Venue != c.venue || snapshot.Session != "live" || snapshot.Source != "ws" ||
			!snapshot.Exchange.Equal(c.exchange) || !snapshot.Received.Equal(c.received) ||
			snapshot.Bids != [5]book.Level(frame.Books[0].Bids[:5]) || snapshot.Asks != [5]book.Level(frame.Books[0].Asks[:5]) {
			t.Errorf("%s: stored snapshot %+v", c.venue, snapshot)
		}

		// A KRX plan quote gate takes the KRX book and never the NXT one.
		plan := levelPlan{Instrument: Instrument{"kr", "KRX", c.symbol}, Session: "krx_regular"}
		at := *got.book
		at.At = time.Date(2026, 12, 1, 1, 0, 0, 0, time.UTC) // inside krx_regular
		if usable := quoteUsable(plan, &at, at.At, time.Second); usable != (c.venue == "KRX") {
			t.Errorf("%s: usable for a KRX plan = %v", c.venue, usable)
		}
	}
}
