package krsrc

import (
	"context"
	"testing"
	"time"

	"github.com/mgh3326/fillwire/internal/chartapi"
	"github.com/mgh3326/fillwire/internal/dailycandle"
)

type dailyReplay struct {
	bars  []dailycandle.Bar
	calls int
	ns    []int
	venue string
}

func (d *dailyReplay) KRDaily(_ context.Context, target dailycandle.Target, n int, _ time.Time) ([]dailycandle.Bar, error) {
	d.calls++
	d.ns = append(d.ns, n)
	d.venue = target.Partition
	return d.bars, nil
}

func dayBar(date, close string) dailycandle.Bar {
	return dailycandle.Bar{Market: dailycandle.MarketKR, Symbol: "005930", Partition: "KRX", Date: date,
		Open: "70000", High: "71000", Low: "69000", Close: close, Volume: "1000", Value: "70500000", Source: dailycandle.SourceKIS}
}

func TestDailyReadThroughSettledBarsOnly(t *testing.T) {
	clk := &clock{at: clockAfter} // Monday 2026-11-30 09:20 KST
	cal := newCalendar(t, `{}`)
	reader := &dailyReplay{bars: []dailycandle.Bar{dayBar("2026-11-26", "70500"), dayBar("2026-11-27", "70600"), dayBar("2026-11-30", "70700")}}
	db := &memDB{}
	client := &Client{Calendar: cal, Daily: reader, Now: clk.Now}
	registry, err := chartapi.NewRegistry(client.Adapters()...)
	if err != nil {
		t.Fatal(err)
	}
	svc, err := chartapi.New(chartapi.Config{Registry: registry, Store: db, Writer: db, Now: clk.Now})
	if err != nil {
		t.Fatal(err)
	}
	q := chartapi.Query{Market: "kr", Venue: "KRX", Symbol: "005930", Interval: chartapi.Interval1d, From: time.Date(2026, 11, 26, 0, 0, 0, 0, time.UTC)}
	resp, err := svc.Bars(context.Background(), q)
	if err != nil {
		t.Fatal(err)
	}
	// Thu, Fri and today (Mon): today's bar is the KST day still trading.
	if len(resp.Bars) != 3 || resp.Bars[0].Status != chartapi.StatusConfirmed || resp.Bars[2].Status != chartapi.StatusForming {
		t.Fatalf("daily response %+v", resp.Bars)
	}
	if len(reader.ns) != 1 || reader.ns[0] != 3 || reader.venue != "KRX" {
		t.Fatalf("KRDaily asked for n=%v partition=%q, want the 3 trading days on KRX", reader.ns, reader.venue)
	}
	if len(db.written) != 2 {
		t.Fatalf("wrote %d daily bars, want the two settled ones", len(db.written))
	}
	// Today's forming bar is not stored, so a second read asks again for that
	// one day only; the two settled days come from the store.
	if _, err := svc.Bars(context.Background(), q); err != nil {
		t.Fatal(err)
	}
	if len(reader.ns) != 2 || reader.ns[1] != 1 || len(db.written) != 2 {
		t.Fatalf("second read: KRDaily n values %v, written %d", reader.ns, len(db.written))
	}
}

func TestDailyScheduleSkipsClosedDays(t *testing.T) {
	cal := newCalendar(t, `{"kr_closed":["2026-12-01"]}`)
	slots, ok := DaySchedule{Calendar: cal}.Slots(chartapi.Range{
		From:  time.Date(2026, 11, 27, 0, 0, 0, 0, time.UTC),
		Until: time.Date(2026, 12, 4, 0, 0, 0, 0, time.UTC)}, 100)
	if !ok || len(slots) != 4 { // Fri 27, Mon 30, Wed 2, Thu 3
		t.Fatalf("slots %v", slots)
	}
}
