package krminutews

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/mgh3326/fillwire/internal/krcandles"
	"github.com/mgh3326/fillwire/internal/marketminute"
)

// fixtureLine is the kis-trade recording shape (received_at, tr, raw) plus a
// reconnect marker. testdata/trades.jsonl is constructed in that shape from
// the H0STCNT0 field layout; it is not a live capture.
type fixtureLine struct {
	ReceivedAt time.Time `json:"received_at"`
	TR         string    `json:"tr"`
	Raw        string    `json:"raw"`
	Reconnect  bool      `json:"reconnect"`
}

type captureWriter struct {
	mu      sync.Mutex
	reads   []krcandles.Read
	batches []string
	err     error
}

func (c *captureWriter) WriteRead(_ context.Context, read krcandles.Read, batch string) (krcandles.Result, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.err != nil {
		return krcandles.Result{}, c.err
	}
	if err := krcandles.ValidateRead(read.Bars); err != nil {
		return krcandles.Result{}, err
	}
	c.reads = append(c.reads, read)
	c.batches = append(c.batches, batch)
	return krcandles.Result{Inserted: len(read.Bars)}, nil
}

func testCalendar(t *testing.T) *marketminute.Calendar {
	t.Helper()
	calendar, err := marketminute.LoadCalendar([]byte(`{"kr_closed":["2026-12-25"]}`))
	if err != nil {
		t.Fatal(err)
	}
	return calendar
}

func replay(t *testing.T, a *Aggregator, path string) {
	t.Helper()
	file, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	scanner := bufio.NewScanner(file)
	scanner.Buffer(make([]byte, 1<<20), 1<<20)
	for scanner.Scan() {
		var line fixtureLine
		if err := json.Unmarshal(scanner.Bytes(), &line); err != nil {
			t.Fatal(err)
		}
		if line.Reconnect {
			a.Reconnected()
			continue
		}
		a.Handle(line.TR, []byte(line.Raw), line.ReceivedAt)
	}
}

func describe(bar marketminute.Bar) string {
	value := "null"
	if bar.Value != nil {
		value = *bar.Value
	}
	return fmt.Sprintf("%s %s %s %s O%s H%s L%s C%s V%s val=%s",
		bar.Symbol, bar.Venue, bar.SessionSegment, bar.TimeUTC.Format("15:04Z"),
		bar.Open, bar.High, bar.Low, bar.Close, bar.Volume, value)
}

// drain runs Run with an instant clock until the queue is empty.
func drain(t *testing.T, a *Aggregator) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- a.Run(ctx) }()
	deadline := time.Now().Add(5 * time.Second)
	for len(a.queue) > 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	time.Sleep(20 * time.Millisecond)
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

func TestReplayEmitsOnlyProvenBars(t *testing.T) {
	writer := &captureWriter{}
	a, err := New(Config{Calendar: testCalendar(t), Writer: writer, Clock: func() time.Time { return time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC) }})
	if err != nil {
		t.Fatal(err)
	}
	replay(t, a, "testdata/trades.jsonl")
	drain(t, a)
	var got []string
	for _, read := range writer.reads {
		if len(read.Bars) != 1 || read.Revise {
			t.Fatalf("read %+v: want one bar, no auction revision", read)
		}
		got = append(got, describe(read.Bars[0]))
	}
	want := []string{
		"000660 KRX KRX_REGULAR 00:01Z O50000 H50100 L50000 C50100 V3 val=649200",
		"005930 KRX KRX_REGULAR 00:01Z O101 H102 L99 C99 V20 val=2015",
		"000660 KRX KRX_REGULAR 00:02Z O50200 H50200 L50200 C50200 V1 val=50200",
		"005930 KRX KRX_REGULAR 00:05Z O103 H104 L103 C104 V3 val=null",
		"005930 KRX KRX_REGULAR 00:06Z O104 H104 L104 C104 V1 val=null",
		"005930 KRX KRX_REGULAR 00:07Z O104 H104 L104 C104 V1 val=104",
	}
	if strings.Join(got, "\n") != strings.Join(want, "\n") {
		t.Fatalf("bars\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
	stats := a.Stats()
	// unproven: 005930 09:00 (no predecessor), 09:02 (missed print), 09:03
	// (reconnect), 09:04 (no predecessor after it); 000660 09:00 (no
	// predecessor) and 09:03 (open at the reconnect).
	if stats.Emitted != 6 || stats.Unproven != 6 || stats.OutsideWindow != 1 || stats.ChainResets != 1 || stats.Result.Inserted != 6 {
		t.Fatalf("stats %+v", stats)
	}
	for _, batch := range writer.batches {
		if !strings.HasPrefix(batch, "fillwire-ws-kr-") || batch != writer.batches[0] {
			t.Fatalf("batches %v", writer.batches)
		}
	}
}

func TestHolidayAndNonTradeFramesEmitNothing(t *testing.T) {
	writer := &captureWriter{}
	a, _ := New(Config{Calendar: testCalendar(t), Writer: writer})
	received := time.Date(2026, 12, 25, 0, 2, 0, 0, time.UTC) // 09:02 KST on a closed day
	frame := func(hms string, qty, acml int64) []byte {
		fields := make([]string, 46)
		for i := range fields {
			fields[i] = "0"
		}
		fields[0], fields[1], fields[2], fields[12], fields[13], fields[14], fields[21] = "005930", hms, "100", fmt.Sprint(qty), fmt.Sprint(acml), "1000", "1"
		return []byte("0|H0STCNT0|001|" + strings.Join(fields, "^"))
	}
	a.Handle("H0STCNT0", frame("090000", 1, 1), received.Add(-2*time.Minute))
	a.Handle("H0STCNT0", frame("090101", 1, 2), received.Add(-59*time.Second))
	a.Handle("H0STCNT0", frame("090201", 1, 3), received)
	a.Handle("H0STASP0", []byte("0|H0STASP0|001|x"), received)
	a.Handle("H0STCNT0", []byte("garbage"), received)
	if stats := a.Stats(); stats.Emitted != 0 || stats.OutsideWindow != 1 {
		t.Fatalf("stats %+v", stats)
	}
}

func TestMisstampedTradeDropsTheChain(t *testing.T) {
	writer := &captureWriter{}
	a, _ := New(Config{Calendar: testCalendar(t), Writer: writer})
	frame := func(hms string, qty, acml int64) []byte {
		fields := make([]string, 46)
		for i := range fields {
			fields[i] = "0"
		}
		fields[0], fields[1], fields[2], fields[12], fields[13], fields[21] = "005930", hms, "100", fmt.Sprint(qty), fmt.Sprint(acml), "1"
		return []byte("0|H0STCNT0|001|" + strings.Join(fields, "^"))
	}
	base := time.Date(2026, 11, 30, 1, 0, 0, 0, time.UTC) // 10:00 KST
	a.Handle("H0STCNT0", frame("095930", 1, 1), base.Add(-30*time.Second))
	a.Handle("H0STCNT0", frame("100010", 1, 2), base.Add(10*time.Second))
	// a 09:30 print received at 10:00:20 is far in the past: chain reset
	a.Handle("H0STCNT0", frame("093000", 1, 3), base.Add(20*time.Second))
	a.Handle("H0STCNT0", frame("100110", 1, 4), base.Add(70*time.Second))
	if stats := a.Stats(); stats.Emitted != 0 || stats.ChainResets != 1 {
		t.Fatalf("stats %+v", stats)
	}
}

// Run holds a bar until start + 1 min + 10 s and counts a failed write
// without stopping.
func TestRunWaitsForCloseGraceAndSurvivesWriteErrors(t *testing.T) {
	writer := &captureWriter{err: errors.New("db down")}
	now := time.Date(2026, 11, 30, 0, 2, 0, 0, time.UTC)
	var mu sync.Mutex
	var slept []time.Duration
	a, _ := New(Config{
		Calendar: testCalendar(t), Writer: writer,
		Clock: func() time.Time { mu.Lock(); defer mu.Unlock(); return now },
		Sleep: func(_ context.Context, d time.Duration) error {
			mu.Lock()
			slept = append(slept, d)
			now = now.Add(d)
			mu.Unlock()
			return nil
		},
	})
	bar := marketminute.Bar{TimeUTC: time.Date(2026, 11, 30, 0, 1, 0, 0, time.UTC)}
	a.queue <- pendingBar{bar: bar, readyAt: bar.TimeUTC.Add(closeGrace)}
	drain(t, a)
	mu.Lock()
	defer mu.Unlock()
	if len(slept) != 1 || slept[0] != 10*time.Second {
		t.Fatalf("slept %v, want 10s", slept)
	}
	if stats := a.Stats(); stats.WriteErrors != 1 || stats.LastWriteError != krcandles.ClassWriteFailed {
		t.Fatalf("stats %+v", stats)
	}
}

func TestSymbolsFilter(t *testing.T) {
	writer := &captureWriter{}
	a, _ := New(Config{Calendar: testCalendar(t), Writer: writer, Symbols: map[string]bool{"000660": true}, Clock: func() time.Time { return time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC) }})
	replay(t, a, "testdata/trades.jsonl")
	drain(t, a)
	for _, read := range writer.reads {
		if read.Bars[0].Symbol != "000660" {
			t.Fatalf("bar for an unlisted symbol: %+v", read.Bars[0])
		}
	}
	if len(writer.reads) != 2 {
		t.Fatalf("%d reads, want 2", len(writer.reads))
	}
}

func TestFullQueueDropsAndCounts(t *testing.T) {
	a, _ := New(Config{Calendar: testCalendar(t), Writer: &captureWriter{}, Buffer: 1})
	replay(t, a, "testdata/trades.jsonl")
	if stats := a.Stats(); stats.Emitted != 1 || stats.QueueDropped != 5 {
		t.Fatalf("stats %+v", stats)
	}
}

// A bar whose own trades all chain is still dropped when the next minute's
// first trade does not chain from its last one: a print at the end of the
// minute may have been missed.
func TestBarNeedsAChainedSuccessor(t *testing.T) {
	writer := &captureWriter{}
	a, _ := New(Config{Calendar: testCalendar(t), Writer: writer})
	frame := func(hms string, qty, acml int64) []byte {
		fields := make([]string, 46)
		for i := range fields {
			fields[i] = "0"
		}
		fields[0], fields[1], fields[2], fields[12], fields[13], fields[14], fields[21] = "005930", hms, "100", fmt.Sprint(qty), fmt.Sprint(acml), "1000", "1"
		return []byte("0|H0STCNT0|001|" + strings.Join(fields, "^"))
	}
	at := func(hms string) time.Time {
		parsed, _ := time.Parse("150405", hms)
		return time.Date(2026, 11, 30, parsed.Hour()-9, parsed.Minute(), parsed.Second(), 0, time.UTC)
	}
	a.Handle("H0STCNT0", frame("100000", 1, 10), at("100000"))
	a.Handle("H0STCNT0", frame("100105", 1, 11), at("100105"))
	a.Handle("H0STCNT0", frame("100150", 1, 12), at("100150"))
	// 10:02 print skips ACML_VOL 13: the 10:01 bar is not proven complete.
	a.Handle("H0STCNT0", frame("100210", 1, 14), at("100210"))
	if stats := a.Stats(); stats.Emitted != 0 || stats.Unproven != 2 {
		t.Fatalf("stats %+v", stats)
	}
}
