package chartstore

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/mgh3326/fillwire/internal/chartapi"
)

func TestShadowRoundTrip(t *testing.T) {
	path := filepath.Join(t.TempDir(), "shadow.jsonl")
	recorded := time.Date(2026, 11, 30, 3, 0, 0, 0, time.UTC)
	w, err := OpenShadow(path, func() time.Time { return recorded })
	if err != nil {
		t.Fatal(err)
	}
	b := closedBar(t0, "81769000.00000000")
	b.Value = "28197340.53279000"
	if n, err := w.Write(context.Background(), minuteSeries, []chartapi.Bar{b, closedBar(t0.Add(time.Minute), "2")}); err != nil || n != 0 {
		t.Fatalf("shadow write: %d, %v; shadow inserts nothing", n, err)
	}
	// The same bar filled again keeps its first receipt.
	again := b
	again.FirstReceivedAt = b.FirstReceivedAt.Add(time.Hour)
	if _, err := w.Write(context.Background(), minuteSeries, []chartapi.Bar{again}); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	first, _, _ := bytes.Cut(raw, []byte("\n"))
	want := `{"market":"crypto","venue":"upbit","symbol":"KRW-BTC","interval":"1m","time":"2026-11-30T02:00:00Z","open":"81769000.00000000","high":"81769000.00000000","low":"81769000.00000000","close":"81769000.00000000","volume":"2","value":"28197340.53279000","source":"upbit_rest_recovery_1m","first_received_at":"2026-11-30T02:01:03Z","recorded_at":"2026-11-30T03:00:00Z"}`
	if string(first) != want {
		t.Fatalf("line 1:\n%s\nwant\n%s", first, want)
	}
	rows, err := ReadShadow(bytes.NewReader(raw))
	if err != nil || len(rows) != 3 {
		t.Fatalf("rows %d, %v", len(rows), err)
	}
	grouped, err := GroupShadow(rows)
	if err != nil {
		t.Fatal(err)
	}
	bars := grouped[minuteSeries].Bars
	if len(bars) != 2 || !bars[0].FirstReceivedAt.Equal(b.FirstReceivedAt) || bars[1].Value != "" {
		t.Fatalf("grouped = %+v", bars)
	}
}

func attempted(ts ...time.Time) map[int64]time.Time {
	out := make(map[int64]time.Time, len(ts))
	for _, t := range ts {
		out[t.UnixNano()] = t
	}
	return out
}

func TestCompareAgainstPythonRows(t *testing.T) {
	at := func(i int) time.Time { return t0.Add(time.Duration(i) * time.Minute) }
	shadow := []chartapi.Bar{
		closedBar(at(0), "100.00000000"), // equal to "100" numerically
		closedBar(at(1), "101"),          // close differs
		closedBar(at(2), "102"),          // reference gap
		closedBar(at(4), "104"),
	}
	ref := func(i int, v string) chartapi.Bar {
		b := closedBar(at(i), v)
		b.Source = "upbit_rest_1m"
		b.FirstReceivedAt = at(i).Add(90 * time.Second)
		return b
	}
	differs := ref(1, "101")
	differs.Close = "101.5"
	other := closedBar(at(4), "104")
	other.Source = "upbit_ws_1m" // not the Python writer's row
	stored := []chartapi.Bar{ref(0, "100"), differs, ref(3, "103"), other}
	// The fills attempted 0..4: minute 3 came back as no trade, yet Python
	// stored a bar there.
	g := &ShadowSeries{Bars: shadow, Attempted: attempted(at(0), at(1), at(2), at(3), at(4))}

	r := Compare(minuteSeries, g, stored, time.Minute)
	if r.Matched != 1 || r.MismatchCount != 1 || r.Mismatches[0].Fields[0] != "close" || len(r.Mismatches[0].Fields) != 1 {
		t.Fatalf("matches: %+v", r)
	}
	if r.ShadowOnlyCount != 2 || r.ShadowOnly[0] != "2026-11-30T02:02:00Z" || r.ShadowOnly[1] != "2026-11-30T02:04:00Z" {
		t.Fatalf("shadow-only: %+v", r.ShadowOnly)
	}
	if r.ReferenceOnlyCount != 1 || r.ReferenceOnly[0] != "2026-11-30T02:03:00Z" {
		t.Fatalf("reference-only: %+v", r.ReferenceOnly)
	}
	if r.ReferenceRows != 3 || r.OtherSourceRows != 1 || r.AttemptedSlots != 5 || r.OK() {
		t.Fatalf("counts: %+v", r)
	}
	// Shadow receipt is 63s after open (3s after close); reference 90s (30s).
	if r.ShadowLatency.N != 2 || r.ShadowLatency.Max != 3 || r.ReferenceLatency.P50 != 30 {
		t.Fatalf("latency: %+v %+v", r.ShadowLatency, r.ReferenceLatency)
	}

	clean := Compare(minuteSeries, &ShadowSeries{Bars: shadow[:1], Attempted: attempted(at(0))}, stored[:1], time.Minute)
	if !clean.OK() || clean.Until != "2026-11-30T02:01:00Z" {
		t.Fatalf("clean: %+v", clean)
	}
}

// DB-backed shadow mode fills only missing slots. A Python bar that was
// already stored between two filled gaps was never the shadow run's to
// record, so it is not a shadow gap once Python fills the gaps identically.
func TestCompareIgnoresReferenceRowsTheShadowRunDidNotAttempt(t *testing.T) {
	at := func(i int) time.Time { return t0.Add(time.Duration(i) * time.Minute) }
	ref := func(i int) chartapi.Bar {
		b := closedBar(at(i), "1")
		b.Source = "upbit_rest_1m"
		return b
	}
	g := &ShadowSeries{
		Bars:      []chartapi.Bar{closedBar(at(0), "1"), closedBar(at(2), "1")},
		Attempted: attempted(at(0), at(2)),
	}
	r := Compare(minuteSeries, g, []chartapi.Bar{ref(0), ref(1), ref(2)}, time.Minute)
	if !r.OK() || r.Matched != 2 || r.ReferenceOnlyCount != 0 {
		t.Fatalf("report = %+v; minute 1 was stored before the shadow run and is not a gap", r)
	}
}

func TestShadowAttemptLinesGroupWithTheirSeries(t *testing.T) {
	path := filepath.Join(t.TempDir(), "shadow.jsonl")
	w, err := OpenShadow(path, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := w.RecordAttempt(context.Background(), minuteSeries, []time.Time{t0, t0.Add(time.Minute)}); err != nil {
		t.Fatal(err)
	}
	if _, err := w.Write(context.Background(), minuteSeries, []chartapi.Bar{closedBar(t0, "1")}); err != nil {
		t.Fatal(err)
	}
	_ = w.Close()
	raw, _ := os.ReadFile(path)
	if !bytes.HasPrefix(raw, []byte(`{"kind":"attempt","market":"crypto","venue":"upbit","symbol":"KRW-BTC","interval":"1m","slots":["2026-11-30T02:00:00Z","2026-11-30T02:01:00Z"]`)) {
		t.Fatalf("attempt line: %s", raw)
	}
	rows, err := ReadShadow(bytes.NewReader(raw))
	if err != nil {
		t.Fatal(err)
	}
	grouped, err := GroupShadow(rows)
	if err != nil {
		t.Fatal(err)
	}
	g := grouped[minuteSeries]
	if len(grouped) != 1 || len(g.Bars) != 1 || len(g.Attempted) != 2 {
		t.Fatalf("grouped = %+v", grouped)
	}
	span, ok := g.Span(time.Minute)
	if !ok || !span.From.Equal(t0) || !span.Until.Equal(t0.Add(2*time.Minute)) {
		t.Fatalf("span = %+v %v", span, ok)
	}
}
