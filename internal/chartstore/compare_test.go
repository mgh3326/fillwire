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
	bars := grouped[minuteSeries]
	if len(bars) != 2 || !bars[0].FirstReceivedAt.Equal(b.FirstReceivedAt) || bars[1].Value != "" {
		t.Fatalf("grouped = %+v", bars)
	}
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

	r := Compare(minuteSeries, shadow, stored, time.Minute)
	if r.Matched != 1 || r.MismatchCount != 1 || r.Mismatches[0].Fields[0] != "close" || len(r.Mismatches[0].Fields) != 1 {
		t.Fatalf("matches: %+v", r)
	}
	if r.ShadowOnlyCount != 2 || r.ShadowOnly[0] != "2026-11-30T02:02:00Z" || r.ShadowOnly[1] != "2026-11-30T02:04:00Z" {
		t.Fatalf("shadow-only: %+v", r.ShadowOnly)
	}
	if r.ReferenceOnlyCount != 1 || r.ReferenceOnly[0] != "2026-11-30T02:03:00Z" {
		t.Fatalf("reference-only: %+v", r.ReferenceOnly)
	}
	if r.ReferenceRows != 3 || r.OtherSourceRows != 1 || r.OK() {
		t.Fatalf("counts: %+v", r)
	}
	// Shadow receipt is 63s after open (3s after close); reference 90s (30s).
	if r.ShadowLatency.N != 2 || r.ShadowLatency.Max != 3 || r.ReferenceLatency.P50 != 30 {
		t.Fatalf("latency: %+v %+v", r.ShadowLatency, r.ReferenceLatency)
	}

	clean := Compare(minuteSeries, shadow[:1], stored[:1], time.Minute)
	if !clean.OK() || clean.Until != "2026-11-30T02:01:00Z" {
		t.Fatalf("clean: %+v", clean)
	}
}
