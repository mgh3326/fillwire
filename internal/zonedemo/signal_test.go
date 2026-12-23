package zonedemo

import (
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"
)

func TestOneInvalidZoneIsLeftOutAlone(t *testing.T) {
	at := func(hours int) fields { return fields{"formed_open": t0.Add(time.Duration(-hours) * time.Hour)} }
	symbols := []fields{
		symbol("SOLUSDT",
			zone(at(1)),
			zone(at(2), fields{"top": nil}),
			zone(at(3), fields{"top": "102"}), // under mid
			zone(at(4), fields{"stop": "0"}),
			zone(at(5), fields{"mid": "-103"}),
			zone(at(6), fields{"t1": "1e3"}),
			zone(at(7), fields{"expires_at": "tomorrow"}),
			zone(at(8), fields{"confirmed_at": nil}),
			zone(at(9), fields{"bottom": 101}), // not a string
			zone(at(10), fields{"touch_open": "soon"}),
			zone(at(1)), // the first zone again
			zone(at(11), fields{"t1": "", "touch_open": t0, "state": "open"}),
			zone(at(12), fields{"t1": nil}),
		),
		{"symbol": "BTCUSDT", "open": []fields{zone()}, "error": "no bars"},
		{"symbol": "ETHUSDT", "open": []fields{zone()}, "skipped": true},
		{"symbol": "XRPUSDT", "open": []fields{zone()}, "skipped": "warming up"},
		{"symbol": "DOGEUSDT", "open": []fields{zone()}, "skipped": false, "error": ""},
		{"symbol": "", "open": []fields{zone()}},
	}
	path := filepath.Join(t.TempDir(), "signal.json")
	if err := os.WriteFile(path, signalText(t, t0, fields{"extra": "ignored"}, symbols...), 0o600); err != nil {
		t.Fatal(err)
	}
	got, err := readReport(path)
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, c := range got.zones {
		names = append(names, zoneName(c.Zone))
	}
	want := []string{solZone, "SOLUSDT/2027-03-01T01:00:00Z", "SOLUSDT/2027-03-01T00:00:00Z", "DOGEUSDT/2027-03-01T11:00:00Z"}
	if !slices.Equal(names, want) {
		t.Fatalf("zones %v, want %v; skipped %v", names, want, got.skipped)
	}
	if len(got.skipped) != 11 {
		t.Errorf("%d zones left out, want 11: %q", len(got.skipped), got.skipped)
	}
	first := got.records[solZone]
	if first.State != "waiting" || !first.Eligible || first.T1 != dec("110") || !first.AsOf.Equal(t0) || !first.TouchOpen.IsZero() {
		t.Errorf("record %+v", first)
	}
	touched := got.records["SOLUSDT/2027-03-01T01:00:00Z"]
	if touched.State != "open" || !touched.TouchOpen.Equal(t0) || touched.T1.Sign() != 0 {
		t.Errorf("record %+v", touched)
	}
}
