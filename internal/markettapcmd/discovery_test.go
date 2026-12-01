package markettapcmd

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/mgh3326/fillwire/internal/krcandles"
	"github.com/mgh3326/fillwire/internal/krdiscovery"
	"github.com/mgh3326/fillwire/internal/marketminute"
)

// Promoted movers are read after auto_trader's list, strongest first, a
// symbol already on the list is not read twice, and NTX is read for a symbol
// the discovery loop saw on an NXT ranking.
func TestKRWriterAppendsDiscoveredMovers(t *testing.T) {
	calendar, err := marketminute.LoadCalendar([]byte(`{}`))
	if err != nil {
		t.Fatal(err)
	}
	f := newKRFixture(t, `{"market":"kr","targeted_symbols":["005930","034020"],"nxt_eligible":["005930"]}`)
	w := &krWriter{
		sink: krcandles.NewPollerSink(krcandles.DryWriter{}), targetsURL: f.at.URL,
		targetsHeader: krcandles.DefaultTargetsTokenHeader, targetsToken: "fixture-targets-token",
		discovered: func() []krdiscovery.Promoted {
			return []krdiscovery.Promoted{
				{Symbol: "034020", NXT: true, Strength: 5.18}, // already listed by auto_trader
				{Symbol: "439260", NXT: true, Strength: 5.06},
				{Symbol: "105560", Strength: 5.01}, // KRX only, no universe lookup
			}
		},
	}
	poller, err := marketminute.NewPoller(marketminute.Config{
		Reader: &marketminute.Client{Host: f.kis.URL, AppKey: "k", AppSecret: "s",
			Token: func(context.Context) (string, error) { return "t", nil }},
		Limiter: mustLimiter(t), Reads: w.sink, Calendar: calendar, Provider: "kis", AccountRef: "live",
	})
	if err != nil {
		t.Fatal(err)
	}
	report, err := w.prepare(context.Background(), poller, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	if report.Symbols != 2 || report.Discovered != 2 || report.DiscoveredTargets != 3 || report.Targets != 6 {
		t.Fatalf("report %+v", report)
	}
	if _, err := poller.Run(context.Background()); err != nil {
		t.Fatal(err)
	}
	f.mu.Lock()
	requests := slices.Clone(f.requests)
	f.mu.Unlock()
	slices.Sort(requests)
	want := []string{
		"GET FHKST03010200 J 005930", "GET FHKST03010200 J 034020", "GET FHKST03010200 J 105560",
		"GET FHKST03010200 J 439260", "GET FHKST03010200 NX 005930", "GET FHKST03010200 NX 439260",
	}
	if !slices.Equal(requests, want) {
		t.Fatalf("requests %q, want %q", requests, want)
	}
}

// A one-shot run with -kr-discovery reads the movers once before its poll,
// records the pass and writes the state file the book tape reads.
func TestKRDiscoveryOnceWritesRecordAndState(t *testing.T) {
	f := newKRFixture(t, `{}`)
	targets := filepath.Join(f.dir, "targets.json")
	writeFile(t, targets, `{"targets":[{"market":"kr","symbol":"005930","venue":"KRX"}]}`)
	records := filepath.Join(f.dir, "discovery.jsonl")
	state := filepath.Join(f.dir, "discovery-state.json")
	code, _, stderr := f.run(t, "-kr-writer", "dry", "-targets", targets,
		"-kr-discovery", "-kr-discovery-out", records, "-kr-discovery-state", state)
	if code != 0 {
		t.Fatalf("exit %d stderr %q", code, stderr)
	}
	data, err := os.ReadFile(records)
	if err != nil {
		t.Fatal(err)
	}
	var pass krdiscovery.PassReport
	if err := json.Unmarshal([]byte(strings.TrimSpace(string(data))), &pass); err != nil || pass.Kind != "pass" {
		t.Fatalf("record %q: %v", data, err)
	}
	if _, err := krdiscovery.ReadState(state, time.Now(), krdiscovery.DefaultStateMaxAge); err != nil {
		t.Fatalf("state: %v", err)
	}
	if !strings.Contains(stderr, "market-tap kr discovery") {
		t.Fatalf("pass not logged: %q", stderr)
	}
	// Every ranking request the pass sent (none outside a session window)
	// is the one pinned transaction.
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, request := range f.requests {
		if !strings.HasPrefix(request, "GET FHKST03010200 ") && !strings.HasPrefix(request, "GET "+krdiscovery.RankTR+" ") {
			t.Fatalf("unexpected request %q", request)
		}
	}
}

func TestKRDiscoveryFlags(t *testing.T) {
	f := newKRFixture(t, `{}`)
	targets := filepath.Join(f.dir, "targets.json")
	writeFile(t, targets, `{"targets":[{"market":"kr","symbol":"005930","venue":"KRX"}]}`)
	out := filepath.Join(f.dir, "d.jsonl")
	for _, tc := range []struct {
		args []string
		want string
	}{
		{[]string{"-out", out + ".bars", "-kr-discovery", "-kr-discovery-out", out}, "set -kr-writer"},
		{[]string{"-kr-writer", "dry", "-kr-discovery"}, "needs -kr-discovery-out"},
		{[]string{"-kr-writer", "dry", "-kr-discovery-out", out}, "need -kr-discovery"},
		{[]string{"-kr-writer", "dry", "-kr-discovery", "-kr-discovery-out", out, "-kr-discovery-state", out}, "different files"},
		{[]string{"-kr-writer", "dry", "-kr-discovery", "-kr-discovery-out", out, "-kr-discovery-threshold", "0"}, "threshold"},
		{[]string{"-kr-writer", "dry", "-kr-discovery", "-kr-discovery-out", out, "-kr-discovery-bands", "20000,5000"}, "ascending"},
		{[]string{"-kr-writer", "dry", "-kr-discovery", "-kr-discovery-out", out, "-kr-discovery-state", filepath.Join(f.dir, "missing", "s.json")}, "not writable"},
	} {
		code, _, stderr := f.run(t, append([]string{"-targets", targets}, tc.args...)...)
		if code != ExitConfiguration || !strings.Contains(stderr, tc.want) {
			t.Errorf("%v: exit %d stderr %q, want 78 and %q", tc.args, code, stderr, tc.want)
		}
	}
}

func TestParseBands(t *testing.T) {
	bands, err := parseBands("5000,20000,100000")
	if err != nil || len(bands) != 4 || bands[0] != (krdiscovery.Band{High: 5000}) || bands[3] != (krdiscovery.Band{Low: 100000}) {
		t.Fatalf("bands %v %v", bands, err)
	}
	if bands, err := parseBands(""); err != nil || len(bands) != 1 || bands[0] != (krdiscovery.Band{}) {
		t.Fatalf("empty bands %v %v", bands, err)
	}
	for _, bad := range []string{"0", "a", "5000,5000", "-1"} {
		if _, err := parseBands(bad); err == nil {
			t.Errorf("accepted %q", bad)
		}
	}
}

// r4747816556 / r4747963000: a discovery path that is another input or
// output of the run (also through a relative alias or a symlinked
// directory) is refused before anything is opened or replaced.
func TestKRDiscoveryPathsMustNotCollide(t *testing.T) {
	f := newKRFixture(t, `{}`)
	targets := filepath.Join(f.dir, "targets.json")
	body := `{"targets":[{"market":"kr","symbol":"005930","venue":"KRX"}]}`
	writeFile(t, targets, body)
	shadow := filepath.Join(f.dir, "shadow.jsonl")
	writeFile(t, shadow, "existing history\n")
	link := filepath.Join(t.TempDir(), "linked")
	if err := os.Symlink(f.dir, link); err != nil {
		t.Fatal(err)
	}
	t.Chdir(f.dir)
	out := filepath.Join(f.dir, "d.jsonl")
	for _, tc := range []struct {
		name string
		args []string
		want string
	}{
		{"state on the shadow log", []string{"-kr-writer", "shadow", "-kr-writer-out", shadow, "-kr-discovery-out", out, "-kr-discovery-state", shadow}, "-kr-discovery-state and -kr-writer-out"},
		{"state on targets, relative", []string{"-kr-writer", "dry", "-kr-discovery-out", out, "-kr-discovery-state", "./targets.json"}, "-kr-discovery-state and -targets"},
		{"state on calendar, symlinked dir", []string{"-kr-writer", "dry", "-kr-discovery-out", out, "-kr-discovery-state", filepath.Join(link, "calendar.json")}, "-kr-discovery-state and -calendar"},
		{"record on targets", []string{"-kr-writer", "dry", "-kr-discovery-out", filepath.Join(link, "targets.json")}, "-kr-discovery-out and -targets"},
	} {
		code, _, stderr := f.run(t, append([]string{"-targets", targets, "-kr-discovery"}, tc.args...)...)
		if code != ExitConfiguration || !strings.Contains(stderr, tc.want) {
			t.Errorf("%s: exit %d stderr %q, want 78 and %q", tc.name, code, stderr, tc.want)
		}
	}
	for path, want := range map[string]string{targets: body, shadow: "existing history\n", f.calendar: "{}"} {
		if data, err := os.ReadFile(path); err != nil || string(data) != want {
			t.Errorf("%s changed: %q %v", path, data, err)
		}
	}
}

// r4748055789 / r4748063294 / r4748055796: a hard link to an input, a
// dangling symlink onto the other discovery path, and a NaN threshold are
// refused before anything is opened.
func TestKRDiscoveryRefusesAliasesAndNaN(t *testing.T) {
	f := newKRFixture(t, `{}`)
	targets := filepath.Join(f.dir, "targets.json")
	body := `{"targets":[{"market":"kr","symbol":"005930","venue":"KRX"}]}`
	writeFile(t, targets, body)
	hard := filepath.Join(t.TempDir(), "records.jsonl")
	if err := os.Link(targets, hard); err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	state := filepath.Join(dir, "state.json")
	dangling := filepath.Join(dir, "records.jsonl")
	if err := os.Symlink("state.json", dangling); err != nil {
		t.Fatal(err)
	}
	out := filepath.Join(f.dir, "d.jsonl")
	for _, tc := range []struct {
		name string
		args []string
		want string
	}{
		{"hard link to targets", []string{"-kr-discovery-out", hard}, "-kr-discovery-out and -targets"},
		{"dangling symlink onto state", []string{"-kr-discovery-out", dangling, "-kr-discovery-state", state}, "-kr-discovery-out and -kr-discovery-state"},
		{"NaN threshold", []string{"-kr-discovery-out", out, "-kr-discovery-threshold", "NaN"}, "-kr-discovery-threshold"},
		{"NaN threshold with state", []string{"-kr-discovery-out", out, "-kr-discovery-state", filepath.Join(f.dir, "s.json"), "-kr-discovery-threshold", "NaN"}, "-kr-discovery-threshold"},
	} {
		code, _, stderr := f.run(t, append([]string{"-targets", targets, "-kr-writer", "dry", "-kr-discovery"}, tc.args...)...)
		if code != ExitConfiguration || !strings.Contains(stderr, tc.want) {
			t.Errorf("%s: exit %d stderr %q, want 78 and %q", tc.name, code, stderr, tc.want)
		}
	}
	if data, _ := os.ReadFile(targets); string(data) != body {
		t.Fatalf("targets changed: %q", data)
	}
	if _, err := os.Stat(state); !os.IsNotExist(err) {
		t.Fatalf("state target created through the dangling link: %v", err)
	}
}
