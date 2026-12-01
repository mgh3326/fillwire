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

// A one-shot run with -kr-discovery reads the movers once before its poll
// and records the pass in a record file of its own.
func TestKRDiscoveryOnceWritesItsOwnRecordFile(t *testing.T) {
	f := newKRFixture(t, `{}`)
	targets := filepath.Join(f.dir, "targets.json")
	writeFile(t, targets, `{"targets":[{"market":"kr","symbol":"005930","venue":"KRX"}]}`)
	dir := filepath.Join(f.dir, "discovery")
	if err := os.Mkdir(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	code, _, stderr := f.run(t, "-kr-writer", "dry", "-targets", targets, "-kr-discovery", "-kr-discovery-dir", dir)
	if code != 0 {
		t.Fatalf("exit %d stderr %q", code, stderr)
	}
	files, _ := filepath.Glob(filepath.Join(dir, "records-*.jsonl"))
	if len(files) != 1 {
		t.Fatalf("record files %v", files)
	}
	data, err := os.ReadFile(files[0])
	if err != nil {
		t.Fatal(err)
	}
	var pass krdiscovery.PassReport
	if err := json.Unmarshal([]byte(strings.TrimSpace(string(data))), &pass); err != nil || pass.Kind != "pass" {
		t.Fatalf("record %q: %v", data, err)
	}
	if !strings.Contains(stderr, "market-tap kr discovery") {
		t.Fatalf("pass not logged: %q", stderr)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, request := range f.requests {
		if !strings.HasPrefix(request, "GET FHKST03010200 ") && !strings.HasPrefix(request, "GET "+krdiscovery.RankTR+" ") {
			t.Fatalf("unexpected request %q", request)
		}
	}
}

// r4748164637 / r4748164643: every start writes a new file created O_EXCL,
// so a second market-tap on the same directory (a -once check beside the
// service) never writes, truncates or continues another run's file, and a
// fragment an earlier run left is never joined.
func TestKRDiscoveryRecordFilesArePerStart(t *testing.T) {
	f := newKRFixture(t, `{}`)
	targets := filepath.Join(f.dir, "targets.json")
	writeFile(t, targets, `{"targets":[{"market":"kr","symbol":"005930","venue":"KRX"}]}`)
	dir := filepath.Join(f.dir, "discovery")
	if err := os.Mkdir(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	earlier := filepath.Join(dir, "records-20261201T000000Z-1.jsonl")
	fragment := `{"kind":"promote","symbol":"0340`
	writeFile(t, earlier, fragment)
	for range 2 {
		if code, _, stderr := f.run(t, "-kr-writer", "dry", "-targets", targets, "-kr-discovery", "-kr-discovery-dir", dir); code != 0 {
			t.Fatalf("exit %d stderr %q", code, stderr)
		}
		time.Sleep(1100 * time.Millisecond) // a new start second
	}
	files, _ := filepath.Glob(filepath.Join(dir, "records-*.jsonl"))
	if len(files) != 3 {
		t.Fatalf("record files %v, want the earlier one and one per start", files)
	}
	if data, _ := os.ReadFile(earlier); string(data) != fragment {
		t.Fatalf("earlier run's file changed: %q", data)
	}
	for _, file := range files {
		if file == earlier {
			continue
		}
		data, _ := os.ReadFile(file)
		for _, line := range strings.Split(strings.TrimSpace(string(data)), "\n") {
			var record map[string]any
			if err := json.Unmarshal([]byte(line), &record); err != nil {
				t.Fatalf("%s: invalid line %q", file, line)
			}
		}
	}
}

// r4748164489 / r4748164628: the record file is never named by the
// operator, so there is no path to alias; the identity check compares the
// opened file with every other input and output by file identity, through
// symlinks and hard links alike.
func TestRecordIdentityCheck(t *testing.T) {
	dir := t.TempDir()
	targets := filepath.Join(dir, "targets.json")
	writeFile(t, targets, `{}`)
	record, err := os.Open(targets)
	if err != nil {
		t.Fatal(err)
	}
	defer record.Close()
	hop := filepath.Join(dir, "hop")
	if err := os.Mkdir(filepath.Join(dir, "nested"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Join(dir, "nested"), hop); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(dir, "link.json")
	if err := os.Symlink("hop/../targets.json", link); err != nil {
		t.Fatal(err)
	}
	hard := filepath.Join(dir, "hard.json")
	if err := os.Link(targets, hard); err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{targets, hard} {
		if err := checkRecordIdentity(record, &options{targets: path}); err == nil {
			t.Errorf("record file not matched with -targets %s", path)
		}
	}
	// hop/../targets.json resolves through hop (dir/nested/..) to dir/targets.json.
	if err := checkRecordIdentity(record, &options{calendar: link}); err == nil {
		t.Error("record file not matched through hop/../ symlink")
	}
	if err := checkRecordIdentity(record, &options{targets: filepath.Join(dir, "missing.json")}); err != nil {
		t.Errorf("a missing path matched: %v", err)
	}
}

func TestKRDiscoveryFlags(t *testing.T) {
	f := newKRFixture(t, `{}`)
	targets := filepath.Join(f.dir, "targets.json")
	writeFile(t, targets, `{"targets":[{"market":"kr","symbol":"005930","venue":"KRX"}]}`)
	dir := t.TempDir()
	notDir := filepath.Join(f.dir, "file")
	writeFile(t, notDir, "x")
	for _, tc := range []struct {
		args []string
		want string
	}{
		{[]string{"-out", filepath.Join(f.dir, "bars"), "-kr-discovery", "-kr-discovery-dir", dir}, "set -kr-writer"},
		{[]string{"-kr-writer", "dry", "-kr-discovery"}, "needs -kr-discovery-dir"},
		{[]string{"-kr-writer", "dry", "-kr-discovery-dir", dir}, "needs -kr-discovery"},
		{[]string{"-kr-writer", "dry", "-kr-discovery", "-kr-discovery-dir", dir, "-kr-discovery-threshold", "0"}, "threshold"},
		{[]string{"-kr-writer", "dry", "-kr-discovery", "-kr-discovery-dir", dir, "-kr-discovery-threshold", "NaN"}, "threshold"},
		{[]string{"-kr-writer", "dry", "-kr-discovery", "-kr-discovery-dir", dir, "-kr-discovery-bands", "20000,5000"}, "ascending"},
		{[]string{"-kr-writer", "dry", "-kr-discovery", "-kr-discovery-dir", notDir}, "not an existing directory"},
		{[]string{"-kr-writer", "dry", "-kr-discovery", "-kr-discovery-dir", filepath.Join(f.dir, "missing")}, "not an existing directory"},
	} {
		code, _, stderr := f.run(t, append([]string{"-targets", targets}, tc.args...)...)
		if code != ExitConfiguration || !strings.Contains(stderr, tc.want) {
			t.Errorf("%v: exit %d stderr %q, want 78 and %q", tc.args, code, stderr, tc.want)
		}
	}
	if files, _ := filepath.Glob(filepath.Join(dir, "*")); len(files) != 0 {
		t.Fatalf("refused runs left files: %v", files)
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
