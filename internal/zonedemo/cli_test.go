package zonedemo

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/mgh3326/fillwire/internal/exitcode"
	"github.com/mgh3326/fillwire/internal/zoneorders"
)

// liveBench has zones that are waiting now, for a run on the real clock.
func liveBench(t *testing.T) *bench {
	t.Helper()
	b := newBench(t)
	b.clock.now = time.Now().UTC()
	return b
}

func liveZone(change ...fields) fields {
	now := time.Now().UTC()
	live := fields{"formed_open": now.Add(-2 * time.Hour), "confirmed_at": now.Add(-time.Hour), "expires_at": now.Add(47 * time.Hour)}
	return zone(append([]fields{live}, change...)...)
}

func (b *bench) run(ctx context.Context, args ...string) (code int, stdout, stderr string) {
	var out, errs bytes.Buffer
	code = Main(ctx, args, nil, &out, &errs, func(map[string]string) (Exchange, error) { return b.ex, nil })
	return code, out.String(), errs.String()
}

func stateFiles(t *testing.T, dir string) []string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for _, e := range entries {
		out = append(out, e.Name())
	}
	return out
}

func TestADryRunPrintsOneLineAZoneAndTouchesNothing(t *testing.T) {
	b := liveBench(t)
	earlier := liveZone(fields{"formed_open": time.Now().UTC().Add(-3 * time.Hour), "confirmed_at": time.Now().UTC().Add(-2 * time.Hour)})
	b.publish(time.Now().UTC(),
		symbol("SOLUSDT", liveZone(), earlier),
		symbol("BTCUSDT", liveZone(fields{"eligible": false})),
		symbol("ETHUSDT", liveZone()),
		symbol("BNBUSDT", liveZone()))
	b.ex.status["ETHUSDT"] = "BREAK"
	code, stdout, stderr := b.run(context.Background(), "-signal", b.signal, "-state", b.state)
	if code != exitcode.OK || stderr != "" {
		t.Fatalf("exit %d, stderr %q", code, stderr)
	}
	got := map[string][]fields{}
	lines := strings.Split(strings.TrimSpace(stdout), "\n")
	for _, line := range lines {
		var decoded fields
		if err := json.Unmarshal([]byte(line), &decoded); err != nil {
			t.Fatalf("line %q: %v", line, err)
		}
		got[decoded["symbol"].(string)] = append(got[decoded["symbol"].(string)], decoded)
	}
	if len(lines) != 5 {
		t.Fatalf("%d lines, want one a zone:\n%s", len(lines), stdout)
	}
	buys := []fields{
		{"leg": "entry1", "price": "105", "quantity": "4.878"}, {"leg": "entry2", "price": "103", "quantity": "4.878"},
		{"leg": "entry3", "price": "101", "quantity": "9.756"},
	}
	// The earlier confirmed SOL zone is asked first, so the other finds its
	// symbol busy.
	wantFields(t, got["SOLUSDT"][0], fields{"buys": buys})
	wantFields(t, got["SOLUSDT"][1], fields{"refusal": "symbol_busy"})
	wantFields(t, got["BTCUSDT"][0], fields{"refusal": "not_eligible"})
	wantFields(t, got["ETHUSDT"][0], fields{"refusal": "symbol_not_trading"})
	wantFields(t, got["BNBUSDT"][0], fields{"refusal": "symbol_not_allowed"})
	if files := stateFiles(t, b.state); len(files) != 0 {
		t.Errorf("a dry run wrote %v", files)
	}
	if n := b.ex.count("Place") + b.ex.count("Cancel") + b.ex.count("Lookup") + b.ex.count("Trades"); n != 0 {
		t.Errorf("%d order calls: %v", n, b.ex.calls)
	}
}

func TestADryRunDoesNotOpenTheJournal(t *testing.T) {
	b := liveBench(t)
	b.publish(time.Now().UTC(), symbol("SOLUSDT", liveZone()))
	// Another process holds it.
	held, err := zoneorders.Open(b.state, b.ex, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer held.Close()
	if code, stdout, _ := b.run(context.Background(), "-signal", b.signal, "-state", b.state); code != exitcode.OK {
		t.Fatalf("exit %d: %s", code, stdout)
	}
	// A run that sends needs it.
	code, stdout, _ := b.run(context.Background(), "-signal", b.signal, "-state", b.state, "-send")
	if code != exitcode.Failure || !strings.Contains(stdout, "another process holds the journal") {
		t.Fatalf("exit %d: %s", code, stdout)
	}
}

func TestADryRunOfARefusedSignalExitsZeroAndAFailedFilterReadOne(t *testing.T) {
	b := liveBench(t)
	code, stdout, _ := b.run(context.Background(), "-signal", b.signal, "-state", b.state)
	if code != exitcode.OK || !strings.Contains(stdout, "signal file refused") {
		t.Fatalf("exit %d: %s", code, stdout)
	}
	b.ex.fail = func(method, _ string) error { return errors.New("network is down") }
	if code, stdout, _ := b.run(context.Background(), "-signal", b.signal, "-state", b.state); code != exitcode.Failure {
		t.Fatalf("exit %d: %s", code, stdout)
	}
}

func TestWrongFlagsExitTwo(t *testing.T) {
	b := newBench(t)
	file := filepath.Join(b.state, "file")
	if err := os.WriteFile(file, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	for _, args := range [][]string{
		nil,
		{"-signal", "s.json"},
		{"-state", b.state},
		{"-signal", "s.json", "-state", b.state, "extra"},
		{"-signal", "s.json", "-state", b.state, "-nope"},
		{"-signal", "s.json", "-state", b.state, "-send=perhaps"},
		{"-signal", "s.json", "-state", filepath.Join(b.state, "missing")},
		{"-signal", "s.json", "-state", file},
	} {
		if code, _, stderr := b.run(context.Background(), args...); code != exitcode.Usage || stderr == "" {
			t.Errorf("%q: exit %d, stderr %q", args, code, stderr)
		}
	}
	if len(b.ex.calls) != 0 {
		t.Errorf("calls %v", b.ex.calls)
	}
	if code, _, stderr := b.run(context.Background(), "-h"); code != exitcode.OK || !strings.Contains(stderr, usage) {
		t.Errorf("-h: exit %d, stderr %q", code, stderr)
	}
}

func TestMissingCredentialsExitAsAConfigError(t *testing.T) {
	var out, errs bytes.Buffer
	code := Main(context.Background(), []string{"-signal", "s.json", "-state", t.TempDir(), "-send"},
		[]string{"UNRELATED=value"}, &out, &errs, Connect)
	if code != exitcode.Config || !strings.Contains(out.String(), "credentials are not set") {
		t.Fatalf("exit %d: %s%s", code, out.String(), errs.String())
	}
}

func TestASignalEndsTheRunWithTheJournalClosed(t *testing.T) {
	b := liveBench(t)
	b.publish(time.Now().UTC(), symbol("SOLUSDT", liveZone()))
	ctx, stop := context.WithCancel(context.Background())
	defer stop()
	b.ex.onQuote = stop
	code, stdout, _ := b.run(ctx, "-signal", b.signal, "-state", b.state, "-send")
	if code != exitcode.OK {
		t.Fatalf("exit %d: %s", code, stdout)
	}
	again, err := zoneorders.Open(b.state, b.ex, nil)
	if err != nil {
		t.Fatalf("the journal is not closed: %v", err)
	}
	if err := again.Close(); err != nil {
		t.Fatal(err)
	}
	if b.ex.count("Place") != 0 {
		t.Errorf("an order was sent after the signal: %v", b.ex.calls)
	}

	// A signal before the start ends the run before anything.
	calls := len(b.ex.calls)
	if code, stdout, _ := b.run(ctx, "-signal", b.signal, "-state", b.state, "-send"); code != exitcode.OK || len(b.ex.calls) != calls {
		t.Fatalf("exit %d, calls %v: %s", code, b.ex.calls[calls:], stdout)
	}
}

func TestASignalDuringAFailingFilterReadExitsZero(t *testing.T) {
	b := liveBench(t)
	b.publish(time.Now().UTC(), symbol("SOLUSDT", liveZone()))
	ctx, stop := context.WithCancel(context.Background())
	defer stop()
	b.ex.fail = func(method, _ string) error {
		if method == "Filters" {
			stop()
			return errors.New("request timeout")
		}
		return nil
	}
	code, stdout, _ := b.run(ctx, "-signal", b.signal, "-state", b.state, "-send")
	if code != exitcode.OK {
		t.Fatalf("exit %d: %s", code, stdout)
	}
	again, err := zoneorders.Open(b.state, b.ex, nil)
	if err != nil {
		t.Fatalf("the journal is not closed: %v", err)
	}
	if err := again.Close(); err != nil {
		t.Fatal(err)
	}
}
