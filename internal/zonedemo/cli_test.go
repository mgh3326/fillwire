package zonedemo

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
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
	if n := b.ex.count("UID") + b.ex.count("Place") + b.ex.count("Cancel") + b.ex.count("Lookup") + b.ex.count("Trades"); n != 0 {
		t.Errorf("%d UID or order calls: %v", n, b.ex.calls)
	}
}

func TestDryRunSharesFreeUSDT(t *testing.T) {
	b := liveBench(t)
	b.ex.free = "600"
	b.publish(time.Now().UTC(), symbol("SOLUSDT", liveZone()), symbol("BTCUSDT", liveZone()))
	code, out, errs := b.run(context.Background(), "-signal", b.signal, "-state", b.state)
	lines := strings.Split(strings.TrimSpace(out), "\n")
	if code != exitcode.OK || len(lines) != 2 || b.ex.count("Account") != 1 {
		t.Fatalf("exit %d: %s %s %v", code, out, errs, b.ex.calls)
	}
	var first, second dryLine
	if err := json.Unmarshal([]byte(lines[0]), &first); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal([]byte(lines[1]), &second); err != nil {
		t.Fatal(err)
	}
	if len(first.Buys) != 3 || second.Refusal != "insufficient_balance" {
		t.Fatal(out)
	}
	for i, quantity := range []string{"1.434", "1.434", "2.868"} {
		if first.Buys[i].Quantity.String() != quantity {
			t.Fatal(out)
		}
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

func TestSendBindsTheJournalToOneAccount(t *testing.T) {
	for _, scenario := range []string{"same account", "different account", "corrupt file", "unreadable file", "missing binding", "corrupt file without journal", "failed UID"} {
		t.Run(scenario, func(t *testing.T) {
			b := liveBench(t)
			b.publish(time.Now().UTC(), symbol("SOLUSDT", liveZone()))
			args := []string{"-signal", b.signal, "-state", b.state, "-send"}
			path := filepath.Join(b.state, accountFile)
			journal := filepath.Join(b.state, "orders.jsonl")
			uidText := fmt.Sprint(b.ex.uid)
			checkOutput := func(stdout, stderr string) {
				t.Helper()
				if strings.Contains(stdout+stderr, uidText) || strings.Contains(stdout+stderr, fmt.Sprint(b.ex.uid)) {
					t.Fatal("account UID appeared in output")
				}
			}
			if scenario != "corrupt file without journal" && scenario != "failed UID" {
				ctx, stop := context.WithCancel(t.Context())
				defer stop()
				b.ex.fail = func(method, _ string) error {
					if method == "Place" {
						stop()
					}
					return nil
				}
				code, stdout, stderr := b.run(ctx, args...)
				checkOutput(stdout, stderr)
				if code != exitcode.OK || b.ex.count("Place") != 1 {
					t.Fatalf("first run exit %d, calls %v: %s%s", code, b.ex.calls, stdout, stderr)
				}
				data, err := os.ReadFile(path)
				want := fmt.Sprintf("{\"account_sha256\":\"%x\"}\n", sha256.Sum256([]byte(uidText)))
				if err != nil || string(data) != want {
					t.Fatalf("account binding did not match: %v", err)
				}
				info, err := os.Stat(path)
				if err != nil || info.Mode().Perm() != 0o600 {
					t.Fatalf("account binding mode: %v, %v", info, err)
				}
				// Leave a torn last line. A successful open should repair it.
				f, err := os.OpenFile(journal, os.O_APPEND|os.O_WRONLY, 0)
				if err != nil {
					t.Fatal(err)
				}
				_, err = f.WriteString("{")
				if err := errors.Join(err, f.Close()); err != nil {
					t.Fatal(err)
				}
			}

			b.ex.fail = nil
			switch scenario {
			case "different account":
				b.ex.uid++
			case "corrupt file", "corrupt file without journal":
				if err := os.WriteFile(path, []byte("{"), 0o600); err != nil {
					t.Fatal(err)
				}
			case "unreadable file":
				if err := os.Remove(path); err != nil {
					t.Fatal(err)
				}
				if err := os.Mkdir(path, 0o700); err != nil {
					t.Fatal(err)
				}
			case "missing binding":
				if err := os.Remove(path); err != nil {
					t.Fatal(err)
				}
			case "failed UID":
				b.ex.fail = func(method, _ string) error {
					return fmt.Errorf("%s failed for %s", method, uidText)
				}
			}

			snapshot := func() map[string]string {
				t.Helper()
				out := map[string]string{}
				for _, name := range stateFiles(t, b.state) {
					path := filepath.Join(b.state, name)
					info, err := os.Stat(path)
					if err != nil {
						t.Fatal(err)
					}
					if info.IsDir() {
						out[name] = "directory"
						continue
					}
					data, err := os.ReadFile(path)
					if err != nil {
						t.Fatal(err)
					}
					out[name] = fmt.Sprintf("%s %q", info.Mode(), data)
				}
				return out
			}
			before := snapshot()
			b.ex.calls = nil
			ctx, stop := context.WithCancel(t.Context())
			defer stop()
			if scenario == "same account" {
				b.ex.onQuote = stop
			}
			code, stdout, stderr := b.run(ctx, args...)
			checkOutput(stdout, stderr)
			if scenario == "same account" {
				if code != exitcode.OK || b.ex.count("Lookup") != 1 || snapshot()["orders.jsonl"] == before["orders.jsonl"] {
					t.Fatalf("restart exit %d, calls %v: %s%s", code, b.ex.calls, stdout, stderr)
				}
			} else if code != exitcode.Failure || b.ex.count("UID") != 1 || len(b.ex.calls) != 1 || !reflect.DeepEqual(before, snapshot()) {
				t.Fatalf("refused start exit %d, calls %v, changed state %v: %s%s", code, b.ex.calls,
					!reflect.DeepEqual(before, snapshot()), stdout, stderr)
			}
		})
	}
}
