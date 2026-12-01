package krdisclosure

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// A restart (a new budget on the same file) continues the day's count, and a
// second process on the same file shares it.
func TestFileBudgetSurvivesRestart(t *testing.T) {
	path := filepath.Join(t.TempDir(), "budget.json")
	at := time.Date(2026, 12, 1, 9, 0, 0, 0, kst)
	clock := func() time.Time { return at }
	budget := func(key string) *fileBudget {
		b := newFileBudget(path, key, 3)
		b.clock = func() time.Time { return clock() }
		return b
	}
	first := budget(testKey)
	for want := 1; want <= 2; want++ {
		if n, err := first.reserve(); err != nil || n != want {
			t.Fatalf("reserve %d: %d %v", want, n, err)
		}
	}
	restarted := budget(testKey)
	if n, err := restarted.reserve(); err != nil || n != 3 {
		t.Fatalf("after restart: %d %v", n, err)
	}
	if _, err := first.reserve(); !errors.Is(err, errBudget) {
		t.Fatalf("shared allowance not enforced: %v", err)
	}
	// Another key has its own count; the next KST day starts at zero.
	if n, err := budget("other-key").reserve(); err != nil || n != 1 {
		t.Fatalf("other key: %d %v", n, err)
	}
	at = time.Date(2026, 12, 2, 0, 0, 0, 0, kst)
	if n, err := restarted.reserve(); err != nil || n != 1 {
		t.Fatalf("next day: %d %v", n, err)
	}
	data, err := os.ReadFile(path)
	if err != nil || strings.Contains(string(data), testKey) || strings.Contains(string(data), "2026-12-01") {
		t.Fatalf("file %s (err %v): key stored or stale day kept", data, err)
	}
}

func TestFileBudgetFailsClosed(t *testing.T) {
	path := filepath.Join(t.TempDir(), "budget.json")
	if err := os.WriteFile(path, []byte("{not json"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := newFileBudget(path, testKey, 3).reserve(); !errors.Is(err, errBudget) {
		t.Fatalf("corrupt file: %v", err)
	}
	missingDir := filepath.Join(t.TempDir(), "absent", "budget.json")
	if _, err := newFileBudget(missingDir, testKey, 3).reserve(); !errors.Is(err, errBudget) {
		t.Fatalf("unwritable path: %v", err)
	}
}

func TestCommandRequiresABudgetFile(t *testing.T) {
	var out, errOut strings.Builder
	getenv := func(k string) string {
		if k == keyEnv {
			return testKey
		}
		return ""
	}
	if code := RunCLI([]string{"-mode", "dry"}, getenv, &out, &errOut); code != 2 || !strings.Contains(errOut.String(), "-budget-file") {
		t.Fatalf("code %d, stderr %q", code, errOut.String())
	}
	if strings.Contains(out.String()+errOut.String(), testKey) {
		t.Fatal("key printed")
	}
}

// A file that is not a budget file (another program's JSON, an empty file) is
// refused and left exactly as it was.
func TestFileBudgetLeavesAForeignFileIntact(t *testing.T) {
	for name, content := range map[string]string{
		"settings": `{"settings":{"mode":"write"}}`,
		"empty":    ``,
		"extra":    `{"format":"fillwire-kr-disclosures-budget/1","keys":{},"x":1}`,
		"other v":  `{"format":"fillwire-kr-disclosures-budget/2","keys":{}}`,
	} {
		path := filepath.Join(t.TempDir(), "budget.json")
		if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := newFileBudget(path, testKey, 3).reserve(); !errors.Is(err, errBudget) {
			t.Errorf("%s: reserved (%v)", name, err)
		}
		if got, _ := os.ReadFile(path); string(got) != content {
			t.Errorf("%s: file changed to %q", name, got)
		}
	}
}

// A reservation whose clock reads an earlier KST day than the stored entry
// counts against the stored day and never resets it.
func TestFileBudgetNeverMovesBackADay(t *testing.T) {
	path := filepath.Join(t.TempDir(), "budget.json")
	at := time.Date(2026, 12, 2, 0, 0, 1, 0, kst)
	newer := newFileBudget(path, testKey, 2)
	newer.clock = func() time.Time { return at }
	if n, err := newer.reserve(); err != nil || n != 1 {
		t.Fatalf("%d %v", n, err)
	}
	late := newFileBudget(path, testKey, 2)
	late.clock = func() time.Time { return time.Date(2026, 12, 1, 23, 59, 59, 0, kst) }
	if n, err := late.reserve(); err != nil || n != 2 {
		t.Fatalf("late reservation: %d %v", n, err)
	}
	if _, err := newer.reserve(); !errors.Is(err, errBudget) {
		t.Fatalf("limit not enforced on the newer day: %v", err)
	}
	data, _ := os.ReadFile(path)
	if !strings.Contains(string(data), `"day":"2026-12-02","calls":2`) {
		t.Fatalf("file %s", data)
	}
}

func TestCommandRefusesShadowOutputOnTheBudget(t *testing.T) {
	dir := t.TempDir()
	budget := filepath.Join(dir, "state.json")
	content := `{"format":"fillwire-kr-disclosures-budget/1","keys":{}}`
	if err := os.WriteFile(budget, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	getenv := func(k string) string {
		if k == keyEnv {
			return testKey
		}
		return ""
	}
	for _, out := range []string{budget, filepath.Join(dir, ".", "state.json"), budget + ".lock"} {
		var stdout, stderr strings.Builder
		code := RunCLI([]string{"-mode", "shadow", "-out", out, "-budget-file", budget, "-active", "00:00-00:01"}, getenv, &stdout, &stderr)
		if code != 2 || !strings.Contains(stderr.String(), "-out must not be") {
			t.Fatalf("-out %s: code %d, stderr %q", out, code, stderr.String())
		}
	}
	if got, _ := os.ReadFile(budget); string(got) != content {
		t.Fatalf("budget file changed to %q", got)
	}
}
