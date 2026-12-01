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
	first := newFileBudget(path, testKey, 3)
	for want := 1; want <= 2; want++ {
		if n, err := first.reserve(at); err != nil || n != want {
			t.Fatalf("reserve %d: %d %v", want, n, err)
		}
	}
	restarted := newFileBudget(path, testKey, 3)
	if n, err := restarted.reserve(at); err != nil || n != 3 {
		t.Fatalf("after restart: %d %v", n, err)
	}
	if _, err := first.reserve(at); !errors.Is(err, errBudget) {
		t.Fatalf("shared allowance not enforced: %v", err)
	}
	// Another key has its own count; the next KST day starts at zero.
	if n, err := newFileBudget(path, "other-key", 3).reserve(at); err != nil || n != 1 {
		t.Fatalf("other key: %d %v", n, err)
	}
	if n, err := restarted.reserve(time.Date(2026, 12, 2, 0, 0, 0, 0, kst)); err != nil || n != 1 {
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
	if _, err := newFileBudget(path, testKey, 3).reserve(time.Now()); !errors.Is(err, errBudget) {
		t.Fatalf("corrupt file: %v", err)
	}
	missingDir := filepath.Join(t.TempDir(), "absent", "budget.json")
	if _, err := newFileBudget(missingDir, testKey, 3).reserve(time.Now()); !errors.Is(err, errBudget) {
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
