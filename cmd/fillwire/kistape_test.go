package main

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
)

const tapeTestTargets = `{"targets":[{"market":"kr","symbol":"005930","venue":"KRX"}]}`

func tapeTestConfig(t *testing.T, targetsFile string) []byte {
	t.Helper()
	return []byte(`
[kis]
endpoint = "live"

[kis_book_tape]
enabled = true
registration_limit = 40
targets_file = "` + targetsFile + `"
directory = "` + t.TempDir() + `"
`)
}

func TestSharedSessionBudgetNotInstalledWhenTargetsFileUnreadable(t *testing.T) {
	budget := sharedSessionBudget(tapeTestConfig(t, filepath.Join(t.TempDir(), "missing.json")),
		true, false, true, "live")
	if budget == nil || budget.slotsOrNil() != nil {
		t.Fatal("a tape config that cannot read targets must leave the other lanes unbudgeted")
	}
}

func TestSessionBudgetFailReleasesOtherLanes(t *testing.T) {
	targets := filepath.Join(t.TempDir(), "targets.json")
	if err := os.WriteFile(targets, []byte(tapeTestTargets), 0o600); err != nil {
		t.Fatal(err)
	}
	budget := sharedSessionBudget(tapeTestConfig(t, targets), true, false, false, "live")
	if budget == nil || budget.slotsOrNil() == nil {
		t.Fatal("expected a live shared budget")
	}
	budget.fail(errors.New("tape cannot start"))
	if budget.slotsOrNil() != nil {
		t.Fatal("a dead recorder must release the shared cap")
	}
}

func TestSharedSessionBudgetPreReservesLiveFutures(t *testing.T) {
	targets := filepath.Join(t.TempDir(), "targets.json")
	if err := os.WriteFile(targets, []byte(tapeTestTargets), 0o600); err != nil {
		t.Fatal(err)
	}
	budget := sharedSessionBudget(tapeTestConfig(t, targets), true, false, true, "live")
	if budget == nil || budget.slotsOrNil() == nil {
		t.Fatal("expected a live shared budget")
	}
	var futures int
	for _, h := range budget.slotsOrNil().Held() {
		if len(h.ID) >= 8 && h.ID[:8] == "futures-" {
			futures++
		}
	}
	if futures != 8 {
		t.Fatalf("futures reservations held = %d, want 8", futures)
	}
}
