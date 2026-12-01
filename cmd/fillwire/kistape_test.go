package main

import (
	"errors"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/mgh3326/fillwire/internal/kistape"
	"github.com/mgh3326/fillwire/internal/krdiscovery"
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

func TestTapeMirrorDisabledReturnsNilInterface(t *testing.T) {
	mirror, closeMirror, err := tapeMirror(false, "redis://127.0.0.1:1")
	if err != nil {
		t.Fatal(err)
	}
	defer closeMirror()
	if mirror != nil {
		t.Fatalf("disabled mirror = %#v (a typed nil would still be non-nil)", mirror)
	}
	if _, _, err := tapeMirror(true, "not-a-redis-url"); err == nil {
		t.Fatal("invalid Redis URL must reject")
	}
}

// The file market-tap -kr-discovery-state writes is the file
// [kis_book_tape] discovery_file reads (hk 7713).
func TestKisTapeDiscoveryFileReadsMarketTapState(t *testing.T) {
	dir := t.TempDir()
	targets := filepath.Join(dir, "targets.json")
	if err := os.WriteFile(targets, []byte(tapeTestTargets), 0o600); err != nil {
		t.Fatal(err)
	}
	state := filepath.Join(dir, "discovery-state.json")
	config := append(tapeTestConfig(t, targets), []byte(`discovery_file = "`+state+`"`+"\n")...)
	settings := resolveKisTapeSettings(config)
	if settings.err != nil || settings.discoveryFile != state {
		t.Fatalf("settings %+v", settings)
	}
	read := discoveredTargets(settings.discoveryFile)
	if _, err := read(); err == nil {
		t.Fatal("a missing state file must read as an error (no promoted movers)")
	}
	err := krdiscovery.WriteState(state, krdiscovery.State{GeneratedAt: time.Now(), Promoted: []krdiscovery.Promoted{
		{Symbol: "034020", NXT: true, Strength: 5.18},
		{Symbol: "105560", Strength: 5.01},
	}})
	if err != nil {
		t.Fatal(err)
	}
	got, err := read()
	want := []kistape.Target{
		{Market: "kr", Symbol: "034020", Venue: "KRX", NXTEligible: true},
		{Market: "kr", Symbol: "105560", Venue: "KRX"},
	}
	if err != nil || !slices.Equal(got, want) {
		t.Fatalf("targets %+v (%v), want %+v", got, err, want)
	}
	if err := krdiscovery.WriteState(state, krdiscovery.State{GeneratedAt: time.Now().Add(-10 * time.Minute), Promoted: []krdiscovery.Promoted{{Symbol: "034020"}}}); err != nil {
		t.Fatal(err)
	}
	if _, err := read(); !errors.Is(err, krdiscovery.ErrStateStale) {
		t.Fatalf("stale state read: %v", err)
	}
	if discoveredTargets("") != nil {
		t.Fatal("no discovery_file must leave the lane without discovered movers")
	}
}

// od-193adbd2f1 / od-3adc89b2bb: the tape's headroom is the [kis_quotes]
// slots configured but not held, with the [books] symbol's book stream
// already owned by the fixed lane.
func TestSessionBudgetQuoteHeadroom(t *testing.T) {
	dir := t.TempDir()
	targets := filepath.Join(dir, "targets.json")
	if err := os.WriteFile(targets, []byte(tapeTestTargets), 0o600); err != nil {
		t.Fatal(err)
	}
	config := append(tapeTestConfig(t, targets), []byte(`
[books]
enabled = true
symbol = "005930"

[kis_quotes]
enabled = true
symbols = ["000660", "005930"]
access_token_source = "redis"
`)...)
	budget := sharedSessionBudget(config, true, true, false, "live")
	if budget == nil || budget.slotsOrNil() == nil {
		t.Fatal("expected a live shared budget")
	}
	if got := budget.quoteHeadroom(); got != 3 {
		t.Fatalf("headroom %d, want 3 (000660 book+trade, 005930 trade)", got)
	}
	if _, err := budget.slots.Admit("H0STCNT0|000660", 2); err != nil {
		t.Fatal(err)
	}
	if got := budget.quoteHeadroom(); got != 2 {
		t.Fatalf("headroom %d after one quote slot is held, want 2", got)
	}
	if got := sharedSessionBudget(tapeTestConfig(t, targets), true, false, false, "live").quoteHeadroom(); got != 0 {
		t.Fatalf("headroom %d without [kis_quotes], want 0", got)
	}
}
