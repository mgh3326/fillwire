package main

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/mgh3326/fillwire/internal/gokis/kis/ws"
	"github.com/mgh3326/fillwire/internal/kistape"
	"github.com/mgh3326/fillwire/internal/krauction"
	"github.com/mgh3326/fillwire/internal/krcandles"
	"github.com/mgh3326/fillwire/internal/ratebudget"
)

func TestAuctionDefaultOff(t *testing.T) {
	settings := resolveKisTapeSettings(tapeTestConfig(t, "/tmp/targets.json"))
	if settings.err != nil || settings.auction.mode != krcandles.ModeOff || settings.auctionErr != nil {
		t.Fatalf("settings %+v", settings)
	}
}

func TestAuctionSettings(t *testing.T) {
	t.Setenv("FILLWIRE_TEST_AUCTION_DSN", "postgres://example.invalid/db")
	t.Setenv("FILLWIRE_TEST_EMPTY", "")
	const cal = "auction_calendar = \"/c\"\n"
	const regs = "auction_registrations = 20\n"
	cases := []struct {
		extra string
		want  string // "" = accepted
	}{
		{"auction = \"shadow\"\nauction_out = \"/x\"\n" + cal + regs, ""},
		{"auction = \"dry\"\n" + cal + regs, ""},
		// dry and shadow may read the universe through a DSN.
		{"auction = \"dry\"\nauction_dsn_env = \"FILLWIRE_TEST_AUCTION_DSN\"\n" + cal + regs, ""},
		{"auction = \"write\"\nauction_dsn_env = \"FILLWIRE_TEST_AUCTION_DSN\"\n" + cal + regs, ""},
		{"auction = \"live\"\n", "auction must be"},
		{"auction = \"dry\"\n" + regs, "auction_calendar"},
		{"auction = \"dry\"\n" + cal, "auction_registrations"},
		{"auction = \"dry\"\n" + cal + "auction_registrations = 41\n", "auction_registrations"},
		{"auction = \"shadow\"\n" + cal + regs, "auction_out"},
		{"auction = \"dry\"\nauction_out = \"/x\"\n" + cal + regs, "auction_out"},
		{"auction = \"write\"\n" + cal + regs, "auction_dsn_env"},
		{"auction = \"write\"\nauction_dsn_env = \"FILLWIRE_TEST_EMPTY\"\n" + cal + regs, "unset"},
		{"auction_out = \"/x\"\n", "need auction"},
		{"auction = true\n", "invalid or unknown auction key"},
		{"auction = \"dry\"\n" + cal + "auction_registrations = \"20\"\n", "invalid or unknown auction key"},
		{"auction_typo = \"x\"\n", "invalid or unknown auction key"},
	}
	for _, tc := range cases {
		settings := resolveKisTapeSettings(minuteBarsConfig(t, "/tmp/targets.json", tc.extra))
		// An auction-writer error never rejects the recorder or the minute
		// writer.
		if settings.err != nil || !settings.enabled || settings.limit != 40 || settings.minuteBarsErr != nil {
			t.Fatalf("%q: tape settings rejected: %+v", tc.extra, settings)
		}
		switch {
		case tc.want == "" && settings.auctionErr != nil:
			t.Fatalf("%q refused: %v", tc.extra, settings.auctionErr)
		case tc.want != "" && (settings.auctionErr == nil || !strings.Contains(settings.auctionErr.Error(), tc.want)):
			t.Fatalf("%q: err %v, want %q", tc.extra, settings.auctionErr, tc.want)
		case tc.want != "" && settings.auction.mode != krcandles.ModeOff:
			t.Fatalf("%q: a rejected auction writer must stay off", tc.extra)
		}
	}
	accepted := resolveKisTapeSettings(minuteBarsConfig(t, "/tmp/targets.json", "auction = \"dry\"\n"+cal+regs))
	if accepted.auction.role != krcandles.DefaultRole || accepted.auction.registrations != 20 {
		t.Fatalf("defaults %+v", accepted.auction)
	}
	targets := filepath.Join(t.TempDir(), "targets.json")
	if err := os.WriteFile(targets, []byte(tapeTestTargets), 0o600); err != nil {
		t.Fatal(err)
	}
	budget := sharedSessionBudget(minuteBarsConfig(t, targets, "auction = \"write\"\n"), true, false, false, "live")
	if budget == nil || budget.slotsOrNil() == nil {
		t.Fatal("a misconfigured auction writer must not drop the shared budget")
	}
}

func TestAuctionTargetsAreTheTapeKRList(t *testing.T) {
	got := auctionTargets([]kistape.Target{
		{Market: kistape.MarketKR, Symbol: "005930", Venue: "KRX"},
		{Market: kistape.MarketUS, Symbol: "AAPL", Venue: "NASD"},
		{Market: kistape.MarketKR, Symbol: "000660", Venue: "KRX"},
		{Market: kistape.MarketKR, Symbol: "005930", Venue: "KRX"},
	})
	if !slices.Equal(got, []string{"005930", "000660"}) {
		t.Fatalf("targets %v", got)
	}
}

func TestAuctionBuildFailuresAreConfiguration(t *testing.T) {
	dir := t.TempDir()
	calendar := filepath.Join(dir, "calendar.json")
	if err := os.WriteFile(calendar, []byte(`{}`), 0o600); err != nil {
		t.Fatal(err)
	}
	slots, _ := ratebudget.NewSlots(10)
	kr := []kistape.Target{{Market: kistape.MarketKR, Symbol: "005930", Venue: "KRX"}}
	for name, tc := range map[string]struct {
		settings auctionSettings
		targets  []kistape.Target
	}{
		"missing calendar": {auctionSettings{mode: krcandles.ModeDry, calendar: filepath.Join(dir, "missing"), registrations: 1}, kr},
		"no KR targets":    {auctionSettings{mode: krcandles.ModeDry, calendar: calendar, registrations: 1}, []kistape.Target{{Market: kistape.MarketUS, Symbol: "AAPL", Venue: "NASD"}}},
		"unwritable out":   {auctionSettings{mode: krcandles.ModeShadow, calendar: calendar, out: filepath.Join(dir, "no", "such", "file"), registrations: 1}, kr},
	} {
		_, _, err := newAuction(context.Background(), tc.settings, tc.targets, slots, nil)
		var config auctionConfigError
		if !errors.As(err, &config) {
			t.Errorf("%s: err %v", name, err)
		}
	}
}

// The serve wiring builds a shadow collector whose Handle accepts the
// session's events; frames outside a window are counted, never written.
func TestAuctionShadowCollectorFromTapeTargets(t *testing.T) {
	dir := t.TempDir()
	calendar := filepath.Join(dir, "calendar.json")
	if err := os.WriteFile(calendar, []byte(`{}`), 0o600); err != nil {
		t.Fatal(err)
	}
	out := filepath.Join(dir, "auction.jsonl")
	slots, _ := ratebudget.NewSlots(10)
	collector, closeAuction, err := newAuction(context.Background(),
		auctionSettings{mode: krcandles.ModeShadow, calendar: calendar, out: out, registrations: 4, role: krcandles.DefaultRole},
		[]kistape.Target{{Market: kistape.MarketKR, Symbol: "005930", Venue: "KRX"}}, slots, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer closeAuction()
	raw, err := os.ReadFile("../../internal/krauction/testdata/h0stanc0_one.txt")
	if err != nil {
		t.Fatal(err)
	}
	collector.Handle(ws.Event{TR: krauction.TRKRX, Raw: raw, ReceivedAt: time.Now()})
	if stats := collector.Stats(); stats.Records != 1 || stats.Unsubscribed != 1 {
		t.Fatalf("stats %+v", stats)
	}
	if info, err := os.Stat(out); err != nil || info.Size() != 0 {
		t.Fatalf("shadow file %v %v", info, err)
	}
}

// Review r4737043435: a writable shadow file the service cannot read keeps
// the auction writer on, starting on a new line.
func TestAuctionShadowFileWritableButUnreadable(t *testing.T) {
	dir := t.TempDir()
	calendar := filepath.Join(dir, "calendar.json")
	if err := os.WriteFile(calendar, []byte(`{}`), 0o600); err != nil {
		t.Fatal(err)
	}
	out := filepath.Join(dir, "auction.jsonl")
	if err := os.WriteFile(out, []byte(`{"partial`), 0o200); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Open(out); err == nil {
		t.Skip("the test user can read a 0200 file (root)")
	}
	slots, _ := ratebudget.NewSlots(10)
	_, closeAuction, err := newAuction(context.Background(),
		auctionSettings{mode: krcandles.ModeShadow, calendar: calendar, out: out, registrations: 4, role: krcandles.DefaultRole},
		[]kistape.Target{{Market: kistape.MarketKR, Symbol: "005930", Venue: "KRX"}}, slots, nil)
	if err != nil {
		t.Fatalf("a writable shadow file was refused: %v", err)
	}
	closeAuction()
}
