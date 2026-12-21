package main

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/mgh3326/fillwire/internal/eventscheduler"
	"github.com/mgh3326/fillwire/internal/krmarketdaily"
	"github.com/mgh3326/fillwire/internal/kst"
)

func TestKRMarketDailyRegistrationDefaultsOff(t *testing.T) {
	scheduler := eventscheduler.NewScheduler(nil, nil, nil)
	off, err := eventscheduler.ParseConfig([]byte(""))
	if err != nil {
		t.Fatal(err)
	}
	specs, closeStore, err := buildKRMarketDailySpecs(context.Background(), off, io.Discard, openKRMarketDailyWriter, scheduler.SetDisabledWithReason)
	if err != nil || len(specs) != 0 {
		t.Fatalf("default registration: %v %v", specs, err)
	}
	closeStore()
	if _, err := eventscheduler.ParseConfig([]byte("[sources.kr_market_daily]\nwrite = true\n")); err == nil {
		t.Fatal("write without enable was accepted")
	}

	calendar := filepath.Join(t.TempDir(), "calendar.json")
	if err := os.WriteFile(calendar, []byte(`{"kr_closed":[]}`), 0600); err != nil {
		t.Fatal(err)
	}
	dry, err := eventscheduler.ParseConfig([]byte(
		"[sources.kr_market_daily]\nenabled = true\ncalendar_file = " + strconv.Quote(calendar) +
			"\ncalendar_from = '2026-01-01'\ncalendar_to = '2026-12-31'\n"))
	if err != nil {
		t.Fatal(err)
	}
	specs, closeStore, err = buildKRMarketDailySpecs(context.Background(), dry, io.Discard, openKRMarketDailyWriter, scheduler.SetDisabledWithReason)
	if err != nil || len(specs) != 3 {
		t.Fatalf("dry registration: %v %v", specs, err)
	}
	defer closeStore()
	for _, spec := range specs {
		source := spec.Source.(*krmarketdaily.Source)
		if spec.Name != "kr_market_daily_"+source.Mode+"_dry_run" {
			t.Fatalf("dry spec shares writer checkpoint identity: %s", spec.Name)
		}
		if !source.Enabled || source.Write || source.SkipBreadth || source.Writer != nil {
			t.Fatalf("dry registration can write: %+v", source)
		}
	}
}

type grantWriter struct {
	krmarketdaily.Writer
	breadthGrant bool
}

func (grantWriter) CheckWriter(context.Context) error                   { return nil }
func (w grantWriter) HasBreadthSlotGrant(context.Context) (bool, error) { return w.breadthGrant, nil }

func TestKRMarketDailyRegistrationWithBreadthGrant(t *testing.T) {
	calendar := filepath.Join(t.TempDir(), "calendar.json")
	if err := os.WriteFile(calendar, []byte(`{"kr_closed":[]}`), 0600); err != nil {
		t.Fatal(err)
	}
	cfg := eventscheduler.RuntimeConfig{KRMarketDaily: eventscheduler.KRMarketDailyConfig{
		Enabled: true, Write: true, CalendarFile: calendar, CalendarFrom: "2026-01-01", CalendarTo: "2026-12-31",
	}}
	for _, granted := range []bool{false, true} {
		opener := func(context.Context, eventscheduler.RuntimeConfig) (krMarketDailyWriter, func(), error) {
			return grantWriter{breadthGrant: granted}, func() {}, nil
		}
		scheduler := eventscheduler.NewScheduler(nil, nil, nil)
		var stderr bytes.Buffer
		specs, closeStore, err := buildKRMarketDailySpecs(context.Background(), cfg, &stderr, opener, scheduler.SetDisabledWithReason)
		if err != nil {
			t.Fatalf("grant=%v: startup failed: %v", granted, err)
		}
		closeStore()
		modes := map[string]bool{}
		for _, spec := range specs {
			source := spec.Source.(*krmarketdaily.Source)
			modes[source.Mode] = source.Write
			if source.SkipBreadth != (!granted && source.Mode == krmarketdaily.Daily) {
				t.Fatalf("grant=%v mode=%s: SkipBreadth=%v", granted, source.Mode, source.SkipBreadth)
			}
		}
		if len(specs) != 3 || !modes[krmarketdaily.Confirm] || !modes[krmarketdaily.Intraday] || !modes[krmarketdaily.Daily] ||
			strings.Contains(stderr.String(), "hk 9652") == granted {
			t.Fatalf("grant=%v: modes=%v startup notice=%q", granted, modes, stderr.String())
		}
		recorder := httptest.NewRecorder()
		scheduler.Health(recorder, httptest.NewRequest(http.MethodGet, "/healthz", nil))
		var health struct {
			Sources map[string]eventscheduler.SourceStatus `json:"sources"`
		}
		if err := json.Unmarshal(recorder.Body.Bytes(), &health); err != nil {
			t.Fatal(err)
		}
		status, exists := health.Sources["kr_market_daily_breadth"]
		if recorder.Code != http.StatusOK || exists == granted ||
			(exists && (status.Enabled || status.State != "disabled" ||
				!strings.Contains(status.DisabledReason, "kr_market_breadth SELECT") ||
				!strings.Contains(stderr.String(), status.DisabledReason))) {
			t.Fatalf("grant=%v: /healthz status=%d body=%s", granted, recorder.Code, recorder.Body)
		}
	}
}

type krDailyCheckpointStore map[string]eventscheduler.Checkpoint

func (s krDailyCheckpointStore) Load(_ context.Context, name string) (eventscheduler.Checkpoint, error) {
	return s[name], nil
}

func (s krDailyCheckpointStore) SaveSuccess(_ context.Context, name string, cursor json.RawMessage, at time.Time) error {
	s[name] = eventscheduler.Checkpoint{Source: name, Cursor: cursor, LastSuccessAt: &at}
	return nil
}

func (s krDailyCheckpointStore) SaveFailure(_ context.Context, name string, cursor json.RawMessage, at time.Time, code string) error {
	s[name] = eventscheduler.Checkpoint{Source: name, Cursor: cursor, LastAttemptAt: &at, LastError: code}
	return nil
}

// SaveDaily mirrors the ordered attempt fields and independent success time
// of eventscheduler.PGStore.SaveDaily.
func (s krDailyCheckpointStore) SaveDaily(_ context.Context, name string, cursor json.RawMessage, at time.Time, code string) (bool, error) {
	stored, exists := s[name]
	if stored.LastAttemptAt != nil && stored.LastAttemptAt.After(at) {
		if code == "" && (stored.LastSuccessAt == nil || stored.LastSuccessAt.Before(at)) {
			stored.LastSuccessAt = &at
			s[name] = stored
		}
		return false, nil
	}
	next := eventscheduler.Checkpoint{Source: name, Cursor: cursor, LastAttemptAt: &at, LastSuccessAt: stored.LastSuccessAt, LastError: code}
	switch {
	case code == "":
		next.LastSuccessAt = &at
	case !exists:
		next.ConsecutiveFailures = 1
	case stored.LastAttemptAt != nil && stored.LastAttemptAt.Equal(at) && stored.LastError != "":
		next.ConsecutiveFailures = stored.ConsecutiveFailures
	default:
		next.ConsecutiveFailures = stored.ConsecutiveFailures + 1
	}
	s[name] = next
	return true, nil
}

func TestKRDailyCheckpointStoreSaveDailyMatchesPG(t *testing.T) {
	ctx := t.Context()
	base := time.Date(2026, 11, 25, 9, 30, 0, 0, time.UTC)
	at := func(minutes int) time.Time { return base.Add(time.Duration(minutes) * time.Minute) }
	store := make(krDailyCheckpointStore)
	save := func(minutes int, code string) bool {
		t.Helper()
		written, err := store.SaveDaily(ctx, "daily", json.RawMessage(`{"n":`+strconv.Itoa(minutes)+`}`), at(minutes), code)
		if err != nil {
			t.Fatal(err)
		}
		return written
	}

	if !save(0, "") {
		t.Fatal("first success rejected")
	}
	if cp := store["daily"]; cp.LastAttemptAt == nil || !cp.LastAttemptAt.Equal(at(0)) || cp.LastSuccessAt == nil || !cp.LastSuccessAt.Equal(at(0)) {
		t.Fatalf("success must record both timestamps: %+v", cp)
	}
	if save(-1, "late") || string(store["daily"].Cursor) != `{"n":0}` {
		t.Fatalf("stale attempt after a success was accepted: %+v", store["daily"])
	}
	if !save(5, "provider") || !save(10, "provider") {
		t.Fatal("failure rejected")
	}
	if cp := store["daily"]; cp.LastSuccessAt == nil || !cp.LastSuccessAt.Equal(at(0)) ||
		!cp.LastAttemptAt.Equal(at(10)) || cp.ConsecutiveFailures != 2 || cp.LastError != "provider" {
		t.Fatalf("failure must keep LastSuccessAt and count: %+v", cp)
	}
	if save(7, "") || save(6, "") {
		t.Fatal("late success replaced the latest attempt")
	}
	if cp := store["daily"]; !cp.LastSuccessAt.Equal(at(7)) || !cp.LastAttemptAt.Equal(at(10)) ||
		cp.LastError != "provider" || cp.ConsecutiveFailures != 2 || string(cp.Cursor) != `{"n":10}` {
		t.Fatalf("late success must advance only LastSuccessAt: %+v", cp)
	}
	if !save(10, "provider") || store["daily"].ConsecutiveFailures != 2 {
		t.Fatalf("a repeated write of one failed attempt counted twice: %+v", store["daily"])
	}
	if !save(15, "") || store["daily"].ConsecutiveFailures != 0 || store["daily"].LastError != "" || !store["daily"].LastSuccessAt.Equal(at(15)) {
		t.Fatalf("success must clear failures: %+v", store["daily"])
	}
	fresh := krDailyCheckpointStore{}
	if _, err := fresh.SaveDaily(ctx, "x", nil, at(0), "boom"); err != nil || fresh["x"].ConsecutiveFailures != 1 || fresh["x"].LastSuccessAt != nil {
		t.Fatalf("first failure must count once and have no success: %+v %v", fresh["x"], err)
	}
}

type krDailyRecoveryProvider struct {
	krmarketdaily.Provider
	breadthRequests []string
	investorCalls   int
	depositCalls    int
}

func (p *krDailyRecoveryProvider) Breadth(_ context.Context, market string) (krmarketdaily.Breadth, error) {
	p.breadthRequests = append(p.breadthRequests, market)
	return krmarketdaily.Breadth{Market: market, Complete: true}, nil
}

func (p *krDailyRecoveryProvider) Investors(context.Context, string, time.Time) ([]krmarketdaily.Group, error) {
	p.investorCalls++
	return []krmarketdaily.Group{{Code: "1000"}}, nil
}

func (p *krDailyRecoveryProvider) Deposits(context.Context) ([]krmarketdaily.Deposit, error) {
	p.depositCalls++
	return []krmarketdaily.Deposit{{Bizdate: "2026-11-24"}}, nil
}

type krDailyRecoveryWriter struct {
	grantWriter
	saved []krmarketdaily.Capture
}

func (w *krDailyRecoveryWriter) Save(_ context.Context, capture krmarketdaily.Capture) error {
	w.saved = append(w.saved, capture)
	return nil
}

// HasSlotBreadth answers like PGStore: both markets must have a receipt in the slot.
func (w *krDailyRecoveryWriter) HasSlotBreadth(_ context.Context, slot time.Time, _ string) (bool, error) {
	seen := map[string]bool{}
	for _, capture := range w.saved {
		for _, row := range capture.Breadth {
			if capture.Slot.Equal(slot) {
				seen[row.Market] = true
			}
		}
	}
	return seen["KOSPI"] && seen["KOSDAQ"], nil
}

const krDailyLegacyName = "kr_market_daily_daily"

var krDailySlot = time.Date(2026, 11, 25, 18, 30, 0, 0, kst.Zone)

type krDailyHarness struct {
	cfg      eventscheduler.RuntimeConfig
	store    krDailyCheckpointStore
	provider *krDailyRecoveryProvider
	writer   *krDailyRecoveryWriter
}

func newKRDailyHarness(t *testing.T) *krDailyHarness {
	t.Helper()
	calendar := filepath.Join(t.TempDir(), "calendar.json")
	if err := os.WriteFile(calendar, []byte(`{"kr_closed":[]}`), 0600); err != nil {
		t.Fatal(err)
	}
	return &krDailyHarness{
		cfg: eventscheduler.RuntimeConfig{KRMarketDaily: eventscheduler.KRMarketDailyConfig{
			Enabled: true, Write: true, CalendarFile: calendar, CalendarFrom: "2026-01-01", CalendarTo: "2026-12-31",
		}},
		store: make(krDailyCheckpointStore), provider: &krDailyRecoveryProvider{}, writer: &krDailyRecoveryWriter{},
	}
}

// restart starts the scheduler at a given time and grant state, runs the daily
// spec until it is idle and returns that spec's name and checkpoint.
// It must run inside a synctest bubble.
func (h *krDailyHarness) restart(t *testing.T, at time.Time, grant bool) (string, eventscheduler.Checkpoint) {
	t.Helper()
	clock := func() time.Time { return at }
	scheduler := eventscheduler.NewScheduler(h.store, nil, clock)
	h.writer.breadthGrant = grant
	opener := func(context.Context, eventscheduler.RuntimeConfig) (krMarketDailyWriter, func(), error) {
		return h.writer, func() {}, nil
	}
	specs, closeStore, err := buildKRMarketDailySpecs(t.Context(), h.cfg, io.Discard, opener, scheduler.SetDisabledWithReason)
	if err != nil {
		t.Fatal(err)
	}
	defer closeStore()
	for _, spec := range specs {
		source := spec.Source.(*krmarketdaily.Source)
		if source.Mode != krmarketdaily.Daily {
			continue
		}
		source.Provider, source.Clock = h.provider, clock
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan struct{})
		go func() {
			defer close(done)
			scheduler.Run(ctx, []eventscheduler.Spec{spec})
		}()
		synctest.Wait()
		cancel()
		<-done
		return spec.Name, h.store[spec.Name]
	}
	t.Fatal("daily spec missing")
	return "", eventscheduler.Checkpoint{}
}

func TestKRMarketDailyRecoversBreadthAfterGrant(t *testing.T) {
	for _, tc := range []struct {
		name  string
		delay time.Duration
		want  int
	}{
		{name: "open_slot", delay: 5 * time.Minute, want: 1},
		{name: "closed_slot", delay: 15 * time.Minute},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				h := newKRDailyHarness(t)
				slot, store, provider, writer := krDailySlot, h.store, h.provider, h.writer
				noGrantName, checkpoint := h.restart(t, slot, false)
				if len(writer.saved) != 1 || len(provider.breadthRequests) != 0 ||
					len(writer.saved[0].Investors) != 2 || len(writer.saved[0].Deposits) != 1 ||
					checkpoint.LastSuccessAt == nil || !checkpoint.LastSuccessAt.Equal(slot) {
					t.Fatalf("18:30 run without grant: saves=%+v requests=%v checkpoint=%+v", writer.saved, provider.breadthRequests, checkpoint)
				}
				h.restart(t, slot.Add(time.Minute), false)
				if len(writer.saved) != 1 {
					t.Fatalf("restart without grant wrote the same slot again: %+v", writer.saved)
				}

				recoveredAt := slot.Add(tc.delay)
				grantName, checkpoint := h.restart(t, recoveredAt, true)
				if len(writer.saved) != 1+tc.want || len(provider.breadthRequests) != 2*tc.want {
					t.Fatalf("restart at %s: saves=%d breadth requests=%v, want %d saves and %d breadth requests",
						recoveredAt, len(writer.saved), provider.breadthRequests, 1+tc.want, 2*tc.want)
				}
				// Runs without breadth keep the name the base release used, so a
				// completion saved by either binary is found after an upgrade.
				if noGrantName != krDailyLegacyName || grantName == krDailyLegacyName {
					t.Fatalf("unexpected checkpoint names: without grant=%q with grant=%q", noGrantName, grantName)
				}
				if _, ok := store[krDailyLegacyName]; !ok {
					t.Fatalf("run without grant left no %s checkpoint: %v", krDailyLegacyName, store)
				}
				if tc.want == 0 {
					return
				}
				recovered := writer.saved[1]
				if !recovered.Slot.Equal(slot) || len(recovered.Breadth) != 2 ||
					checkpoint.LastSuccessAt == nil || !checkpoint.LastSuccessAt.Equal(recoveredAt) {
					t.Fatalf("recovered capture=%+v checkpoint=%+v", recovered, checkpoint)
				}
				for i, market := range []string{"KOSPI", "KOSDAQ"} {
					row := recovered.Breadth[i]
					if row.Market != market || row.Label != "after_close" || !row.ObservedAt.Equal(recoveredAt) {
						t.Fatalf("recovered breadth for %s: %+v", market, row)
					}
				}

				h.restart(t, recoveredAt.Add(time.Minute), true)
				if len(writer.saved) != 2 || len(provider.breadthRequests) != 2 {
					t.Fatalf("restart with grant repeated collection: saves=%d breadth requests=%v", len(writer.saved), provider.breadthRequests)
				}
			})
		})
	}
}

// legacyCompletedCheckpoint is what the base release left under the shared
// name after it finished the 18:30 slot. It is written out literally so the
// fixture does not follow the current checkpoint naming.
func legacyCompletedCheckpoint(slot time.Time) eventscheduler.Checkpoint {
	cursor, _ := json.Marshal(map[string]any{"slot": slot.UTC(), "attempts": 1, "last_attempt": slot.UTC(), "completed": true})
	at := slot.UTC()
	return eventscheduler.Checkpoint{Source: krDailyLegacyName, Cursor: cursor, LastAttemptAt: &at, LastSuccessAt: &at}
}

func breadthReceipts(slot time.Time, markets ...string) krmarketdaily.Capture {
	capture := krmarketdaily.Capture{Mode: krmarketdaily.Daily, Slot: slot}
	for _, market := range markets {
		capture.Breadth = append(capture.Breadth, krmarketdaily.Breadth{Market: market, ObservedAt: slot.Add(time.Second)})
	}
	return capture
}

// TestKRMarketDailyUpgradeKeepsLegacyCompletion covers an upgrade at 18:35 over
// a slot that the base release already completed under kr_market_daily_daily.
func TestKRMarketDailyUpgradeKeepsLegacyCompletion(t *testing.T) {
	for _, tc := range []struct {
		name     string
		grant    bool
		receipts []string
		// provider requests expected for the open slot after the upgrade
		wantInvestors, wantDeposits, wantBreadth, wantSaves int
	}{
		{name: "without_grant_completed_slot", grant: false},
		{name: "with_grant_both_receipts_present", grant: true, receipts: []string{"KOSPI", "KOSDAQ"}},
		{name: "with_grant_one_receipt_missing", grant: true, receipts: []string{"KOSPI"}, wantInvestors: 2, wantDeposits: 1, wantBreadth: 2, wantSaves: 1},
		{name: "with_grant_no_receipts", grant: true, wantInvestors: 2, wantDeposits: 1, wantBreadth: 2, wantSaves: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				h := newKRDailyHarness(t)
				slot := krDailySlot
				h.store[krDailyLegacyName] = legacyCompletedCheckpoint(slot)
				if len(tc.receipts) > 0 {
					h.writer.saved = append(h.writer.saved, breadthReceipts(slot, tc.receipts...))
				}
				before := len(h.writer.saved)

				at := slot.Add(5 * time.Minute)
				name, checkpoint := h.restart(t, at, tc.grant)
				if h.provider.investorCalls != tc.wantInvestors || h.provider.depositCalls != tc.wantDeposits ||
					len(h.provider.breadthRequests) != tc.wantBreadth || len(h.writer.saved)-before != tc.wantSaves {
					t.Fatalf("upgrade at %s: investor requests=%d deposit requests=%d breadth requests=%v saves=%d, want %d/%d/%d/%d",
						at, h.provider.investorCalls, h.provider.depositCalls, h.provider.breadthRequests,
						len(h.writer.saved)-before, tc.wantInvestors, tc.wantDeposits, tc.wantBreadth, tc.wantSaves)
				}
				if tc.grant && (name == krDailyLegacyName || checkpoint.LastSuccessAt == nil || !checkpoint.LastSuccessAt.Equal(at)) {
					t.Fatalf("slot not recorded complete under the new name: %q %+v", name, checkpoint)
				}
				h.restart(t, at.Add(time.Minute), tc.grant)
				if h.provider.investorCalls != tc.wantInvestors || h.provider.depositCalls != tc.wantDeposits ||
					len(h.provider.breadthRequests) != tc.wantBreadth || len(h.writer.saved)-before != tc.wantSaves {
					t.Fatalf("a restart repeated the slot: investors=%d deposits=%d breadth=%v saves=%d",
						h.provider.investorCalls, h.provider.depositCalls, h.provider.breadthRequests, len(h.writer.saved)-before)
				}
			})
		})
	}
}
