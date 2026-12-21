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

func (s krDailyCheckpointStore) SaveDaily(ctx context.Context, name string, cursor json.RawMessage, at time.Time, code string) (bool, error) {
	if previous := s[name].LastAttemptAt; previous != nil && previous.After(at) {
		return false, nil
	}
	if code == "" {
		return true, s.SaveSuccess(ctx, name, cursor, at)
	}
	return true, s.SaveFailure(ctx, name, cursor, at, code)
}

type krDailyRecoveryProvider struct {
	krmarketdaily.Provider
	breadthRequests []string
}

func (p *krDailyRecoveryProvider) Breadth(_ context.Context, market string) (krmarketdaily.Breadth, error) {
	p.breadthRequests = append(p.breadthRequests, market)
	return krmarketdaily.Breadth{Market: market, Complete: true}, nil
}

func (*krDailyRecoveryProvider) Investors(context.Context, string, time.Time) ([]krmarketdaily.Group, error) {
	return []krmarketdaily.Group{{Code: "1000"}}, nil
}

func (*krDailyRecoveryProvider) Deposits(context.Context) ([]krmarketdaily.Deposit, error) {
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

func TestKRMarketDailyRecoversBreadthAfterGrant(t *testing.T) {
	calendar := filepath.Join(t.TempDir(), "calendar.json")
	if err := os.WriteFile(calendar, []byte(`{"kr_closed":[]}`), 0600); err != nil {
		t.Fatal(err)
	}
	cfg := eventscheduler.RuntimeConfig{KRMarketDaily: eventscheduler.KRMarketDailyConfig{
		Enabled: true, Write: true, CalendarFile: calendar, CalendarFrom: "2026-01-01", CalendarTo: "2026-12-31",
	}}
	slot := time.Date(2026, 11, 25, 18, 30, 0, 0, kst.Zone)

	for _, tc := range []struct {
		name   string
		delay  time.Duration
		want   int
		legacy bool
	}{
		{name: "open_slot", delay: 5 * time.Minute, want: 1},
		{name: "closed_slot", delay: 15 * time.Minute},
		{name: "legacy_open_slot", delay: 5 * time.Minute, want: 1, legacy: true},
		{name: "legacy_closed_slot", delay: 15 * time.Minute, legacy: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				store := make(krDailyCheckpointStore)
				provider := &krDailyRecoveryProvider{}
				writer := &krDailyRecoveryWriter{}
				restart := func(at time.Time, grant bool) (string, eventscheduler.Checkpoint) {
					t.Helper()
					clock := func() time.Time { return at }
					scheduler := eventscheduler.NewScheduler(store, nil, clock)
					writer.breadthGrant = grant
					opener := func(context.Context, eventscheduler.RuntimeConfig) (krMarketDailyWriter, func(), error) {
						return writer, func() {}, nil
					}
					specs, closeStore, err := buildKRMarketDailySpecs(t.Context(), cfg, io.Discard, opener, scheduler.SetDisabledWithReason)
					if err != nil {
						t.Fatal(err)
					}
					defer closeStore()
					for _, spec := range specs {
						source := spec.Source.(*krmarketdaily.Source)
						if source.Mode != krmarketdaily.Daily {
							continue
						}
						source.Provider, source.Clock = provider, clock
						ctx, cancel := context.WithCancel(t.Context())
						done := make(chan struct{})
						go func() {
							defer close(done)
							scheduler.Run(ctx, []eventscheduler.Spec{spec})
						}()
						synctest.Wait()
						cancel()
						<-done
						return spec.Name, store[spec.Name]
					}
					t.Fatal("daily spec missing")
					return "", eventscheduler.Checkpoint{}
				}

				const legacyName = "kr_market_daily_daily"
				noGrantName, checkpoint := restart(slot, false)
				if len(writer.saved) != 1 || len(provider.breadthRequests) != 0 ||
					len(writer.saved[0].Investors) != 2 || len(writer.saved[0].Deposits) != 1 ||
					checkpoint.LastSuccessAt == nil || !checkpoint.LastSuccessAt.Equal(slot) {
					t.Fatalf("18:30 run without grant: saves=%+v requests=%v checkpoint=%+v", writer.saved, provider.breadthRequests, checkpoint)
				}
				restart(slot.Add(time.Minute), false)
				if len(writer.saved) != 1 {
					t.Fatalf("restart without grant wrote the same slot again: %+v", writer.saved)
				}
				if tc.legacy {
					// Before the split, a run without breadth recorded this
					// same completion under the shared name.
					checkpoint.Source = legacyName
					store[legacyName] = checkpoint
					delete(store, noGrantName)
				}

				recoveredAt := slot.Add(tc.delay)
				grantName, checkpoint := restart(recoveredAt, true)
				if len(writer.saved) != 1+tc.want || len(provider.breadthRequests) != 2*tc.want {
					t.Fatalf("restart at %s: saves=%d breadth requests=%v, want %d saves and %d breadth requests",
						recoveredAt, len(writer.saved), provider.breadthRequests, 1+tc.want, 2*tc.want)
				}
				if noGrantName == grantName || grantName == legacyName {
					t.Fatalf("unexpected checkpoint names: without grant=%q with grant=%q", noGrantName, grantName)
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

				restart(recoveredAt.Add(time.Minute), true)
				if len(writer.saved) != 2 || len(provider.breadthRequests) != 2 {
					t.Fatalf("restart with grant repeated collection: saves=%d breadth requests=%v", len(writer.saved), provider.breadthRequests)
				}
			})
		})
	}
}
