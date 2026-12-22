package eventscheduler

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/mgh3326/fillwire/internal/krtradingflags"
)

type memStore struct {
	mu        sync.Mutex
	cps       map[string]Checkpoint
	loadErr   error
	saveErr   error
	successes int
	failures  int
}

func newMemStore() *memStore { return &memStore{cps: map[string]Checkpoint{}} }

func (m *memStore) Load(_ context.Context, source string) (Checkpoint, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.loadErr != nil {
		return Checkpoint{}, m.loadErr
	}
	cp, ok := m.cps[source]
	if !ok {
		return Checkpoint{Source: source, Cursor: json.RawMessage(`{}`)}, nil
	}
	cp.Cursor = append(json.RawMessage(nil), cp.Cursor...)
	return cp, nil
}

func (m *memStore) SaveSuccess(_ context.Context, source string, cursor json.RawMessage, attemptAt time.Time) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.saveErr != nil {
		return m.saveErr
	}
	m.successes++
	m.cps[source] = Checkpoint{Source: source, Cursor: append(json.RawMessage(nil), cursor...),
		LastAttemptAt: new(attemptAt), LastSuccessAt: new(attemptAt)}
	return nil
}

func (m *memStore) SaveFailure(_ context.Context, source string, cursor json.RawMessage, attemptAt time.Time, code string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.saveErr != nil {
		return m.saveErr
	}
	m.failures++
	cp := m.cps[source]
	cp.Source = source
	cp.Cursor = append(json.RawMessage(nil), cursor...)
	cp.LastAttemptAt = new(attemptAt)
	cp.LastError = code
	cp.ConsecutiveFailures++
	m.cps[source] = cp
	return nil
}

type codedError struct{ code string }

func (e *codedError) Error() string { return "coded: " + e.code }
func (e *codedError) Code() string  { return e.code }

type scriptedSource struct {
	mu      sync.Mutex
	polls   int
	input   json.RawMessage
	cursor  json.RawMessage
	summary any
	err     error
	onPoll  func(polls int)
}

func (s *scriptedSource) Poll(_ context.Context, cursor json.RawMessage) (json.RawMessage, any, error) {
	s.mu.Lock()
	s.polls++
	s.input = append(json.RawMessage(nil), cursor...)
	count := s.polls
	s.mu.Unlock()
	if s.onPoll != nil {
		s.onPoll(count)
	}
	return s.cursor, s.summary, s.err
}

func TestRunCycleCarriesDailySourceCursorAcrossSlots(t *testing.T) {
	oldSlot := time.Date(2026, 12, 21, 7, 0, 0, 0, time.UTC)
	newSlot := oldSlot.Add(24 * time.Hour)
	oldSourceCursor := json.RawMessage(`{"position":2000}`)
	oldRecord := dailyState{Slot: oldSlot, Attempts: 2, Completed: true, SourceCursor: oldSourceCursor}
	encoded, err := json.Marshal(oldRecord)
	if err != nil {
		t.Fatal(err)
	}
	store := newMemStore()
	store.cps["daily"] = Checkpoint{Source: "daily", Cursor: encoded}
	scheduler := NewScheduler(store, nil, func() time.Time { return newSlot })
	state := nextDailyState(oldRecord, newSlot)
	source := &scriptedSource{cursor: json.RawMessage(`{"position":4000}`)}
	scheduler.runCycle(t.Context(), Spec{Name: "daily", Source: source}, &state)
	if string(source.input) != string(oldSourceCursor) {
		t.Fatalf("second slot poll cursor=%s, want %s", source.input, oldSourceCursor)
	}
	checkpoint, err := store.Load(t.Context(), "daily")
	if err != nil {
		t.Fatal(err)
	}
	var saved dailyState
	if err := json.Unmarshal(checkpoint.Cursor, &saved); err != nil || !saved.Slot.Equal(newSlot) || !saved.Completed || string(saved.SourceCursor) != string(source.cursor) {
		t.Fatalf("second slot checkpoint=%+v err=%v", saved, err)
	}
}

func TestCycleSavesCursorOnSuccessAndFailure(t *testing.T) {
	store := newMemStore()
	clockTime := time.Date(2026, 12, 21, 1, 0, 0, 0, time.UTC)
	scheduler := NewScheduler(store, nil, func() time.Time { return clockTime })
	scheduler.register("crypto_notices")
	source := &scriptedSource{cursor: json.RawMessage(`{"newest":"88001"}`), summary: map[string]int{"inserted": 2}}
	spec := Spec{Name: "crypto_notices", Interval: time.Minute, Source: source}
	scheduler.cycle(context.Background(), spec)
	if store.successes != 1 || store.failures != 0 {
		t.Fatalf("successes %d failures %d", store.successes, store.failures)
	}
	cp, _ := store.Load(context.Background(), "crypto_notices")
	if string(cp.Cursor) != `{"newest":"88001"}` {
		t.Fatalf("cursor %s", cp.Cursor)
	}
	scheduler.mu.Lock()
	status := *scheduler.statuses["crypto_notices"]
	scheduler.mu.Unlock()
	if status.LastError != "" || status.ConsecutiveFailures != 0 || status.LastSuccessAt == nil || !status.LastSuccessAt.Equal(clockTime) {
		t.Fatalf("status %+v", status)
	}

	source.err = &codedError{code: "http_5xx"}
	source.cursor = json.RawMessage(`{"newest":"88002"}`)
	clockTime = clockTime.Add(time.Minute)
	scheduler.cycle(context.Background(), spec)
	if store.failures != 1 {
		t.Fatalf("failures %d", store.failures)
	}
	cp, _ = store.Load(context.Background(), "crypto_notices")
	if cp.ConsecutiveFailures != 1 || cp.LastError != "http_5xx" || string(cp.Cursor) != `{"newest":"88002"}` {
		t.Fatalf("failure checkpoint %+v", cp)
	}
	if cp.LastSuccessAt == nil || !cp.LastSuccessAt.Equal(clockTime.Add(-time.Minute)) {
		t.Fatalf("last success changed %+v", cp.LastSuccessAt)
	}
	scheduler.mu.Lock()
	status = *scheduler.statuses["crypto_notices"]
	scheduler.mu.Unlock()
	if status.LastError != "http_5xx" || status.ConsecutiveFailures != 1 {
		t.Fatalf("failure status %+v", status)
	}
}

func TestCycleKeepsPreviousCursorWhenFailureReturnsNone(t *testing.T) {
	store := newMemStore()
	store.cps["crypto_notices"] = Checkpoint{Source: "crypto_notices", Cursor: json.RawMessage(`{"keep":"yes"}`)}
	scheduler := NewScheduler(store, nil, nil)
	scheduler.register("crypto_notices")
	source := &scriptedSource{err: &codedError{code: "timeout"}}
	scheduler.cycle(context.Background(), Spec{Name: "crypto_notices", Interval: time.Minute, Source: source})
	cp := store.cps["crypto_notices"]
	if string(cp.Cursor) != `{"keep":"yes"}` {
		t.Fatalf("cursor lost %s", cp.Cursor)
	}
}

func TestCycleCheckpointLoadAndSaveFailures(t *testing.T) {
	store := newMemStore()
	scheduler := NewScheduler(store, nil, nil)
	scheduler.register("crypto_notices")
	source := &scriptedSource{cursor: json.RawMessage(`{"a":1}`)}
	store.loadErr = errors.New("read failed")
	scheduler.cycle(context.Background(), Spec{Name: "crypto_notices", Interval: time.Minute, Source: source})
	if source.polls != 0 {
		t.Fatal("polled without a checkpoint read")
	}
	scheduler.mu.Lock()
	status := *scheduler.statuses["crypto_notices"]
	scheduler.mu.Unlock()
	if status.LastError != "checkpoint_load" || status.ConsecutiveFailures != 1 {
		t.Fatalf("load failure status %+v", status)
	}
	store.loadErr = nil
	store.saveErr = errors.New("write failed")
	scheduler.cycle(context.Background(), Spec{Name: "crypto_notices", Interval: time.Minute, Source: source})
	if source.polls != 1 {
		t.Fatalf("polls %d", source.polls)
	}
	scheduler.mu.Lock()
	status = *scheduler.statuses["crypto_notices"]
	scheduler.mu.Unlock()
	if status.LastError != "checkpoint_save" || status.ConsecutiveFailures != 2 {
		t.Fatalf("save failure status %+v", status)
	}
}

func TestHealthReportsDisabledRunningAndStopped(t *testing.T) {
	store := newMemStore()
	scheduler := NewScheduler(store, nil, nil)
	scheduler.SetDisabled("crypto_notices")
	recorder := httptest.NewRecorder()
	scheduler.Health(recorder, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	if recorder.Code != http.StatusOK {
		t.Fatalf("disabled health code %d", recorder.Code)
	}
	var body struct {
		Sources map[string]SourceStatus `json:"sources"`
	}
	if err := json.Unmarshal(recorder.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if body.Sources["crypto_notices"].State != "disabled" || body.Sources["crypto_notices"].Enabled {
		t.Fatalf("disabled body %+v", body)
	}

	polled := make(chan struct{}, 1)
	source := &scriptedSource{onPoll: func(int) {
		select {
		case polled <- struct{}{}:
		default:
		}
	}}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		scheduler.Run(ctx, []Spec{{Name: "crypto_notices", Interval: 5 * time.Millisecond, Source: source}})
		close(done)
	}()
	select {
	case <-polled:
	case <-time.After(2 * time.Second):
		t.Fatal("source did not poll")
	}
	recorder = httptest.NewRecorder()
	scheduler.Health(recorder, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	if recorder.Code != http.StatusOK {
		t.Fatalf("running health code %d body %s", recorder.Code, recorder.Body.String())
	}
	cancel()
	<-done
	recorder = httptest.NewRecorder()
	scheduler.Health(recorder, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	if recorder.Code != http.StatusServiceUnavailable {
		t.Fatalf("stopped health code %d", recorder.Code)
	}
}

type scheduledTestSource struct {
	scriptedSource
	scheduleCalled chan struct{}
	scheduleOnce   sync.Once
	slot           time.Time
}

func (s *scheduledTestSource) NextPoll(after time.Time) time.Time {
	s.scheduleOnce.Do(func() { close(s.scheduleCalled) })
	day := 24 * time.Hour
	wholeDays := after.UTC().Truncate(day).Sub(s.slot.UTC().Truncate(day)) / day
	candidate := s.slot.Add(wholeDays * day)
	if !candidate.After(after) {
		candidate = candidate.Add(day)
	}
	return candidate
}

func TestScheduledSourceDoesNotPollAtStartup(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	store := newMemStore()
	now := time.Date(2026, 12, 21, 4, 0, 0, 0, time.UTC)
	source := &scheduledTestSource{scheduleCalled: make(chan struct{}), slot: now.Add(time.Hour)}
	scheduler := NewScheduler(store, nil, func() time.Time { return now })
	done := make(chan struct{})
	go func() {
		defer close(done)
		scheduler.Run(ctx, []Spec{{Name: "daily", Source: source}})
	}()
	select {
	case <-source.scheduleCalled:
	case <-time.After(time.Second):
		t.Fatal("scheduled slot was not requested")
	}
	cancel()
	<-done
	if source.polls != 0 || store.successes != 0 || store.failures != 0 {
		t.Fatalf("startup ran a cycle: polls=%d successes=%d failures=%d", source.polls, store.successes, store.failures)
	}
}

func TestScheduledSourceRecoversRecentlyMissedSlot(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	slot := time.Date(2026, 12, 21, 21, 15, 0, 0, time.UTC)
	now := slot.Add(time.Minute)
	store := newMemStore()
	source := &scheduledTestSource{
		slot: slot, scheduleCalled: make(chan struct{}),
		scriptedSource: scriptedSource{onPoll: func(int) { cancel() }},
	}
	scheduler := NewScheduler(store, nil, func() time.Time { return now })
	done := make(chan struct{})
	go func() {
		defer close(done)
		scheduler.Run(ctx, []Spec{{Name: "daily", Source: source}})
	}()
	select {
	case <-done:
	case <-time.After(time.Second):
		cancel()
		<-done
		t.Fatal("missed daily slot was not recovered")
	}
	if source.polls != 1 {
		t.Fatalf("polls=%d, want one catch-up attempt", source.polls)
	}
}

// A dry-run that completed today's slot must not satisfy the write-mode
// checkpoint after an operator promotes the same source to write=true.
// Names mirror investorflow.CheckpointName(false) and CheckpointName(true).
func TestDryRunCompletionDoesNotSatisfyWriteSlotAfterPromotion(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	slot := time.Date(2026, 12, 21, 9, 10, 0, 0, time.UTC) // 18:10 KST
	now := slot.Add(time.Minute)
	store := newMemStore()
	store.cps["kr_investor_flow_dry_run"] = Checkpoint{
		Source: "kr_investor_flow_dry_run", LastAttemptAt: new(slot), LastSuccessAt: new(slot),
		Cursor: json.RawMessage(`{"slot":"2026-12-21T09:10:00Z","attempts":1,"completed":true}`),
	}
	source := &scheduledTestSource{
		slot: slot, scheduleCalled: make(chan struct{}),
		scriptedSource: scriptedSource{onPoll: func(int) { cancel() }},
	}
	scheduler := NewScheduler(store, nil, func() time.Time { return now })
	done := make(chan struct{})
	go func() {
		defer close(done)
		scheduler.Run(ctx, []Spec{{Name: "kr_investor_flow_write", Source: source}})
	}()
	select {
	case <-done:
	case <-time.After(time.Second):
		cancel()
		<-done
		t.Fatal("write-mode slot was skipped because dry-run completed")
	}
	if source.polls != 1 {
		t.Fatalf("write polls=%d, want the same-day write slot to run once", source.polls)
	}
}

func TestDailyStartupRestoresHealthWithoutRepolling(t *testing.T) {
	slot := time.Date(2026, 12, 21, 21, 15, 0, 0, time.UTC)
	now := slot.Add(time.Minute)
	for _, failed := range []bool{false, true} {
		store := newMemStore()
		cp := Checkpoint{
			Source: "daily", LastAttemptAt: new(slot), LastSuccessAt: new(slot),
			Cursor: json.RawMessage(`{"slot":"2026-12-21T21:15:00Z","attempts":1,"completed":true}`),
		}
		if failed {
			cp.LastSuccessAt = new(slot.Add(-24 * time.Hour))
			cp.LastError, cp.ConsecutiveFailures = "provider_failed", 2
			cp.Cursor = json.RawMessage(`{"slot":"2026-12-21T21:15:00Z","attempts":2,"completed":false}`)
		}
		store.cps["daily"] = cp
		ctx, cancel := context.WithCancel(t.Context())
		source := &scheduledTestSource{slot: slot, scheduleCalled: make(chan struct{})}
		scheduler := NewScheduler(store, nil, func() time.Time { return now })
		done := make(chan struct{})
		go func() {
			defer close(done)
			scheduler.Run(ctx, []Spec{{Name: "daily", Source: source}})
		}()
		select {
		case <-source.scheduleCalled:
		case <-time.After(time.Second):
			cancel()
			<-done
			t.Fatal("source did not load checkpoint")
		}
		cancel()
		<-done
		resp := httptest.NewRecorder()
		scheduler.Health(resp, nil)
		var document struct{ Sources map[string]SourceStatus }
		if err := json.Unmarshal(resp.Body.Bytes(), &document); err != nil {
			t.Fatal(err)
		}
		status := document.Sources["daily"]
		if source.polls != 0 || status.LastSuccessAt == nil || !status.LastSuccessAt.Equal(*cp.LastSuccessAt) ||
			status.LastAttemptAt == nil || !status.LastAttemptAt.Equal(*cp.LastAttemptAt) ||
			status.LastError != cp.LastError || status.ConsecutiveFailures != cp.ConsecutiveFailures ||
			string(status.Cursor) != string(cp.Cursor) {
			t.Fatalf("failed=%v polls=%d health=%+v checkpoint=%+v", failed, source.polls, status, cp)
		}
	}
}

type skipTestSummary struct{ reason string }

func (s skipTestSummary) SkipReason() string { return s.reason }

func TestSkippedPollPreservesLastSuccessErrorAndFailures(t *testing.T) {
	store := newMemStore()
	clockTime := time.Date(2026, 12, 21, 1, 0, 0, 0, time.UTC)
	scheduler := NewScheduler(store, nil, func() time.Time { return clockTime })
	name := "kr_trading_flags_naver_intraday"
	scheduler.register(name)
	source := &scriptedSource{cursor: json.RawMessage(`{"last_success_at":"2026-12-21T01:00:00Z"}`), summary: map[string]int{"written": 3}}
	spec := Spec{Name: name, Interval: time.Minute, Source: source}
	scheduler.cycle(context.Background(), spec)
	successAt := clockTime
	if store.successes != 1 || store.failures != 0 {
		t.Fatalf("successes %d failures %d", store.successes, store.failures)
	}

	clockTime = clockTime.Add(time.Minute)
	source.err = &codedError{code: "http_5xx"}
	source.summary = map[string]int{"failed": 1}
	scheduler.cycle(context.Background(), spec)
	if store.failures != 1 {
		t.Fatalf("failures %d", store.failures)
	}

	clockTime = clockTime.Add(time.Minute)
	source.err = nil
	source.cursor = nil
	source.summary = skipTestSummary{reason: "outside_window"}
	scheduler.cycle(context.Background(), spec)
	if store.successes != 1 || store.failures != 1 {
		t.Fatalf("skip wrote a checkpoint: successes %d failures %d", store.successes, store.failures)
	}
	cp, _ := store.Load(context.Background(), name)
	if string(cp.Cursor) != `{"last_success_at":"2026-12-21T01:00:00Z"}` || cp.LastError != "http_5xx" || cp.ConsecutiveFailures != 1 {
		t.Fatalf("checkpoint after skip %+v", cp)
	}
	scheduler.mu.Lock()
	status := *scheduler.statuses[name]
	scheduler.mu.Unlock()
	if status.LastSuccessAt == nil || !status.LastSuccessAt.Equal(successAt) || status.LastError != "http_5xx" || status.ConsecutiveFailures != 1 {
		t.Fatalf("skip cleared the last real cycle: %+v", status)
	}
	if status.LastAttemptAt == nil || !status.LastAttemptAt.Equal(clockTime) {
		t.Fatalf("skip did not record the attempt: %+v", status)
	}
	if skip, ok := status.LastSummary.(skipTestSummary); !ok || skip.reason != "outside_window" {
		t.Fatalf("skip summary %+v", status.LastSummary)
	}
}

func TestSkipWithoutPriorSuccessWritesNoCheckpoint(t *testing.T) {
	store := newMemStore()
	clockTime := time.Date(2026, 12, 21, 22, 0, 0, 0, time.UTC)
	scheduler := NewScheduler(store, nil, func() time.Time { return clockTime })
	name := "kr_trading_flags_kis_master"
	scheduler.register(name)
	source := &scriptedSource{summary: skipTestSummary{reason: "before_window"}}
	scheduler.cycle(context.Background(), Spec{Name: name, Interval: time.Hour, Source: source})
	if store.successes != 0 || store.failures != 0 || len(store.cps) != 0 {
		t.Fatalf("skip wrote a checkpoint: %+v", store.cps)
	}
	scheduler.mu.Lock()
	status := *scheduler.statuses[name]
	scheduler.mu.Unlock()
	if status.LastSuccessAt != nil || status.LastError != "" || status.ConsecutiveFailures != 0 ||
		status.LastAttemptAt == nil || !status.LastAttemptAt.Equal(clockTime) {
		t.Fatalf("status after first-cycle skip %+v", status)
	}
}

type failingNaverFetcher struct{ calls int }

func (f *failingNaverFetcher) KISMasterZip(context.Context, string) ([]byte, error) {
	return nil, errors.New("unused")
}

func (f *failingNaverFetcher) NaverStatus(context.Context, int) ([]byte, error) {
	f.calls++
	return nil, &krtradingflags.Error{Kind: krtradingflags.KindHTTP, Reason: "http_5xx", Message: "provider returned HTTP 503"}
}

func TestKRFlagsFailedPollThenOutOfWindowSkipKeepsError(t *testing.T) {
	store := newMemStore()
	clockTime := time.Date(2026, 12, 21, 0, 0, 0, 0, time.UTC) // 09:00 KST, inside the Naver window
	clock := func() time.Time { return clockTime }
	scheduler := NewScheduler(store, nil, clock)
	name := krtradingflags.SourceNameNaverIntraday
	scheduler.register(name)
	fetcher := &failingNaverFetcher{}
	source := krtradingflags.NewNaverIntradaySource(fetcher, nil, 0, clock, nil)
	spec := Spec{Name: name, Interval: 10 * time.Minute, Source: source}

	scheduler.cycle(context.Background(), spec)
	if fetcher.calls != 1 || store.failures != 1 || store.successes != 0 {
		t.Fatalf("failed poll calls=%d failures=%d successes=%d", fetcher.calls, store.failures, store.successes)
	}
	// 16:30 KST is outside the Naver window: the skip must not look like a
	// successful sync or clear the failure.
	clockTime = time.Date(2026, 12, 21, 7, 30, 0, 0, time.UTC)
	scheduler.cycle(context.Background(), spec)
	if fetcher.calls != 1 || store.failures != 1 || store.successes != 0 {
		t.Fatalf("skip poll calls=%d failures=%d successes=%d", fetcher.calls, store.failures, store.successes)
	}
	scheduler.mu.Lock()
	status := *scheduler.statuses[name]
	scheduler.mu.Unlock()
	if status.LastSuccessAt != nil || status.LastError != "http_5xx" || status.ConsecutiveFailures != 1 {
		t.Fatalf("skip cleared the failed cycle: %+v", status)
	}
	skip, ok := status.LastSummary.(krtradingflags.SkipSummary)
	if !ok || skip.Skipped != "outside_window" {
		t.Fatalf("skip summary %+v", status.LastSummary)
	}
}

type flagsTestWriter struct {
	calls int
	rows  []krtradingflags.Row
}

func (w *flagsTestWriter) Upsert(_ context.Context, rows []krtradingflags.Row) (krtradingflags.WriteStats, error) {
	w.calls++
	w.rows = append(w.rows, rows...)
	return krtradingflags.WriteStats{Attempted: len(rows), Written: len(rows)}, nil
}

type flakyKISFetcher struct {
	fail  bool
	calls int
	zips  map[string][]byte
}

func (f *flakyKISFetcher) KISMasterZip(_ context.Context, zipName string) ([]byte, error) {
	f.calls++
	if f.fail {
		return nil, &krtradingflags.Error{Kind: krtradingflags.KindHTTP, Reason: "http_5xx", Message: "provider returned HTTP 503"}
	}
	return f.zips[zipName], nil
}

func (f *flakyKISFetcher) NaverStatus(context.Context, int) ([]byte, error) {
	return nil, errors.New("unused")
}

func loadFlagsFixtures(t *testing.T) map[string][]byte {
	t.Helper()
	zips := map[string][]byte{}
	for _, name := range []string{krtradingflags.KOSPIZipName, krtradingflags.KOSDAQZipName} {
		data, err := os.ReadFile(filepath.Join("..", "krtradingflags", "testdata", name))
		if err != nil {
			t.Fatal(err)
		}
		zips[name] = data
	}
	return zips
}

func TestKRFlagsKISFailureRetriesInsideWindowThenSkips(t *testing.T) {
	store := newMemStore()
	clockTime := time.Date(2026, 12, 20, 22, 5, 0, 0, time.UTC) // 07:05 KST Monday
	clock := func() time.Time { return clockTime }
	scheduler := NewScheduler(store, nil, clock)
	name := krtradingflags.SourceNameKISMaster
	scheduler.register(name)
	fetcher := &flakyKISFetcher{fail: true, zips: loadFlagsFixtures(t)}
	writer := &flagsTestWriter{}
	source := krtradingflags.NewKISMasterSource(fetcher, writer, clock, nil)
	spec := Spec{Name: name, Interval: 5 * time.Minute, Source: source}

	scheduler.cycle(context.Background(), spec) // 07:05: transient failure
	if store.failures != 1 || store.successes != 0 || writer.calls != 0 {
		t.Fatalf("failure cycle failures=%d successes=%d writer=%d", store.failures, store.successes, writer.calls)
	}
	scheduler.mu.Lock()
	status := *scheduler.statuses[name]
	scheduler.mu.Unlock()
	if status.LastError != "http_5xx" || status.ConsecutiveFailures != 1 {
		t.Fatalf("status after failure %+v", status)
	}

	fetcher.fail = false
	clockTime = clockTime.Add(5 * time.Minute) // 07:10: retry inside the window succeeds
	scheduler.cycle(context.Background(), spec)
	if store.successes != 1 || writer.calls != 1 || len(writer.rows) != 20 {
		t.Fatalf("retry cycle successes=%d writer=%d rows=%d", store.successes, writer.calls, len(writer.rows))
	}
	if !writer.rows[0].ObservedAt.Equal(clockTime) {
		t.Fatalf("observed_at %v, want poll start %v", writer.rows[0].ObservedAt, clockTime)
	}
	scheduler.mu.Lock()
	status = *scheduler.statuses[name]
	scheduler.mu.Unlock()
	if status.LastError != "" || status.ConsecutiveFailures != 0 || status.LastSuccessAt == nil || !status.LastSuccessAt.Equal(clockTime) {
		t.Fatalf("status after retry %+v", status)
	}

	// A later poll on the same date skips without a provider request.
	clockTime = clockTime.Add(5 * time.Minute) // 07:15
	fetches := fetcher.calls
	scheduler.cycle(context.Background(), spec)
	if fetcher.calls != fetches || writer.calls != 1 || store.successes != 1 || store.failures != 1 {
		t.Fatalf("post-success poll fetches=%d writer=%d successes=%d failures=%d", fetcher.calls, writer.calls, store.successes, store.failures)
	}
	if skip, ok := scheduler.statuses[name].LastSummary.(krtradingflags.SkipSummary); !ok || skip.Skipped != "already_ran_today" {
		t.Fatalf("post-success summary %+v", scheduler.statuses[name].LastSummary)
	}

	// After the window a completed day skips; no provider request.
	clockTime = time.Date(2026, 12, 20, 23, 0, 0, 0, time.UTC) // 08:00 KST
	scheduler.cycle(context.Background(), spec)
	if fetcher.calls != fetches || store.failures != 1 || store.successes != 1 {
		t.Fatalf("after-window completed poll fetches=%d failures=%d successes=%d", fetcher.calls, store.failures, store.successes)
	}
	if skip, ok := scheduler.statuses[name].LastSummary.(krtradingflags.SkipSummary); !ok || skip.Skipped != "after_window" {
		t.Fatalf("after-window summary %+v", scheduler.statuses[name].LastSummary)
	}

	// Next weekday after the window with yesterday's cursor: a visible failure, no catch-up fetch.
	clockTime = time.Date(2026, 12, 21, 23, 0, 0, 0, time.UTC) // 2026-12-22 08:00 KST
	scheduler.cycle(context.Background(), spec)
	if fetcher.calls != fetches || store.failures != 2 {
		t.Fatalf("missed-baseline poll fetches=%d failures=%d", fetcher.calls, store.failures)
	}
	if status := scheduler.statuses[name]; status.LastError != "baseline_missed" {
		t.Fatalf("missed-baseline status %+v", status)
	}
}

func (m *memStore) SaveDaily(_ context.Context, source string, cursor json.RawMessage, attemptAt time.Time, code string) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	cp := m.cps[source]
	superseded := cp.LastAttemptAt != nil && cp.LastAttemptAt.After(attemptAt)
	advancesSuccess := code == "" && (cp.LastSuccessAt == nil || cp.LastSuccessAt.Before(attemptAt))
	if superseded && !advancesSuccess {
		return false, nil
	}
	if m.saveErr != nil {
		return false, m.saveErr
	}
	if advancesSuccess {
		cp.LastSuccessAt = new(attemptAt)
	}
	if !superseded {
		if code == "" {
			m.successes++
			cp.ConsecutiveFailures = 0
		} else {
			m.failures++
			if cp.LastAttemptAt == nil || !cp.LastAttemptAt.Equal(attemptAt) || cp.LastError == "" {
				cp.ConsecutiveFailures++
			}
		}
		cp.Source = source
		cp.Cursor = append(json.RawMessage(nil), cursor...)
		cp.LastAttemptAt = new(attemptAt)
		cp.LastError = code
	}
	m.cps[source] = cp
	return !superseded, nil
}

type exclusiveTestSource struct{ *scriptedSource }

func (exclusiveTestSource) AcquireCycle(ctx context.Context, _ string) (context.Context, func(), error) {
	return ctx, func() {}, nil
}

type writerBusySource struct{ exclusiveTestSource }

func (writerBusySource) AcquireCycle(ctx context.Context, _ string) (context.Context, func(), error) {
	return ctx, nil, nil
}

func TestExclusiveCycleSkipsWhileWriterLeaseIsHeld(t *testing.T) {
	store := &exclusiveTestStore{memStore: newMemStore()}
	source := &scriptedSource{cursor: json.RawMessage(`{"advanced":true}`)}
	scheduler := NewScheduler(store, nil, nil)
	scheduler.cycle(t.Context(), Spec{Name: "exclusive", Source: writerBusySource{exclusiveTestSource{source}}})
	if source.polls != 0 || store.successes != 0 || store.held {
		t.Fatalf("polls=%d saves=%d checkpoint lease held=%v", source.polls, store.successes, store.held)
	}
}

type exclusiveTestStore struct {
	*memStore
	held bool
}

func (m *exclusiveTestStore) AcquireCycle(ctx context.Context, _ string) (context.Context, func(), error) {
	if m.held {
		return ctx, nil, nil
	}
	m.held = true
	return ctx, func() { m.held = false }, nil
}

func (m *exclusiveTestStore) Load(ctx context.Context, source string) (Checkpoint, error) {
	if !m.held {
		return Checkpoint{}, errors.New("load without lease")
	}
	return m.memStore.Load(ctx, source)
}

func (m *exclusiveTestStore) SaveSuccess(ctx context.Context, source string, cursor json.RawMessage, attempted time.Time) error {
	if !m.held {
		return errors.New("save without lease")
	}
	return m.memStore.SaveSuccess(ctx, source, cursor, attempted)
}

func TestExclusiveCycleHoldsLeaseFromLoadThroughSave(t *testing.T) {
	store := &exclusiveTestStore{memStore: newMemStore()}
	first, second := NewScheduler(store, nil, nil), NewScheduler(store, nil, nil)
	rival := &scriptedSource{cursor: json.RawMessage(`{"stale":true}`)}
	first.cycle(t.Context(), Spec{Name: "exclusive", Source: exclusiveTestSource{&scriptedSource{
		cursor: json.RawMessage(`{"head":1}`), onPoll: func(int) {
			if !store.held {
				t.Fatal("poll without lease")
			}
			second.cycle(t.Context(), Spec{Name: "exclusive", Source: exclusiveTestSource{rival}})
		},
	}}})
	if store.held || rival.polls != 0 || store.successes != 1 || string(store.cps["exclusive"].Cursor) != `{"head":1}` {
		t.Fatalf("held=%v rival polls=%d saves=%d checkpoint=%s", store.held, rival.polls, store.successes, store.cps["exclusive"].Cursor)
	}
	second.cycle(t.Context(), Spec{Name: "exclusive", Source: exclusiveTestSource{rival}})
	if rival.polls != 1 || string(rival.input) != `{"head":1}` {
		t.Fatalf("rival polls=%d input=%s", rival.polls, rival.input)
	}
}
