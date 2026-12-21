package eventscheduler

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"
)

func TestDailyAttemptRecoversAndRetriesOnce(t *testing.T) {
	slot := time.Date(2026, 12, 21, 21, 15, 0, 0, time.UTC)
	source := &scheduledTestSource{slot: slot, scheduleCalled: make(chan struct{})}
	tomorrow := slot.Add(24 * time.Hour)
	lastSuccess := slot.Add(time.Second)
	firstFailure := dailyState{Slot: slot, Attempts: 1, LastAttempt: slot.Add(time.Minute)}
	for _, test := range []struct {
		name              string
		now               time.Time
		saved             dailyState
		success           *time.Time
		wantSlot, wantRun time.Time
	}{
		{"startup before slot", slot.Add(-time.Minute), dailyState{}, nil, slot, slot},
		{"startup just after missed slot", slot.Add(time.Minute), dailyState{}, nil, slot, slot.Add(time.Minute)},
		{"startup after persisted success", slot.Add(time.Minute), dailyState{}, &lastSuccess, tomorrow, tomorrow},
		{"one retry five minutes after failure", slot.Add(time.Minute), firstFailure, nil, slot, slot.Add(6 * time.Minute)},
		{"startup after retry due", slot.Add(7 * time.Minute), firstFailure, nil, slot, slot.Add(7 * time.Minute)},
		{"attempts exhausted", slot.Add(7 * time.Minute),
			dailyState{Slot: slot, Attempts: 2, LastAttempt: slot.Add(6 * time.Minute)}, nil, tomorrow, tomorrow},
		{"recovery window closed", slot.Add(15 * time.Minute), dailyState{}, nil, tomorrow, tomorrow},
		{"retry would exceed recovery window", slot.Add(12 * time.Minute),
			dailyState{Slot: slot, Attempts: 1, LastAttempt: slot.Add(12 * time.Minute)}, nil, tomorrow, tomorrow},
	} {
		t.Run(test.name, func(t *testing.T) {
			data, err := json.Marshal(test.saved)
			if err != nil {
				t.Fatal(err)
			}
			var saved dailyState
			if err := json.Unmarshal(data, &saved); err != nil {
				t.Fatal(err)
			}
			gotSlot, gotRun := nextDailyAttempt(source, test.now, saved, test.success)
			if !gotSlot.Equal(test.wantSlot) || !gotRun.Equal(test.wantRun) {
				t.Fatalf("slot/run %s/%s, want %s/%s", gotSlot, gotRun, test.wantSlot, test.wantRun)
			}
		})
	}
}

func TestScheduledCyclePersistsAttemptBeforeRetry(t *testing.T) {
	slot := time.Date(2026, 12, 21, 21, 15, 0, 0, time.UTC)
	now := slot.Add(time.Minute)
	store := newMemStore()
	scheduler := NewScheduler(store, nil, func() time.Time { return now })
	source := &scriptedSource{err: &codedError{code: "provider_failed"}, cursor: json.RawMessage(`{"position":1}`)}
	spec := Spec{Name: "upbit_symbol_universe", Source: source}
	state := dailyState{Slot: slot}
	scheduler.runCycle(t.Context(), spec, &state)

	checkpoint, err := store.Load(t.Context(), spec.Name)
	if err != nil {
		t.Fatal(err)
	}
	var recovered dailyState
	if err := json.Unmarshal(checkpoint.Cursor, &recovered); err != nil {
		t.Fatal(err)
	}
	if recovered.Attempts != 1 || recovered.Completed || !recovered.LastAttempt.Equal(now) ||
		string(recovered.SourceCursor) != `{"position":1}` {
		t.Fatalf("persisted state %+v", recovered)
	}
	now = now.Add(5 * time.Minute)
	source.err = nil
	source.cursor = nil
	scheduler.runCycle(t.Context(), spec, &recovered)
	checkpoint, err = store.Load(t.Context(), spec.Name)
	if err != nil || checkpoint.LastSuccessAt == nil || !checkpoint.LastSuccessAt.Equal(now) {
		t.Fatalf("successful retry checkpoint %+v, error=%v", checkpoint, err)
	}
}

func TestCheckpointReadFailureDoesNotUseProviderAttempt(t *testing.T) {
	slot := time.Date(2026, 12, 21, 21, 15, 0, 0, time.UTC)
	now := slot
	store := newMemStore()
	store.loadErr = errors.New("temporary checkpoint failure")
	source := &scheduledTestSource{slot: slot, scheduleCalled: make(chan struct{}), scriptedSource: scriptedSource{err: errors.New("provider failure")}}
	scheduler := NewScheduler(store, nil, func() time.Time { return now })
	spec := Spec{Name: "daily", Source: source}
	state := dailyState{Slot: slot}
	scheduler.runCycle(t.Context(), spec, &state)
	if state.Attempts != 0 || source.polls != 0 {
		t.Fatalf("checkpoint failure spent a provider attempt: %+v", state)
	}
	_, runAt := nextDailyAttempt(source, now, state, nil)
	if !runAt.Equal(slot.Add(5 * time.Minute)) {
		t.Fatalf("checkpoint retry scheduled at %s", runAt)
	}
	store.loadErr = nil
	now = runAt
	scheduler.runCycle(t.Context(), spec, &state)
	_, runAt = nextDailyAttempt(source, now, state, nil)
	if state.Attempts != 1 || source.polls != 1 || !runAt.Equal(slot.Add(10*time.Minute)) {
		t.Fatalf("first provider failure did not leave a retry: %+v, next=%s", state, runAt)
	}
}

func TestSuccessfulPollRetriesOnlyCheckpoint(t *testing.T) {
	slot := time.Date(2026, 12, 21, 21, 15, 0, 0, time.UTC)
	now := slot.Add(time.Second)
	attemptAt := now
	store := newMemStore()
	store.saveErr = errors.New("temporary checkpoint failure")
	scheduler := NewScheduler(store, nil, func() time.Time { return now })
	source := &scriptedSource{cursor: json.RawMessage(`{"position":1}`)}
	spec := Spec{Name: "daily", Source: source}
	state := dailyState{Slot: slot}
	scheduler.runCycle(t.Context(), spec, &state)
	if state.Completed || state.pending == nil || source.polls != 1 {
		t.Fatalf("failed save lost pending completion: %+v", state)
	}
	store.saveErr = nil
	now = now.Add(dailyRetryDelay)
	scheduler.retryDailySuccess(t.Context(), spec.Name, &state)
	got, err := store.Load(t.Context(), spec.Name)
	if err != nil || !state.Completed || source.polls != 1 || got.LastSuccessAt == nil ||
		!got.LastSuccessAt.Equal(attemptAt) || !strings.Contains(string(got.Cursor), `"source_cursor":{"position":1}`) {
		t.Fatalf("checkpoint retry state=%+v checkpoint=%+v polls=%d err=%v", state, got, source.polls, err)
	}
}

func TestFailedSuccessfulCheckpointDoesNotCompleteSlot(t *testing.T) {
	slot := time.Date(2026, 12, 21, 21, 15, 0, 0, time.UTC)
	store := newMemStore()
	store.saveErr = errors.New("temporary checkpoint failure")
	scheduler := NewScheduler(store, nil, func() time.Time { return slot })
	source := &scriptedSource{}
	state := dailyState{Slot: slot}
	scheduler.runCycle(t.Context(), Spec{Name: "daily", Source: source}, &state)
	if source.polls != 1 || state.Completed {
		t.Fatalf("polls=%d, completed=%v before the checkpoint was saved", source.polls, state.Completed)
	}
}
