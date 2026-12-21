package eventscheduler

import (
	"encoding/json"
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
	state := dailyState{Slot: slot, Attempts: 1}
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
	recovered.Attempts++
	scheduler.runCycle(t.Context(), spec, &recovered)
	checkpoint, err = store.Load(t.Context(), spec.Name)
	if err != nil || checkpoint.LastSuccessAt == nil || !checkpoint.LastSuccessAt.Equal(now) {
		t.Fatalf("successful retry checkpoint %+v, error=%v", checkpoint, err)
	}
}
