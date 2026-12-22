package eventscheduler

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"testing/synctest"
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

type twoSlotSource struct{ zone *time.Location }

func (s twoSlotSource) RecoveryWindow() time.Duration { return 24 * time.Hour }

func (s twoSlotSource) NextPoll(after time.Time) time.Time {
	local := after.In(s.zone)
	for offset := 0; offset < 9; offset++ {
		day := time.Date(local.Year(), local.Month(), local.Day()+offset, 0, 0, 0, 0, s.zone)
		if day.Weekday() < time.Tuesday || day.Weekday() > time.Saturday {
			continue
		}
		for _, hour := range []int{8, 10} {
			slot := time.Date(day.Year(), day.Month(), day.Day(), hour, 30, 0, 0, s.zone)
			if slot.After(after) {
				return slot
			}
		}
	}
	return after.Add(24 * time.Hour)
}

func TestMultiSlotRecoveryRunsBothMissedSlotsIndependently(t *testing.T) {
	zone := time.FixedZone("KST", 9*60*60)
	source := twoSlotSource{zone: zone}
	first := time.Date(2026, 12, 22, 8, 30, 0, 0, zone)
	second := time.Date(2026, 12, 22, 10, 30, 0, 0, zone)
	now := second.Add(5 * time.Minute)
	slot, runAt := nextDailyAttempt(source, now, dailyState{}, nil)
	if !slot.Equal(first) || !runAt.Equal(now) {
		t.Fatalf("first recovered slot=%s runAt=%s", slot, runAt)
	}
	firstState := dailyState{Slot: first, Completed: true}
	completedAt := now
	slot, runAt = nextDailyAttempt(source, now, firstState, &completedAt)
	if !slot.Equal(second) || !runAt.Equal(now) {
		t.Fatalf("second recovered slot=%s runAt=%s", slot, runAt)
	}
	secondState := dailyState{Slot: second, Completed: true}
	completedAt = now.Add(time.Minute)
	slot, runAt = nextDailyAttempt(source, now.Add(time.Minute), secondState, &completedAt)
	if !slot.Equal(source.NextPoll(completedAt)) || !runAt.Equal(slot) {
		t.Fatalf("next future slot=%s runAt=%s", slot, runAt)
	}
}

func TestMultiSlotCheckpointFailureRetriesBeforeTheNextSlot(t *testing.T) {
	zone := time.FixedZone("KST", 9*60*60)
	source := twoSlotSource{zone: zone}
	first := time.Date(2026, 12, 22, 8, 30, 0, 0, zone)
	saved := dailyState{Slot: first, checkpointRetryAt: first.Add(5 * time.Minute)}
	slot, runAt := nextDailyAttempt(source, first, saved, nil)
	if !slot.Equal(first) || !runAt.Equal(first.Add(5*time.Minute)) {
		t.Fatalf("checkpoint retry slot=%s runAt=%s", slot, runAt)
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
	spec := Spec{Name: "daily", Source: source, OrderedDailyCheckpoint: true}
	state := dailyState{Slot: slot}
	scheduler.runCycle(t.Context(), spec, &state)
	if state.Attempts != 0 || source.polls != 0 {
		t.Fatalf("checkpoint failure spent a provider attempt: %+v", state)
	}
	_, runAt := nextDailyAttempt(source, now, state, nil)
	if !runAt.Equal(slot.Add(time.Minute)) {
		t.Fatalf("checkpoint retry scheduled at %s", runAt)
	}
	store.loadErr = nil
	now = runAt
	scheduler.runCycle(t.Context(), spec, &state)
	_, runAt = nextDailyAttempt(source, now, state, nil)
	if state.Attempts != 1 || source.polls != 1 || !runAt.Equal(slot.Add(6*time.Minute)) {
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
	spec := Spec{Name: "daily", Source: source, OrderedDailyCheckpoint: true}
	state := dailyState{Slot: slot}
	scheduler.runCycle(t.Context(), spec, &state)
	if state.Completed || state.pending == nil || source.polls != 1 {
		t.Fatalf("failed save lost pending completion: %+v", state)
	}
	store.saveErr = nil
	now = now.Add(7 * time.Minute)
	scheduler.retryDailySuccess(t.Context(), spec, &state)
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

func TestNextDailySlotPreservesSourceCursorAndResetsCompletion(t *testing.T) {
	previous := dailyState{Slot: time.Date(2026, 12, 21, 1, 0, 0, 0, time.UTC), Attempts: 2, Completed: true, SourceCursor: json.RawMessage(`{"categories":{"market":{"offset":2000,"mode":"seek"}}}`)}
	next := nextDailyState(previous, previous.Slot.Add(24*time.Hour))
	if next.Slot.Equal(previous.Slot) || next.Attempts != 0 || next.Completed || string(next.SourceCursor) != string(previous.SourceCursor) {
		t.Fatalf("next slot state=%+v", next)
	}
}

func TestCheckpointOutageDoesNotBlockNextUniverseSlot(t *testing.T) {
	for _, mode := range []string{"writes down", "reads and writes recover at 06:27"} {
		t.Run(mode, func(t *testing.T) {
			first := time.Date(2026, 12, 21, 6, 15, 0, 0, time.FixedZone("KST", 9*60*60))
			second := first.Add(24 * time.Hour)
			now := first
			store := newMemStore()
			outage := errors.New("checkpoint unavailable")
			store.saveErr = outage
			source := &scheduledTestSource{slot: first, scheduleCalled: make(chan struct{})}
			scheduler := NewScheduler(store, nil, func() time.Time { return now })
			spec := Spec{Name: "daily", Source: source, OrderedDailyCheckpoint: true}
			var polls []time.Time
			source.onPoll = func(int) { polls = append(polls, now) }
			scheduler.runDaily(t.Context(), spec, source, func(_ context.Context, delay time.Duration) bool {
				now = now.Add(delay)
				if mode == "reads and writes recover at 06:27" {
					if !now.Before(second.Add(12 * time.Minute)) {
						store.loadErr, store.saveErr = nil, nil
					} else if !now.Before(second) {
						store.loadErr = outage
					}
				}
				return now.Before(second.Add(dailyRecoveryWindow))
			})
			wantSecond := second
			if mode == "reads and writes recover at 06:27" {
				wantSecond = second.Add(12 * time.Minute)
			}
			if len(polls) != 2 || !polls[0].Equal(first) || !polls[1].Equal(wantSecond) {
				t.Fatalf("polls %v, want %v and %v", polls, first, wantSecond)
			}
		})
	}
}

func TestSupersededDailyWritesRestoreHealth(t *testing.T) {
	for _, winnerCode := range []string{"", "newer_provider_failure"} {
		for _, delayedFailure := range []bool{false, true} {
			slot := time.Date(2026, 12, 21, 21, 15, 0, 0, time.UTC)
			now := slot
			store := newMemStore()
			scheduler := NewScheduler(store, nil, func() time.Time { return now })
			scheduler.statuses["daily"] = &SourceStatus{}
			source := &scriptedSource{summary: "displaced summary"}
			spec := Spec{Name: "daily", Source: source, OrderedDailyCheckpoint: true}
			state := dailyState{Slot: slot}
			winnerAt := slot.Add(30 * time.Second)
			winnerCursor := json.RawMessage(`{"slot":"2026-12-21T21:15:00Z","source_cursor":{"winner":true}}`)
			writeWinner := func() {
				if written, err := store.SaveDaily(t.Context(), spec.Name, winnerCursor, winnerAt, winnerCode); !written || err != nil {
					t.Fatalf("write winner = %v, %v", written, err)
				}
			}
			if delayedFailure {
				source.err = errors.New("late provider failure")
				source.onPoll = func(int) { writeWinner() }
				scheduler.runCycle(t.Context(), spec, &state)
			} else {
				store.saveErr = errors.New("temporary save error")
				scheduler.runCycle(t.Context(), spec, &state)
				store.saveErr = nil
				writeWinner()
				now = now.Add(checkpointRetryDelay)
				scheduler.retryDailySuccess(t.Context(), spec, &state)
			}
			cp, err := store.Load(t.Context(), spec.Name)
			health := scheduler.statuses[spec.Name]
			var wantSuccess *time.Time
			if winnerCode == "" {
				wantSuccess = &winnerAt
			} else if !delayedFailure {
				wantSuccess = &slot
			}
			if err != nil || cp.LastAttemptAt == nil || !cp.LastAttemptAt.Equal(winnerAt) || cp.LastError != winnerCode ||
				health.LastAttemptAt == nil || !health.LastAttemptAt.Equal(winnerAt) ||
				health.LastError != winnerCode || health.ConsecutiveFailures != cp.ConsecutiveFailures ||
				string(health.Cursor) != string(winnerCursor) || health.LastSummary != nil ||
				!sameTime(cp.LastSuccessAt, wantSuccess) || !sameTime(health.LastSuccessAt, wantSuccess) ||
				state.Completed != (!delayedFailure || winnerCode == "") || state.pending != nil {
				t.Fatalf("winner error %q, delayed failure %v: checkpoint=%+v health=%+v state=%+v err=%v",
					winnerCode, delayedFailure, cp, health, state, err)
			}
		}
	}
}

type approvalWriteFailure struct{}

func (approvalWriteFailure) Error() string    { return "universe_approval_record" }
func (approvalWriteFailure) Code() string     { return "universe_approval_record" }
func (approvalWriteFailure) RetryCheckpoint() {}

func TestApprovalWriteRecoveryPreservesProviderBudget(t *testing.T) {
	slot := time.Date(2026, 12, 22, 6, 15, 0, 0, time.FixedZone("KST", 9*60*60))
	now := slot
	store := newMemStore()
	source := &scheduledTestSource{slot: slot, scheduleCalled: make(chan struct{})}
	var attempted []time.Time
	source.onPoll = func(int) {
		attempted = append(attempted, now)
		source.err = nil
		if now.Before(slot.Add(12 * time.Minute)) {
			source.err = approvalWriteFailure{}
		}
	}
	scheduler := NewScheduler(store, nil, func() time.Time { return now })
	spec := Spec{Name: "daily", Source: source, OrderedDailyCheckpoint: true}
	scheduler.runDaily(t.Context(), spec, source, func(_ context.Context, delay time.Duration) bool {
		now = now.Add(delay)
		return now.Before(slot.Add(dailyRecoveryWindow))
	})

	cp, err := store.Load(t.Context(), spec.Name)
	var state dailyState
	decodeErr := json.Unmarshal(cp.Cursor, &state)
	if err != nil || decodeErr != nil || cp.LastSuccessAt == nil || !cp.LastSuccessAt.Equal(slot.Add(12*time.Minute)) ||
		len(attempted) != 13 || !attempted[1].Equal(slot.Add(time.Minute)) || state.Attempts != 1 || store.failures != 0 {
		t.Fatalf("poll times %v, checkpoint %+v, state %+v, errors %v %v", attempted, cp, state, err, decodeErr)
	}
}

type deadlineStore struct {
	*memStore
	loads, saves []time.Duration
}

func (s *deadlineStore) Load(ctx context.Context, source string) (Checkpoint, error) {
	deadline, _ := ctx.Deadline()
	s.loads = append(s.loads, time.Until(deadline))
	return s.memStore.Load(ctx, source)
}

func (s *deadlineStore) SaveDaily(ctx context.Context, _ string, _ json.RawMessage, _ time.Time, _ string) (bool, error) {
	deadline, _ := ctx.Deadline()
	s.saves = append(s.saves, time.Until(deadline))
	return false, context.DeadlineExceeded
}

func TestOrderedCheckpointDeadlines(t *testing.T) {
	slot := time.Date(2026, 12, 22, 21, 15, 0, 0, time.UTC)
	now := slot.Add(13*time.Minute + 55*time.Second)
	store := &deadlineStore{memStore: newMemStore()}
	source := &scheduledTestSource{slot: slot, scheduleCalled: make(chan struct{})}
	scheduler := NewScheduler(store, nil, func() time.Time { return now })
	spec := Spec{Name: "daily", Source: source, OrderedDailyCheckpoint: true}
	scheduler.runDaily(t.Context(), spec, source, func(_ context.Context, delay time.Duration) bool {
		now = now.Add(delay)
		return now.Before(slot.Add(dailyRecoveryWindow))
	})

	if len(store.loads) != 2 || len(store.saves) != 2 || source.polls != 1 {
		t.Fatalf("loads=%v saves=%v polls=%d", store.loads, store.saves, source.polls)
	}
	for _, timeout := range append(store.loads, store.saves[0]) {
		if timeout <= 0 || timeout > 30*time.Second {
			t.Fatalf("expected bounded operation, got %v", timeout)
		}
	}
	if timeout := store.saves[1]; timeout <= 0 || timeout > 5*time.Second {
		t.Fatalf("expected retry bounded by slot deadline, got %v", timeout)
	}
}

type interruptedDailySource struct {
	poll func(context.Context) error
}

func (s interruptedDailySource) Poll(ctx context.Context, cursor json.RawMessage) (json.RawMessage, any, error) {
	return cursor, nil, s.poll(ctx)
}

func TestOrderedDailyPollInterruption(t *testing.T) {
	for _, shutdown := range []bool{false, true} {
		name := "slot expiry"
		if shutdown {
			name = "service shutdown"
		}
		t.Run(name, func(t *testing.T) {
			slot := time.Date(2026, 12, 22, 21, 15, 0, 0, time.UTC)
			now := slot.Add(dailyRecoveryWindow - 150*time.Millisecond)
			ctx, stop := context.WithCancel(t.Context())
			defer stop()
			store := &interruptionStore{memStore: newMemStore()}
			priorSuccess := slot.Add(-24 * time.Hour)
			if err := store.SaveSuccess(ctx, "daily", nil, priorSuccess); err != nil {
				t.Fatal(err)
			}
			source := interruptedDailySource{poll: func(pollCtx context.Context) error {
				if shutdown {
					stop()
				}
				<-pollCtx.Done()
				return &codedError{code: "provider_fetch"}
			}}
			spec := Spec{Name: "daily", Source: source, OrderedDailyCheckpoint: true}
			scheduler := NewScheduler(store, nil, func() time.Time { return now })
			scheduler.statuses[spec.Name] = &SourceStatus{}
			state := dailyState{Slot: slot}
			scheduler.runCycle(ctx, spec, &state)

			cp, err := store.Load(t.Context(), spec.Name)
			health := scheduler.statuses[spec.Name]
			if err != nil || state.Attempts != 1 || cp.LastSuccessAt == nil || !cp.LastSuccessAt.Equal(priorSuccess) {
				t.Fatalf("checkpoint=%+v state=%+v err=%v", cp, state, err)
			}
			if shutdown {
				if store.saves != 0 || health.LastError != "" {
					t.Fatalf("shutdown published a failure: saves=%d health=%+v", store.saves, health)
				}
				return
			}
			var saved dailyState
			if err := json.Unmarshal(cp.Cursor, &saved); err != nil {
				t.Fatal(err)
			}
			if store.saves != 1 || cp.LastError != "provider_fetch" || health.LastError != cp.LastError ||
				!saved.Slot.Equal(slot) || saved.Attempts != 1 || saved.Completed {
				t.Fatalf("saves=%d checkpoint=%+v health=%+v saved=%+v", store.saves, cp, health, saved)
			}
		})
	}
}

type interruptionStore struct {
	*memStore
	saves      int
	beforeSave func()
}

func (s *interruptionStore) SaveDaily(ctx context.Context, source string, cursor json.RawMessage, at time.Time, code string) (bool, error) {
	s.saves++
	if s.beforeSave != nil {
		s.beforeSave()
	}
	deadline, ok := ctx.Deadline()
	if !ok || time.Until(deadline) > checkpointTimeout {
		return false, errors.New("missing checkpoint timeout")
	}
	if err := ctx.Err(); err != nil {
		return false, err
	}
	return s.memStore.SaveDaily(ctx, source, cursor, at, code)
}

func TestOrderedDailyCheckpointSurvivesSlotExpiry(t *testing.T) {
	for _, tc := range []struct {
		name      string
		errorCode string
	}{
		{name: "success_after_poll_cleanup"},
		{name: "failure_during_save", errorCode: "provider_fetch"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				attemptAt := time.Now().UTC()
				slot := attemptAt.Add(time.Second - dailyRecoveryWindow)
				store := &interruptionStore{memStore: newMemStore()}
				previousSuccess := slot.Add(-24 * time.Hour)
				if err := store.SaveSuccess(t.Context(), "daily", nil, previousSuccess); err != nil {
					t.Fatal(err)
				}

				var pollCtx context.Context
				source := interruptedDailySource{poll: func(ctx context.Context) error {
					pollCtx = ctx
					deadline, ok := ctx.Deadline()
					if !ok || !deadline.Equal(slot.Add(dailyRecoveryWindow)) || ctx.Err() != nil {
						t.Fatalf("poll deadline=%v, error=%v", deadline, ctx.Err())
					}
					if tc.errorCode != "" {
						return &codedError{code: tc.errorCode}
					}
					// Model a committed refresh whose lock cleanup crosses the deadline.
					<-ctx.Done()
					return nil
				}}
				if tc.errorCode != "" {
					store.beforeSave = func() {
						if err := pollCtx.Err(); err != nil {
							t.Fatalf("slot expired before the write started: %v", err)
						}
						// Model a checkpoint write waiting on a row lock.
						<-pollCtx.Done()
					}
				}

				spec := Spec{Name: "daily", Source: source, OrderedDailyCheckpoint: true}
				scheduler := NewScheduler(store, nil, nil)
				scheduler.register(spec.Name)
				cursor := json.RawMessage(`{"position":42}`)
				state := dailyState{Slot: slot, SourceCursor: cursor}
				scheduler.runCycle(t.Context(), spec, &state)

				cp, err := store.Load(t.Context(), spec.Name)
				if err != nil {
					t.Fatal(err)
				}
				var saved dailyState
				if err := json.Unmarshal(cp.Cursor, &saved); err != nil {
					t.Fatalf("decode checkpoint cursor %q after %d save(s), health error %q: %v",
						cp.Cursor, store.saves, scheduler.statuses[spec.Name].LastError, err)
				}
				success := tc.errorCode == ""
				wantLastSuccess, wantFailures := previousSuccess, 1
				if success {
					wantLastSuccess, wantFailures = attemptAt, 0
				}
				if store.saves != 1 || !sameTime(cp.LastAttemptAt, &attemptAt) ||
					!sameTime(cp.LastSuccessAt, &wantLastSuccess) || cp.LastError != tc.errorCode ||
					cp.ConsecutiveFailures != wantFailures || !saved.Slot.Equal(slot) ||
					saved.Attempts != 1 || saved.Completed != success || state.Completed != success ||
					string(saved.SourceCursor) != string(cursor) {
					t.Fatalf("saves=%d checkpoint=%+v saved=%+v state=%+v", store.saves, cp, saved, state)
				}
			})
		})
	}
}

func sameTime(got, want *time.Time) bool {
	if want == nil {
		return got == nil
	}
	return got != nil && got.Equal(*want)
}
