package eventscheduler

import (
	"context"
	"encoding/json"
	"time"
)

// dailyScheduledSource supplies the next fixed daily slot strictly after a time.
type dailyScheduledSource interface {
	NextPoll(after time.Time) time.Time
}

// recoverableDailySource may expose multiple slots per day and a longer
// catch-up window than the single-slot default.
type recoverableDailySource interface {
	dailyScheduledSource
	RecoveryWindow() time.Duration
}

const (
	checkpointRetryDelay = time.Minute
	checkpointTimeout    = 30 * time.Second
	dailyRetryDelay      = 5 * time.Minute
	dailyRecoveryWindow  = 15 * time.Minute
)

type dailyState struct {
	Slot         time.Time       `json:"slot"`
	Attempts     int             `json:"attempts"`
	LastAttempt  time.Time       `json:"last_attempt"`
	Completed    bool            `json:"completed"`
	SourceCursor json.RawMessage `json:"source_cursor,omitempty"`

	checkpointRetryAt time.Time
	pending           *successfulPoll
}

type scheduledSlotKey struct{}

// ScheduledSlot returns the daily slot associated with a provider poll.
func ScheduledSlot(ctx context.Context) (time.Time, bool) {
	slot, ok := ctx.Value(scheduledSlotKey{}).(time.Time)
	return slot, ok
}

// WithScheduledSlot associates a source poll with its scheduler slot.
func WithScheduledSlot(ctx context.Context, slot time.Time) context.Context {
	return context.WithValue(ctx, scheduledSlotKey{}, slot)
}

type successfulPoll struct {
	attemptAt time.Time
	cursor    json.RawMessage
	summary   any
}

func nextDailyAttempt(source dailyScheduledSource, now time.Time, saved dailyState, lastSuccess *time.Time) (slot, runAt time.Time) {
	upcoming := source.NextPoll(now)
	if recoverable, ok := source.(recoverableDailySource); ok {
		window := recoverable.RecoveryWindow()
		if window <= 0 {
			window = dailyRecoveryWindow
		}
		candidate := source.NextPoll(now.Add(-window))
		if !saved.Slot.IsZero() {
			if saved.Completed || saved.Attempts >= 2 {
				candidate = source.NextPoll(saved.Slot)
			} else {
				candidate = saved.Slot
			}
		} else if lastSuccess != nil {
			candidate = source.NextPoll(*lastSuccess)
		}
		for !candidate.After(now) {
			deadline := candidate.Add(window)
			if now.Before(deadline) {
				if saved.Slot.Equal(candidate) && !saved.Completed && (saved.Attempts > 0 || !saved.checkpointRetryAt.IsZero()) {
					retryAt := saved.LastAttempt.Add(dailyRetryDelay)
					if saved.checkpointRetryAt.After(retryAt) {
						retryAt = saved.checkpointRetryAt
					}
					if !retryAt.Before(deadline) {
						candidate = source.NextPoll(candidate)
						continue
					}
					if retryAt.Before(now) {
						retryAt = now
					}
					return candidate, retryAt
				}
				return candidate, now
			}
			candidate = source.NextPoll(candidate)
		}
		return upcoming, upcoming
	}
	latest := source.NextPoll(now.Add(-24 * time.Hour))
	deadline := latest.Add(dailyRecoveryWindow)
	if latest.After(now) || !now.Before(deadline) ||
		(lastSuccess != nil && !lastSuccess.Before(latest)) {
		return upcoming, upcoming
	}
	if !saved.Slot.Equal(latest) {
		return latest, now
	}
	if saved.Completed || saved.Attempts >= 2 {
		return upcoming, upcoming
	}
	retryAt := saved.checkpointRetryAt
	if saved.Attempts > 0 {
		providerRetry := saved.LastAttempt.Add(dailyRetryDelay)
		if providerRetry.After(retryAt) {
			retryAt = providerRetry
		}
	}
	if !retryAt.Before(deadline) {
		return upcoming, upcoming
	}
	if retryAt.Before(now) {
		retryAt = now
	}
	return latest, retryAt
}

func nextDailyState(previous dailyState, slot time.Time) dailyState {
	return dailyState{Slot: slot.UTC(), SourceCursor: append(json.RawMessage(nil), previous.SourceCursor...)}
}

// CheckpointContext bounds a checkpoint store operation within the caller's deadline.
func CheckpointContext(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(ctx, checkpointTimeout)
}

func (spec Spec) checkpointContext(ctx context.Context) (context.Context, context.CancelFunc) {
	if spec.OrderedDailyCheckpoint {
		return CheckpointContext(ctx)
	}
	return ctx, func() {}
}

func (s *Scheduler) slotContext(ctx context.Context, spec Spec, slot time.Time) (context.Context, context.CancelFunc) {
	if !spec.OrderedDailyCheckpoint {
		return ctx, func() {}
	}
	window := dailyRecoveryWindow
	if schedule, ok := spec.Source.(dailyScheduledSource); ok {
		window = recoveryWindow(schedule)
	}
	return context.WithTimeout(ctx, slot.Add(window).Sub(s.clock()))
}

func (spec Spec) checkpointRetryDelay() time.Duration {
	if spec.OrderedDailyCheckpoint {
		return checkpointRetryDelay
	}
	return dailyRetryDelay
}

func recoveryWindow(source dailyScheduledSource) time.Duration {
	if recoverable, ok := source.(recoverableDailySource); ok && recoverable.RecoveryWindow() > 0 {
		return recoverable.RecoveryWindow()
	}
	return dailyRecoveryWindow
}

func (s *Scheduler) runDaily(ctx context.Context, spec Spec, source dailyScheduledSource, wait func(context.Context, time.Duration) bool) {
	var state dailyState
	var lastSuccess *time.Time
	for {
		loadCtx, cancel := spec.checkpointContext(ctx)
		cp, err := s.store.Load(loadCtx, spec.Name)
		cancel()
		if err == nil {
			lastSuccess = cp.LastSuccessAt
			s.restoreDailyHealth(spec, cp)
			if len(cp.Cursor) > 0 {
				if err := json.Unmarshal(cp.Cursor, &state); err != nil {
					state = dailyState{}
				}
			}
			break
		}
		s.recordFailure(spec.Name, s.clock().UTC(), nil, "checkpoint_load", nil)
		s.logger.Error("checkpoint load failed", "source", spec.Name, "code", "checkpoint_load")
		if !wait(ctx, spec.checkpointRetryDelay()) {
			return
		}
	}
	window := recoveryWindow(source)
	for ctx.Err() == nil {
		now := s.clock()
		if state.pending != nil {
			deadline := state.Slot.Add(window)
			if !spec.OrderedDailyCheckpoint || (now.Before(deadline) && state.checkpointRetryAt.Before(deadline)) {
				if !wait(ctx, state.checkpointRetryAt.Sub(now)) {
					return
				}
				if !spec.OrderedDailyCheckpoint || s.clock().Before(deadline) {
					retryCtx, cancel := s.slotContext(ctx, spec, state.Slot)
					s.retryDailySuccess(retryCtx, spec, &state)
					cancel()
					continue
				}
				now = s.clock()
			}
			state.pending = nil
			state.Completed = true
		}
		slot, runAt := nextDailyAttempt(source, now, state, lastSuccess)
		if !wait(ctx, runAt.Sub(now)) {
			return
		}
		now = s.clock()
		if now.Before(slot) || !now.Before(slot.Add(window)) {
			continue
		}
		if !state.Slot.Equal(slot) {
			state = nextDailyState(state, slot)
		}
		s.runCycle(ctx, spec, &state)
	}
}

func waitDaily(ctx context.Context, delay time.Duration) bool {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return ctx.Err() == nil
	}
}

func (s *Scheduler) retryDailySuccess(ctx context.Context, spec Spec, state *dailyState) {
	if s.saveSuccessfulPoll(ctx, spec, state, *state.pending) {
		state.Completed = true
		state.pending = nil
		return
	}
	state.checkpointRetryAt = s.clock().Add(spec.checkpointRetryDelay())
}

func (s *Scheduler) restoreSupersedingDaily(ctx context.Context, spec Spec, state *dailyState) {
	name := spec.Name
	loadCtx, cancel := spec.checkpointContext(ctx)
	cp, err := s.store.Load(loadCtx, name)
	cancel()
	if err != nil {
		s.recordFailure(name, s.clock().UTC(), nil, "checkpoint_load", nil)
		s.logger.Error("superseding checkpoint load failed", "source", name, "code", "checkpoint_load")
		return
	}
	s.restoreDailyHealth(spec, cp)
	var saved dailyState
	if json.Unmarshal(cp.Cursor, &saved) == nil && !saved.Slot.Before(state.Slot) {
		state.SourceCursor = saved.SourceCursor
		if saved.Slot.Equal(state.Slot) {
			state.Attempts = max(state.Attempts, saved.Attempts)
			if saved.LastAttempt.After(state.LastAttempt) {
				state.LastAttempt = saved.LastAttempt
			}
		}
	}
	if cp.LastSuccessAt != nil && !cp.LastSuccessAt.Before(state.Slot) {
		state.Completed = true
	}
}

func (s *Scheduler) restoreDailyHealth(spec Spec, cp Checkpoint) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if status := s.statuses[spec.Name]; status != nil {
		if spec.OrderedDailyCheckpoint {
			status.LastSummary = nil
		}
		status.LastAttemptAt = cp.LastAttemptAt
		status.LastSuccessAt = cp.LastSuccessAt
		status.LastError = cp.LastError
		status.ConsecutiveFailures = cp.ConsecutiveFailures
		if len(cp.Cursor) > 0 {
			status.Cursor = append(json.RawMessage(nil), cp.Cursor...)
		}
	}
}
