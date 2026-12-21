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
	dailyRetryDelay     = 5 * time.Minute
	dailyRecoveryWindow = 15 * time.Minute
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

func (s *Scheduler) runDaily(ctx context.Context, spec Spec, source dailyScheduledSource) {
	var state dailyState
	var lastSuccess *time.Time
	for {
		cp, err := s.store.Load(ctx, spec.Name)
		if err == nil {
			lastSuccess = cp.LastSuccessAt
			s.restoreDailyHealth(spec.Name, cp)
			if len(cp.Cursor) > 0 {
				if err := json.Unmarshal(cp.Cursor, &state); err != nil {
					state = dailyState{}
				}
			}
			break
		}
		s.recordFailure(spec.Name, s.clock().UTC(), nil, "checkpoint_load", nil)
		s.logger.Error("checkpoint load failed", "source", spec.Name, "code", "checkpoint_load")
		if !waitDaily(ctx, dailyRetryDelay) {
			return
		}
	}
	for ctx.Err() == nil {
		now := s.clock()
		if state.pending != nil {
			if !waitDaily(ctx, state.checkpointRetryAt.Sub(now)) {
				return
			}
			s.retryDailySuccess(ctx, spec.Name, &state)
			continue
		}
		slot, runAt := nextDailyAttempt(source, now, state, lastSuccess)
		if !waitDaily(ctx, runAt.Sub(now)) {
			return
		}
		now = s.clock()
		window := dailyRecoveryWindow
		if recoverable, ok := source.(recoverableDailySource); ok && recoverable.RecoveryWindow() > 0 {
			window = recoverable.RecoveryWindow()
		}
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

func (s *Scheduler) retryDailySuccess(ctx context.Context, name string, state *dailyState) {
	if s.saveSuccessfulPoll(ctx, name, *state.pending) {
		state.Completed = true
		state.pending = nil
		return
	}
	state.checkpointRetryAt = s.clock().Add(dailyRetryDelay)
}

func (s *Scheduler) restoreDailyHealth(name string, cp Checkpoint) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if status := s.statuses[name]; status != nil {
		status.LastAttemptAt = cp.LastAttemptAt
		status.LastSuccessAt = cp.LastSuccessAt
		status.LastError = cp.LastError
		status.ConsecutiveFailures = cp.ConsecutiveFailures
		if len(cp.Cursor) > 0 {
			status.Cursor = append(json.RawMessage(nil), cp.Cursor...)
		}
	}
}
