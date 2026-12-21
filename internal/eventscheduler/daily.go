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
}

func nextDailyAttempt(source dailyScheduledSource, now time.Time, saved dailyState, lastSuccess *time.Time) (slot, runAt time.Time) {
	upcoming := source.NextPoll(now)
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
	retryAt := saved.LastAttempt.Add(dailyRetryDelay)
	if !retryAt.Before(deadline) {
		return upcoming, upcoming
	}
	if retryAt.Before(now) {
		retryAt = now
	}
	return latest, retryAt
}

func (s *Scheduler) runDaily(ctx context.Context, spec Spec, source dailyScheduledSource) {
	var state dailyState
	var lastSuccess *time.Time
	for {
		cp, err := s.store.Load(ctx, spec.Name)
		if err == nil {
			lastSuccess = cp.LastSuccessAt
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
		slot, runAt := nextDailyAttempt(source, now, state, lastSuccess)
		if !waitDaily(ctx, runAt.Sub(now)) {
			return
		}
		now = s.clock()
		if now.Before(slot) || !now.Before(slot.Add(dailyRecoveryWindow)) {
			continue
		}
		if !state.Slot.Equal(slot) {
			state = dailyState{Slot: slot.UTC()}
		}
		state.Attempts++
		state.LastAttempt = now.UTC()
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
