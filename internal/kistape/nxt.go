package kistape

import (
	"context"
	"errors"
	"time"

	"github.com/mgh3326/fillwire/internal/kst"
	"github.com/mgh3326/fillwire/internal/ratebudget"
)

// nxtSession returns the current state and next transition of the tape's
// weekday NXT windows. End times are exclusive.
func nxtSession(at time.Time) (active bool, next time.Time) {
	local := at.In(kst.Zone)
	day := time.Date(local.Year(), local.Month(), local.Day(), 0, 0, 0, 0, kst.Zone)
	for {
		if day.Weekday() != time.Saturday && day.Weekday() != time.Sunday {
			for _, window := range [][2]time.Duration{
				{8 * time.Hour, 8*time.Hour + 50*time.Minute},
				{15*time.Hour + 40*time.Minute, 20 * time.Hour},
			} {
				if start := day.Add(window[0]); at.Before(start) {
					return false, start
				}
				if end := day.Add(window[1]); at.Before(end) {
					return true, end
				}
			}
		}
		day = day.AddDate(0, 0, 1)
	}
}

func (l *Lane) updateNXT(ctx context.Context, session Session) {
	for _, target := range l.cfg.Targets {
		if ctx.Err() != nil {
			return
		}
		if !target.NXTEligible {
			continue
		}

		key := regKey{TRNXTBook, target.Symbol}
		id := slotID(key.tr, key.id)
		active, _ := nxtSession(l.now())

		l.mu.Lock()
		reg := l.regs[key]
		stale := l.stale[id]
		if !active && reg != nil {
			delete(l.regs, key)
			l.stats[statKey(key.tr, key.id)].subscribed = false
		}
		l.mu.Unlock()

		if !active && reg != nil {
			callCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), subscribeTimeout)
			err := session.Unsubscribe(callCtx, key.tr, key.id)
			cancel()
			if err != nil {
				l.mu.Lock()
				l.stale[id] = true
				l.mu.Unlock()
				l.log().Warn("KIS NXT 기록 구독 해제 실패", "key", key.id, "reason", err.Error())
			} else {
				l.cfg.Slots.Release(id)
			}
		}
		if active && reg == nil && !stale {
			if err := l.subscribe(ctx, session, target, key.tr, key.id); err != nil {
				var refusal *ratebudget.Refusal
				if errors.As(err, &refusal) {
					l.refused.Add(1)
					l.log().Warn("KIS NXT 기록 구독 예산 거부", "key", key.id, "code", string(refusal.Code))
				} else {
					l.log().Warn("KIS NXT 기록 구독 실패", "key", key.id, "reason", err.Error())
				}
			}
		}
	}
}
