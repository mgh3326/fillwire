package kistape

import (
	"context"
	"errors"
	"time"

	"github.com/mgh3326/fillwire/internal/kst"
	"github.com/mgh3326/fillwire/internal/marketminute"
	"github.com/mgh3326/fillwire/internal/ratebudget"
)

// nxtSession returns the current state and next transition of the tape's
// weekday or calendar-based NXT windows. End times are exclusive.
func nxtSession(at time.Time, calendars ...*marketminute.Calendar) (active bool, next time.Time) {
	var calendar *marketminute.Calendar
	if len(calendars) > 0 {
		calendar = calendars[0]
	}
	local := at.In(kst.Zone)
	day := time.Date(local.Year(), local.Month(), local.Day(), 0, 0, 0, 0, kst.Zone)
	for {
		tradingDay := day.Weekday() != time.Saturday && day.Weekday() != time.Sunday
		open, closeAt := day.Add(9*time.Hour), day.Add(15*time.Hour+30*time.Minute)
		if calendar != nil {
			tradingDay = calendar.KRTradingDay(day)
			if tradingDay {
				open, closeAt, tradingDay = calendar.KRRegularBounds(day)
			}
		}
		if tradingDay {
			windows := make([][2]time.Time, 0, 2)
			if open.Hour() < 9 || (open.Hour() == 9 && open.Minute() == 0) {
				windows = append(windows, [2]time.Time{day.Add(8 * time.Hour), day.Add(8*time.Hour + 50*time.Minute)})
			}
			afterStart := closeAt.Add(10 * time.Minute)
			if afterStart.Before(day.Add(20 * time.Hour)) {
				windows = append(windows, [2]time.Time{afterStart, day.Add(20 * time.Hour)})
			}
			for _, window := range windows {
				if start := window[0]; at.Before(start) {
					return false, start
				}
				if end := window[1]; at.Before(end) {
					return true, end
				}
			}
		}
		day = day.AddDate(0, 0, 1)
	}
}

func (l *Lane) updateNXT(ctx context.Context, session Session, targets []Target) {
	for _, target := range targets {
		if ctx.Err() != nil {
			return
		}
		if !target.NXTEligible {
			continue
		}

		key := regKey{TRNXTBook, target.Symbol}
		active, _ := nxtSession(l.now(), l.cfg.Calendar)

		l.mu.Lock()
		reg := l.regs[key]
		stale := l.stale[key]
		l.mu.Unlock()

		if !active && reg != nil {
			l.removeSubscription(ctx, session, reg)
		}
		if active && reg == nil && !stale {
			if err := l.subscribe(ctx, session, target, key.tr, key.id, false); err != nil {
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
