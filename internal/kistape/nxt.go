package kistape

import (
	"context"
	"errors"
	"time"

	"github.com/mgh3326/fillwire/internal/gokis/kis/ws"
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

// nxtTradeState tracks a lent trade or an interrupted exchange that needs
// recovery. A lent trade remains parked even if its NXT book is displaced.
type nxtTradeState uint8

const (
	tradeLent nxtTradeState = iota + 1
	tradeNeedsRestore
	tradeRestoredRetryNXT
)

func (l *Lane) nxtMode() (active, lending bool) {
	active, end := nxtSession(l.now(), l.cfg.Calendar)
	// The calendar's morning window ends at 08:50. The afternoon ends at 20:00.
	return active, active && (!l.cfg.PreserveAfternoonTrades || end.In(kst.Zone).Hour() < 9)
}

func (l *Lane) subscribeNXT(ctx context.Context, session Session, target Target, lending bool) error {
	symbol := target.Symbol
	if l.nxtTrades[symbol] == tradeLent {
		return l.subscribeBorrowedNXT(ctx, session, target, true)
	}
	err := l.subscribe(ctx, session, target, TRNXTBook, symbol, false)
	if err == nil && l.nxtTrades[symbol] == tradeRestoredRetryNXT {
		delete(l.nxtTrades, symbol)
	}
	var refusal *ratebudget.Refusal
	if !lending || !errors.As(err, &refusal) || refusal.Code != ratebudget.CodeBudgetCut {
		return err
	}

	trade := regKey{TRKRTrade, symbol}
	l.mu.Lock()
	reg := l.regs[trade]
	l.mu.Unlock()
	if reg == nil || ctx.Err() != nil {
		return err
	}
	// The ordinary removal path keeps an unconfirmed unsubscribe charged.
	// The session drops its reconnect reference even on failure, so recover
	// the trade through the stale sweep before trying to lend it again.
	if !l.removeSubscription(ctx, session, reg) {
		l.nxtTrades[symbol] = tradeNeedsRestore
		return errors.New("kistape: KRX trade removal unconfirmed")
	}
	return l.subscribeBorrowedNXT(ctx, session, target, false)
}

func (l *Lane) subscribeBorrowedNXT(ctx context.Context, session Session, target Target, existingLoan bool) error {
	symbol := target.Symbol
	// Keep the borrowed slot at the trade's priority. The opening
	// auction can otherwise take it before the trade comes back.
	err := l.subscribeAtPriority(ctx, session, target, TRNXTBook, symbol, 0, false)
	if err == nil {
		l.nxtTrades[symbol] = tradeLent
		return nil
	}

	rejected := errors.Is(err, ws.ErrSubscribeFailed)
	// A temporary failure to re-admit the book leaves the loan parked.
	if existingLoan && !rejected {
		return err
	}

	// The failed NXT admission may still be charged if rollback was
	// unconfirmed. Attempt the trade now and retry if no slot is available.
	l.nxtTrades[symbol] = tradeNeedsRestore
	if rejected {
		l.nxtRejected[symbol] = true
	}
	var restored AttachResult
	l.restoreNXTTrade(ctx, session, target, !rejected, &restored)
	return err
}

func (l *Lane) restoreNXTTrade(ctx context.Context, session Session, target Target, retry bool, result *AttachResult) {
	key := regKey{TRKRTrade, target.Symbol}
	l.mu.Lock()
	stale := l.stale[key]
	l.mu.Unlock()
	if stale || ctx.Err() != nil {
		return
	}
	err := l.subscribe(ctx, session, target, key.tr, key.id, false)
	l.countSubscribe(ctx, key.tr, key.id, err, result)
	if err == nil {
		if retry {
			l.nxtTrades[key.id] = tradeRestoredRetryNXT
		} else {
			delete(l.nxtTrades, key.id)
		}
	}
}

func (l *Lane) restoreNXTTrades(ctx context.Context, session Session, targets []Target, active bool) int {
	if len(l.nxtTrades) == 0 {
		return 0
	}
	var result AttachResult
	for _, target := range targets {
		if target.Market != MarketKR {
			continue
		}
		state := l.nxtTrades[target.Symbol]
		parked := active && target.NXTEligible
		switch {
		case state == tradeRestoredRetryNXT && !parked:
			delete(l.nxtTrades, target.Symbol)
		case state == tradeNeedsRestore || (state == tradeLent && !parked):
			if !parked {
				l.nxtTrades[target.Symbol] = tradeNeedsRestore
			}
			l.restoreNXTTrade(ctx, session, target, parked && !l.nxtRejected[target.Symbol], &result)
		}
	}
	return result.Admitted
}

func (l *Lane) retryNXTTrades(ctx context.Context, session Session, targets []Target) {
	active, lending := l.nxtMode()
	if active != l.nxtActive {
		// The boundary pass handles releases before any restores.
		return
	}
	pending := false
	for _, state := range l.nxtTrades {
		if state != tradeLent {
			pending = true
			break
		}
	}
	if !pending {
		return
	}
	l.sweepStale(ctx, session)
	l.restoreNXTTrades(ctx, session, targets, active)
	if !lending {
		return
	}
	for _, target := range targets {
		if target.Market != MarketKR || !target.NXTEligible || l.nxtTrades[target.Symbol] != tradeRestoredRetryNXT || ctx.Err() != nil {
			continue
		}
		l.admitNXT(ctx, session, target, lending, &AttachResult{})
	}
}

func (l *Lane) admitNXT(ctx context.Context, session Session, target Target, lending bool, result *AttachResult) {
	key := regKey{TRNXTBook, target.Symbol}
	l.mu.Lock()
	skip := l.regs[key] != nil || l.stale[key] || l.nxtRejected[key.id]
	l.mu.Unlock()
	if skip {
		return
	}
	err := l.subscribeNXT(ctx, session, target, lending)
	l.countSubscribe(ctx, key.tr, key.id, err, result)
}

func (l *Lane) updateNXT(ctx context.Context, session Session, targets []Target) {
	active, lending := l.nxtMode()
	wasActive := l.nxtActive
	l.nxtActive = active
	if active {
		var result AttachResult
		lent := 0
		for _, target := range targets {
			if !target.NXTEligible || ctx.Err() != nil {
				continue
			}
			if stillActive, _ := l.nxtMode(); !stillActive {
				break
			}
			wasLent := l.nxtTrades[target.Symbol] == tradeLent
			l.admitNXT(ctx, session, target, lending, &result)
			if !wasLent && l.nxtTrades[target.Symbol] == tradeLent {
				lent++
			}
		}
		if !wasActive {
			l.log().Info("KIS NXT 기록 창 시작", "subscribed", result.Admitted, "lent", lent, "refused", result.Refused)
		}
		return
	}
	clear(l.nxtRejected)
	l.mu.Lock()
	var books []*registration
	for key, reg := range l.regs {
		if key.tr == TRNXTBook {
			books = append(books, reg)
		}
	}
	l.mu.Unlock()
	for _, reg := range books {
		l.removeSubscription(ctx, session, reg)
	}
	restored := l.restoreNXTTrades(ctx, session, targets, false)
	if wasActive {
		l.log().Info("KIS NXT 기록 창 종료", "restored", restored)
	}
}
