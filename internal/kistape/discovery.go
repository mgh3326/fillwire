package kistape

import (
	"context"
	"errors"

	"github.com/mgh3326/fillwire/internal/ratebudget"
)

// DiscoveredPriority is the budget priority of a discovered mover's
// registrations (hk 7713): below the fixed targets (0) and their NXT books
// (-1). Admit evicts only strictly lower priorities, so a discovered
// registration never evicts anything, and every other registration of the
// shared budget can evict it.
const DiscoveredPriority = -2

// OriginDiscovery marks record lines of a discovered mover's registrations.
const OriginDiscovery = "discovery"

// discoveredRegistrations is the (tr, key) list of one discovered target in
// admission order: the NXT book first while an NXT window is open (the
// pre-market and after-market moves happen there), then the KRX book and
// trade.
func discoveredRegistrations(t Target, nxtActive bool) [][2]string {
	var out [][2]string
	if nxtActive && t.NXTEligible {
		out = append(out, [2]string{TRNXTBook, t.Symbol})
	}
	return append(out, t.registrations()...)
}

// applyDiscovered brings the discovered registrations in line with the
// current promoted set: registrations of symbols no longer promoted (or of
// an NXT book whose window closed) are removed and their slots released,
// then the promoted symbols are admitted strongest first at
// DiscoveredPriority. A symbol that is already a configured target is left
// to the configured registrations. A refused slot is retried next minute.
// It runs on the subscription loop only.
func (l *Lane) applyDiscovered(ctx context.Context, session Session) {
	if l.cfg.Discovered == nil {
		return
	}
	list, err := l.cfg.Discovered()
	if err != nil {
		// An unreadable or stale promoted set means the discovery loop is
		// not running: its promotions lapse and their slots go back.
		if msg := err.Error(); msg != l.discoveryErr {
			l.discoveryErr = msg
			l.log().Warn("KIS 기록 발굴 종목 목록을 읽지 못해 발굴 구독을 내립니다", "reason", msg)
		}
		list = nil
	} else if l.discoveryErr != "" {
		l.discoveryErr = ""
		l.log().Info("KIS 기록 발굴 종목 목록을 다시 읽습니다")
	}
	fixed := make(map[string]bool, len(l.cfg.Targets))
	for _, t := range l.cfg.Targets {
		if t.Market == MarketKR {
			fixed[t.Symbol] = true
		}
	}
	nxtActive, _ := nxtSession(l.now())
	type wanted struct {
		target  Target
		tr, key string
	}
	// allowed is how many discovered registrations fit: the ones held now
	// plus the free slots, minus the headroom other lanes still need. The
	// strongest movers keep their registrations; the rest are let go.
	// This plan only decides what to give back; every new admission is
	// checked again atomically by AdmitLeaving. Slots of failed removals
	// are charged and not counted as reusable.
	l.mu.Lock()
	held := 0
	for _, reg := range l.regs {
		if reg.origin == OriginDiscovery {
			held++
		}
	}
	l.mu.Unlock()
	allowed := held + l.cfg.Slots.Free() - l.keepMissing()
	var desired []wanted
	want := map[regKey]bool{}
	symbols := 0
	for _, t := range list {
		if t.Market != MarketKR || t.Venue != "KRX" || fixed[t.Symbol] || ValidateTarget(t) != nil {
			continue
		}
		fixed[t.Symbol] = true // dedup
		symbols++
		for _, reg := range discoveredRegistrations(t, nxtActive) {
			if len(desired) >= allowed {
				break
			}
			desired = append(desired, wanted{t, reg[0], reg[1]})
			want[regKey{reg[0], reg[1]}] = true
		}
	}

	l.settleUnsubscribes(ctx, session, want)

	l.mu.Lock()
	var drop []*registration
	for k, reg := range l.regs {
		if reg.origin == OriginDiscovery && !want[regKey{reg.tr, reg.key}] {
			drop = append(drop, reg)
			delete(l.regs, k)
			if stat := l.stats[statKey(reg.tr, reg.key)]; stat != nil {
				stat.subscribed = false
			}
		}
	}
	l.discoveredSymbols = symbols
	l.mu.Unlock()
	for _, reg := range drop {
		l.unsubscribeDiscovered(ctx, session, reg)
	}

	refused := 0
	for _, d := range desired {
		if ctx.Err() != nil {
			return
		}
		id := slotID(d.tr, d.key)
		l.mu.Lock()
		held := l.regs[regKey{d.tr, frameID(d.tr, d.key, d.target)}] != nil
		stale := l.stale[id]
		l.mu.Unlock()
		if held || stale {
			continue
		}
		if err := l.subscribeAt(ctx, session, d.target, d.tr, d.key, DiscoveredPriority, OriginDiscovery); err != nil {
			var refusal *ratebudget.Refusal
			if errors.As(err, &refusal) {
				refused++
				continue
			}
			l.log().Warn("KIS 기록 발굴 구독 실패", "tr", d.tr, "key", d.key, "reason", err.Error())
		}
	}
	if refused > 0 {
		l.refused.Add(uint64(refused))
		l.log().Info("KIS 기록 발굴 구독 일부가 예산 부족으로 대기합니다", "refused", refused, "symbols", symbols)
	}
}

// unsubscribeDiscovered removes a discovered registration from the wire and
// releases its slot. The session drops the lane's reference even when the
// unsubscribe fails, but the broker may still hold the registration, so a
// failure keeps the slot charged and is retried with UnsubscribeUnheld.
func (l *Lane) unsubscribeDiscovered(ctx context.Context, session Session, reg *registration) {
	callCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), subscribeTimeout)
	err := session.Unsubscribe(callCtx, reg.tr, reg.key)
	cancel()
	if err != nil {
		l.mu.Lock()
		l.unsubPending[regKey{reg.tr, reg.key}] = reg
		l.mu.Unlock()
		l.log().Warn("KIS 기록 발굴 구독 해제 실패, 다음 분에 다시 정리합니다", "tr", reg.tr, "key", reg.key, "reason", err.Error())
		return
	}
	l.cfg.Slots.Release(slotID(reg.tr, reg.key))
}

// settleUnsubscribes handles the registrations whose unsubscribe failed. A
// pair wanted again leaves the list with its slot still charged; the
// admission pass subscribes it again, which takes a real session
// reference. The others are cleaned up with UnsubscribeUnheld, which never
// reaches the wire while another lane holds the pair, and their slots are
// released once it succeeds.
func (l *Lane) settleUnsubscribes(ctx context.Context, session Session, want map[regKey]bool) {
	l.mu.Lock()
	pending := make([]*registration, 0, len(l.unsubPending))
	for k, reg := range l.unsubPending {
		if want[k] {
			delete(l.unsubPending, k)
			continue
		}
		pending = append(pending, reg)
	}
	l.mu.Unlock()
	for _, reg := range pending {
		callCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), subscribeTimeout)
		err := session.UnsubscribeUnheld(callCtx, reg.tr, reg.key)
		cancel()
		if err != nil {
			continue
		}
		l.mu.Lock()
		delete(l.unsubPending, regKey{reg.tr, reg.key})
		l.mu.Unlock()
		l.cfg.Slots.Release(slotID(reg.tr, reg.key))
	}
}

// keepMissing is the number of Keep slot ids not held now.
func (l *Lane) keepMissing() int {
	if l.cfg.Keep == nil {
		return 0
	}
	held := map[string]bool{}
	for _, h := range l.cfg.Slots.Held() {
		held[h.ID] = true
	}
	missing := 0
	for _, id := range l.cfg.Keep() {
		if !held[id] {
			missing++
		}
	}
	return missing
}
