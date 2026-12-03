package kistape

import (
	"context"
	"maps"
	"slices"
	"sync/atomic"
	"time"
)

var heartbeatSequence atomic.Uint64

// A daily partition must carry the gaps for its own receipt times, even
// when a burst is flushed after UTC midnight.
type gapScope struct {
	stream, market, venue string
	day                   time.Time
}

type dropBurst struct {
	first, last time.Time
	count       uint64
	symbols     map[string]struct{} // nil if any dropped row has unknown scope
}

func (l *Lane) noteGapLocked(item writeItem) {
	at := item.line.ReceivedAt
	scope := gapScope{item.stream, item.market, item.line.Venue, at.UTC().Truncate(24 * time.Hour)}
	burst := l.gaps[scope]
	if burst == nil {
		burst = &dropBurst{first: at, last: at, symbols: make(map[string]struct{})}
		l.gaps[scope] = burst
	}
	if at.Before(burst.first) {
		burst.first = at
	}
	if at.After(burst.last) {
		burst.last = at
	}
	burst.count++
	if item.line.Symbol == "" {
		burst.symbols = nil
	} else if burst.symbols != nil {
		burst.symbols[item.line.Symbol] = struct{}{}
	}
}

func (l *Lane) flushGapsLocked() {
	// Flush older days first so a single burst straddling midnight
	// cannot roll the writer forward before its earlier gap is recorded.
	scopes := slices.SortedFunc(maps.Keys(l.gaps), func(a, b gapScope) int {
		return a.day.Compare(b.day)
	})
	for _, scope := range scopes {
		burst := l.gaps[scope]
		var symbols []string
		for symbol := range burst.symbols {
			symbols = append(symbols, symbol)
		}
		slices.Sort(symbols)
		first, last := burst.first.UnixNano(), burst.last.UnixNano()
		l.queueLocked(writeItem{scope.stream, scope.market, recordLine{
			Kind: "gap", ReceivedAt: burst.last.UTC(), Session: l.cfg.Session,
			Market: scope.market, Venue: scope.venue, Reason: "queue_drop",
			Symbols: symbols, FirstDroppedReceiptNS: &first, LastDroppedReceiptNS: &last,
			DroppedRows: burst.count,
		}})
		delete(l.gaps, scope)
	}
}

func (l *Lane) resyncLocked(reg *registration, at time.Time, reason string) {
	l.flushGapsLocked()
	l.queueLocked(writeItem{reg.stream, reg.market, recordLine{
		Kind: "resync", ReceivedAt: at, Session: l.cfg.Session,
		Market: reg.market, Venue: reg.venue, Symbol: reg.symbol, Reason: reason,
	}})
}

// Markers bypass frame capacity but share FIFO ordering with frames.
func (l *Lane) queueLocked(item writeItem) {
	l.queue.PushBack(item)
	l.signalWorkLocked()
}

func (l *Lane) signalWorkLocked() {
	select {
	case l.work <- struct{}{}:
	default:
	}
}

func (l *Lane) nextWrite() (writeItem, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.queue.Len() == 0 {
		l.flushGapsLocked()
	}
	front := l.queue.Front()
	if front == nil {
		return writeItem{}, false
	}
	item := l.queue.Remove(front).(writeItem)
	switch item.line.Kind {
	case "book", "trade", "frame_error":
		l.frames--
	}
	if l.queue.Len() > 0 || len(l.gaps) > 0 {
		l.signalWorkLocked()
	}
	return item, true
}

func (l *Lane) queueHeartbeats() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return 0
	}
	l.flushGapsLocked()
	at := l.now().UTC()
	count := 0
	for _, reg := range l.regs {
		if reg.stream != StreamBook {
			continue
		}
		line := recordLine{
			Kind: "heartbeat", ReceivedAt: at, Session: l.cfg.Session,
			Market: reg.market, Venue: reg.venue, TR: reg.tr, Symbol: reg.symbol,
			Sequence: heartbeatSequence.Add(1),
		}
		if !reg.lastBook.IsZero() {
			last := reg.lastBook.UTC()
			line.LastBookReceiptAt = &last
		}
		l.queueLocked(writeItem{reg.stream, reg.market, line})
		count++
	}
	return count
}

func (l *Lane) writeLoop(ctx context.Context) {
	ticker := time.NewTicker(heartbeatInterval)
	defer ticker.Stop()
	pendingHeartbeats := 0
	for ctx.Err() == nil {
		select {
		case <-ctx.Done():
		case <-ticker.C:
			// Keep at most one batch in flight. Use the current clock in
			// queueHeartbeats so a stalled writer cannot replay old ticks.
			if pendingHeartbeats == 0 && ctx.Err() == nil {
				pendingHeartbeats = l.queueHeartbeats()
			}
		case <-l.work:
			item, ok := l.nextWrite()
			if !ok {
				continue
			}
			if !l.writeWithRetry(ctx, item) {
				// Do not write past a failed row during shutdown. A later
				// heartbeat could otherwise certify missing evidence.
				l.dropUnwritten(1)
				return
			}
			if item.line.Kind == "heartbeat" {
				pendingHeartbeats--
			}
		}
	}
	l.drain()
}

func (l *Lane) writeWithRetry(ctx context.Context, item writeItem) bool {
	// Hold the failed row at the head so a later heartbeat cannot
	// pass a failed append or an unpublished resync.
	for !l.writeOne(item) {
		timer := time.NewTimer(time.Second)
		select {
		case <-ctx.Done():
			timer.Stop()
			return false
		case <-timer.C:
		}
	}
	return true
}

func (l *Lane) drain() {
	deadline := time.Now().Add(drainTimeout)
	for {
		item, ok := l.nextWrite()
		if !ok {
			return
		}
		if !time.Now().Before(deadline) || !l.writeOne(item) {
			l.dropUnwritten(1)
			return
		}
	}
}

func (l *Lane) dropUnwritten(count uint64) {
	l.mu.Lock()
	count += uint64(l.queue.Len())
	l.queue.Init()
	l.frames = 0
	clear(l.gaps)
	l.mu.Unlock()
	l.dropped.Add(count)
	l.log().Warn("KIS 기록 종료 중 쓰지 못한 라인을 버립니다", "dropped", count)
}
