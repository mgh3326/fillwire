package kistape

import (
	"container/list"
	"context"
	"maps"
	"slices"
	"sync/atomic"
	"time"
)

var heartbeatSequence atomic.Uint64

type tapeDestination struct{ stream, market string }

// Each destination retries independently. Lane.mu orders producers with the
// destination writer and bounds the queued frames separately from markers.
type writeQueue struct {
	dest   tapeDestination
	items  list.List
	frames int
	work   chan struct{}
	gaps   map[gapScope]*dropBurst
}

type subscriptionStatus interface {
	SubscriptionStatus(tr, key string) (disconnectedAt time.Time, active bool)
}

func (l *Lane) frameRegistrationLocked(key regKey) *registration {
	if reg := l.regs[key]; reg != nil {
		return reg
	}
	return l.pending[key]
}

func (l *Lane) syncRegistrationLocked(reg *registration, at time.Time, pending bool) bool {
	status, observable := l.session.(subscriptionStatus)
	disconnectedAt, active := time.Time{}, !pending
	if observable {
		disconnectedAt, active = status.SubscriptionStatus(reg.tr, reg.key)
	}
	if !reg.started {
		// Subscribe may still be returning from the ACK when the reader
		// dispatches the first frame. The wire status already confirms it.
		if pending && !active {
			return false
		}
		l.resyncLocked(reg, at, "attach")
		reg.started = true
		reg.online = active
		reg.disconnectedAt = disconnectedAt
		return active
	}
	if disconnectedAt.After(reg.disconnectedAt) {
		l.resyncLocked(reg, disconnectedAt.UTC(), "disconnect")
		reg.disconnectedAt = disconnectedAt
		reg.online = false
	}
	if active && !reg.online {
		l.resyncLocked(reg, at, "reconnect")
	}
	reg.online = active
	return active
}

// A daily partition must carry the gaps for its own receipt times, even
// when a burst is flushed after UTC midnight.
type gapScope struct {
	venue string
	day   time.Time
}

type dropBurst struct {
	first, last time.Time
	count       uint64
	symbols     map[string]struct{} // nil if any dropped row has unknown scope
}

func (q *writeQueue) noteGap(item writeItem) {
	at := item.line.ReceivedAt
	scope := gapScope{item.line.Venue, at.UTC().Truncate(24 * time.Hour)}
	burst := q.gaps[scope]
	if burst == nil {
		burst = &dropBurst{first: at, last: at, symbols: make(map[string]struct{})}
		q.gaps[scope] = burst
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

func (l *Lane) flushGapsLocked(q *writeQueue) {
	// Flush older days first so a single burst straddling midnight
	// cannot roll the writer forward before its earlier gap is recorded.
	scopes := slices.SortedFunc(maps.Keys(q.gaps), func(a, b gapScope) int {
		return a.day.Compare(b.day)
	})
	for _, scope := range scopes {
		burst := q.gaps[scope]
		var symbols []string
		for symbol := range burst.symbols {
			symbols = append(symbols, symbol)
		}
		slices.Sort(symbols)
		first, last := burst.first.UnixNano(), burst.last.UnixNano()
		q.push(writeItem{q.dest.stream, q.dest.market, recordLine{
			Kind: "gap", ReceivedAt: burst.last.UTC(), Session: l.cfg.Session,
			Market: q.dest.market, Venue: scope.venue, Reason: "queue_drop",
			Symbols: symbols, FirstDroppedReceiptNS: &first, LastDroppedReceiptNS: &last,
			DroppedRows: burst.count,
		}})
		delete(q.gaps, scope)
	}
}

func (l *Lane) resyncLocked(reg *registration, at time.Time, reason string) {
	q := l.queues[tapeDestination{reg.stream, reg.market}]
	l.flushGapsLocked(q)
	q.push(writeItem{reg.stream, reg.market, recordLine{
		Kind: "resync", ReceivedAt: at, Session: l.cfg.Session,
		Market: reg.market, Venue: reg.venue, Symbol: reg.symbol, Reason: reason,
	}})
}

// Markers bypass frame capacity but share FIFO ordering with frames.
func (q *writeQueue) push(item writeItem) {
	q.items.PushBack(item)
	q.signal()
}

func (q *writeQueue) signal() {
	select {
	case q.work <- struct{}{}:
	default:
	}
}

func (l *Lane) nextWrite(q *writeQueue) (writeItem, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if q.items.Len() == 0 {
		l.flushGapsLocked(q)
	}
	front := q.items.Front()
	if front == nil {
		return writeItem{}, false
	}
	item := q.items.Remove(front).(writeItem)
	switch item.line.Kind {
	case "book", "trade", "frame_error":
		q.frames--
	}
	if q.items.Len() > 0 || len(q.gaps) > 0 {
		q.signal()
	}
	return item, true
}

func (l *Lane) queueHeartbeats(q *writeQueue) int {
	l.mu.Lock()
	defer l.mu.Unlock()
	// The full queue still belongs to the current drop burst.
	if l.closed || q.frames == l.cfg.Buffer {
		return 0
	}
	l.flushGapsLocked(q)
	at := l.now().UTC()
	count := 0
	for _, reg := range l.regs {
		if reg.stream != StreamBook || reg.market != q.dest.market || !l.syncRegistrationLocked(reg, at, false) {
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
		q.push(writeItem{reg.stream, reg.market, line})
		count++
	}
	return count
}

func (l *Lane) writeLoop(ctx context.Context, q *writeQueue) {
	ticker := time.NewTicker(heartbeatInterval)
	defer ticker.Stop()
	pendingHeartbeats := 0
	for ctx.Err() == nil {
		select {
		case <-ctx.Done():
		case <-ticker.C:
			// Keep at most one batch in flight. Use the current clock in
			// queueHeartbeats so a stalled writer cannot replay old ticks.
			if q.dest.stream == StreamBook && pendingHeartbeats == 0 && ctx.Err() == nil {
				pendingHeartbeats = l.queueHeartbeats(q)
			}
		case <-q.work:
			item, ok := l.nextWrite(q)
			if !ok {
				continue
			}
			if !l.writeWithRetry(ctx, item) {
				// Do not write past a failed row during shutdown. A later
				// heartbeat could otherwise certify missing evidence.
				l.dropUnwritten(q, 1)
				return
			}
			if item.line.Kind == "heartbeat" {
				pendingHeartbeats--
			}
		}
	}
	l.drain(q)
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

func (l *Lane) drain(q *writeQueue) {
	deadline := time.Now().Add(drainTimeout)
	for {
		item, ok := l.nextWrite(q)
		if !ok {
			return
		}
		if !time.Now().Before(deadline) || !l.writeOne(item) {
			l.dropUnwritten(q, 1)
			return
		}
	}
}

func (l *Lane) dropUnwritten(q *writeQueue, count uint64) {
	l.mu.Lock()
	count += uint64(q.items.Len())
	q.items.Init()
	q.frames = 0
	clear(q.gaps)
	l.mu.Unlock()
	l.dropped.Add(count)
	l.log().Warn("KIS 기록 종료 중 쓰지 못한 라인을 버립니다", "dropped", count)
}
