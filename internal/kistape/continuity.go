package kistape

import (
	"container/list"
	"context"
	"slices"
	"sync/atomic"
	"time"
)

var heartbeatSequence atomic.Uint64

type tapeDestination struct{ stream, market string }

// Each destination retries independently. Lane.mu orders producers with the
// destination writer and bounds the queued frames separately from markers.
type writeQueue struct {
	dest       tapeDestination
	items      list.List
	frames     int
	work       chan struct{}
	gaps       map[string]*dropBurst
	boundaries map[regKey]boundaryWindow
	epoch      uint64
}

type subscriptionStatus interface {
	SubscriptionStatus(tr, key string) (ackedAt, lostAt time.Time)
}

func (l *Lane) frameRegistrationLocked(key regKey) *registration {
	if reg := l.regs[key]; reg != nil {
		return reg
	}
	return l.pending[key]
}

func (l *Lane) syncRegistrationLocked(reg *registration, at time.Time, pending bool) bool {
	status, observable := l.session.(subscriptionStatus)
	var ackedAt, lostAt time.Time
	if observable {
		ackedAt, lostAt = status.SubscriptionStatus(reg.tr, reg.key)
	}
	if !reg.started {
		if pending && ackedAt.IsZero() {
			return false
		}
		attachedAt := at
		if !ackedAt.IsZero() {
			attachedAt = ackedAt
			if reg.since.After(attachedAt) {
				attachedAt = reg.since
			}
		}
		l.resyncLocked(reg, attachedAt.UTC(), "attach")
		reg.started = true
		reg.ackedAt, reg.lostAt = ackedAt, lostAt
		return !observable || !ackedAt.IsZero()
	}
	if lostAt.After(reg.lostAt) {
		l.resyncLocked(reg, lostAt.UTC(), "disconnect")
		reg.lostAt = lostAt
	}
	if !ackedAt.IsZero() && !ackedAt.Equal(reg.ackedAt) {
		l.resyncLocked(reg, ackedAt.UTC(), "reconnect")
		reg.ackedAt = ackedAt
	}
	return !observable || !ackedAt.IsZero()
}

type dropBurst struct {
	first, last time.Time
	count       uint64
	symbols     map[string]struct{} // nil if any dropped row has unknown scope
}

func (q *writeQueue) noteGap(item writeItem) {
	at := item.line.ReceivedAt
	scope := item.line.Venue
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
	for venue, burst := range q.gaps {
		var symbols []string
		for symbol := range burst.symbols {
			symbols = append(symbols, symbol)
		}
		slices.Sort(symbols)
		first, last := burst.first.UnixNano(), burst.last.UnixNano()
		q.push(writeItem{q.dest.stream, q.dest.market, recordLine{
			Kind: "gap", ReceivedAt: burst.last.UTC(), Session: l.cfg.Session,
			Market: q.dest.market, Venue: venue, Reason: "queue_drop",
			Symbols: symbols, FirstDroppedReceiptNS: &first, LastDroppedReceiptNS: &last,
			DroppedRows: burst.count,
		}}, regKey{})
		delete(q.gaps, venue)
	}
}

func (l *Lane) resyncLocked(reg *registration, at time.Time, reason string) {
	q := l.queues[tapeDestination{reg.stream, reg.market}]
	item := writeItem{reg.stream, reg.market, recordLine{
		Kind: "resync", ReceivedAt: at, Session: l.cfg.Session,
		Market: reg.market, Venue: reg.venue, Symbol: reg.symbol, Reason: reason,
	}}
	// A frame or heartbeat seals preceding boundaries. Within one interval,
	// retain the first loss boundary, the latest attach, and the latest
	// later state change. Moving replacements to the tail preserves order.
	key := regKey{reg.tr, reg.key}
	window := q.boundaries[key]
	if window.epoch != q.epoch {
		window = boundaryWindow{epoch: q.epoch}
	}
	switch {
	case window.first == nil:
		window.first = q.push(item, key)
	case reason == "attach":
		window.attach = q.replaceBoundary(window.attach, item, key)
	default:
		window.latest = q.replaceBoundary(window.latest, item, key)
	}
	q.boundaries[key] = window
}

type boundaryWindow struct {
	epoch                 uint64
	first, attach, latest *list.Element
}

type queuedWrite struct {
	item     writeItem
	boundary regKey
}

func (q *writeQueue) replaceBoundary(previous *list.Element, item writeItem, key regKey) *list.Element {
	if previous != nil {
		q.items.Remove(previous)
	}
	return q.push(item, key)
}

// Markers bypass frame capacity but share FIFO ordering with frames.
func (q *writeQueue) push(item writeItem, boundary regKey) *list.Element {
	switch item.line.Kind {
	case "book", "trade", "frame_error", "heartbeat":
		q.epoch++
	}
	entry := q.items.PushBack(queuedWrite{item, boundary})
	q.signal()
	return entry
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
	queued := q.items.Remove(front).(queuedWrite)
	if queued.boundary != (regKey{}) {
		window := q.boundaries[queued.boundary]
		switch front {
		case window.first:
			// The first durable or in-flight boundary is no longer mutable.
			window.first = nil
		case window.attach:
			window.attach = nil
		case window.latest:
			window.latest = nil
		}
		if window.first == nil && window.attach == nil && window.latest == nil {
			delete(q.boundaries, queued.boundary)
		} else {
			q.boundaries[queued.boundary] = window
		}
	}
	item := queued.item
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
		q.push(writeItem{reg.stream, reg.market, line}, regKey{})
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
	clear(q.boundaries)
	l.mu.Unlock()
	l.dropped.Add(count)
	l.log().Warn("KIS 기록 종료 중 쓰지 못한 라인을 버립니다", "dropped", count)
}
