package chartapi

import (
	"sync"
	"time"
)

// What the service remembers about final slots a fetch answered without a bar,
// so a chart of an already filled range does not ask the exchange again on
// every request (hk 10408). It lives in memory only and is lost on restart.
const (
	// absentAge is how long a slot must have been final for an empty answer to
	// count as settled.
	absentAge = 24 * time.Hour
	// absentSettledTTL keeps a settled empty slot, absentRecentTTL a slot that
	// became final less than absentAge ago, and unservedTTL a slot every
	// source answered without being able to serve it.
	absentSettledTTL = 24 * time.Hour
	absentRecentTTL  = 10 * time.Minute
	unservedTTL      = 10 * time.Minute
	// maxRememberedSlots bounds the memory over all series.
	maxRememberedSlots = 200_000
)

type rememberedSlot struct {
	expires time.Time
	// unserved marks a slot no source could serve; otherwise the exchange
	// answered that it has no bar.
	unserved bool
	// failed is the window of the read that could not serve an unserved slot.
	// A source may fail a window only because it cannot reach its far end, so
	// the entry holds only against a read that would contain it.
	failed Range
}

// repeats reports whether a read of ask would contain the read of failed, and
// so could do no better.
func repeats(ask, failed Range) bool {
	return !ask.From.After(failed.From) && !ask.Until.Before(failed.Until)
}

type rememberedSeries struct {
	slots map[int64]rememberedSlot
	// recorded orders series by their last record, for eviction.
	recorded uint64
}

// slotMemory is the (Series, slot) memory. The zero value is not usable.
type slotMemory struct {
	mu     sync.Mutex
	series map[Series]*rememberedSeries
	count  int
	limit  int
	seq    uint64
}

func newSlotMemory(limit int) *slotMemory {
	return &slotMemory{series: make(map[Series]*rememberedSeries), limit: limit}
}

// split takes the slots with a live entry out of missing; next is the series'
// Schedule.Next. It returns the slots still unknown, the remembered ones (by
// slot, true when unserved) and whether any of those is unserved. An unserved
// entry counts only when the read this request would make, from the first to
// the last slot not known to be absent, repeats the one that failed.
func (m *slotMemory) split(series Series, missing []time.Time, next func(time.Time) time.Time, now time.Time) (unknown []time.Time, remembered map[int64]bool, unserved bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	entries := m.series[series]
	if entries == nil {
		return missing, nil, false
	}
	live := func(slot time.Time) (rememberedSlot, bool) {
		entry, ok := entries.slots[slot.UnixNano()]
		return entry, ok && now.Before(entry.expires)
	}
	remembered = make(map[int64]bool)
	var open []time.Time
	for _, slot := range missing {
		if entry, ok := live(slot); ok && !entry.unserved {
			remembered[slot.UnixNano()] = false
			continue
		}
		open = append(open, slot)
	}
	if len(open) == 0 {
		return nil, remembered, false
	}
	ask := Range{From: open[0], Until: next(open[len(open)-1])}
	for _, slot := range open {
		if entry, ok := live(slot); ok && repeats(ask, entry.failed) {
			remembered[slot.UnixNano()] = true
			unserved = true
			continue
		}
		unknown = append(unknown, slot)
	}
	return unknown, remembered, unserved
}

// record applies one finished fetch: a slot that got a bar is forgotten, and
// the slots of add are remembered. add is ascending by slot.
func (m *slotMemory) record(series Series, bars []Bar, add []slotRecord, now time.Time) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if entries := m.series[series]; entries != nil {
		for _, bar := range bars {
			key := bar.Time.UnixNano()
			if _, ok := entries.slots[key]; ok {
				delete(entries.slots, key)
				m.count--
			}
		}
		if len(entries.slots) == 0 {
			delete(m.series, series)
		}
	}
	if len(add) == 0 {
		return
	}
	m.seq++
	if entries := m.series[series]; entries != nil {
		entries.recorded = m.seq
	}
	m.makeRoom(series, add, now)
	entries := m.series[series]
	if entries == nil {
		entries = &rememberedSeries{slots: make(map[int64]rememberedSlot), recorded: m.seq}
		m.series[series] = entries
	}
	for _, item := range add {
		key := item.slot.UnixNano()
		if _, ok := entries.slots[key]; !ok {
			// Only a batch larger than the whole memory reaches this.
			if m.count >= m.limit {
				continue
			}
			m.count++
		}
		entries.slots[key] = item.entry
	}
}

type slotRecord struct {
	slot  time.Time
	entry rememberedSlot
}

// makeRoom runs under mu. When add does not fit, expired entries go first,
// then whole series, the one with the oldest last record first. series itself
// is the newest, so it goes only when it is the last one left.
func (m *slotMemory) makeRoom(series Series, add []slotRecord, now time.Time) {
	fits := func() bool {
		need := 0
		entries := m.series[series]
		for _, item := range add {
			if entries != nil {
				if _, ok := entries.slots[item.slot.UnixNano()]; ok {
					continue
				}
			}
			need++
		}
		return m.count+need <= m.limit
	}
	if fits() {
		return
	}
	for key, entries := range m.series {
		for slot, entry := range entries.slots {
			if !now.Before(entry.expires) {
				delete(entries.slots, slot)
				m.count--
			}
		}
		if len(entries.slots) == 0 {
			delete(m.series, key)
		}
	}
	for !fits() && len(m.series) > 0 {
		var oldest Series
		var at uint64
		found := false
		for key, entries := range m.series {
			if !found || entries.recorded < at {
				oldest, at, found = key, entries.recorded, true
			}
		}
		m.count -= len(m.series[oldest].slots)
		delete(m.series, oldest)
	}
}

// rangeOf returns the range of ranges that holds t.
func rangeOf(ranges []Range, t time.Time) (Range, bool) {
	for _, r := range ranges {
		if r.Contains(t) {
			return r, true
		}
	}
	return Range{}, false
}

// recordFetch records what one finished fetch learned about its missing slots
// (hk 10408). A bar removes an entry. A final slot with no bar is absent when
// the upstream covered it, and unserved when every source answered and none
// could serve it. Anything else records nothing.
func (s *Service) recordFetch(adapter Adapter, series Series, missing []time.Time, fetched Fetched) {
	now := s.now().UTC()
	bars := indexBars(fetched.Bars)
	var add []slotRecord
	for _, slot := range missing {
		if _, ok := bars[slot.UnixNano()]; ok {
			continue
		}
		finalAt := adapter.Schedule.FinalAt(slot)
		if finalAt.After(fetched.AsOf) {
			continue
		}
		var entry rememberedSlot
		failed, unserved := rangeOf(fetched.Unserved, slot)
		switch {
		case inRanges(fetched.Covered, slot):
			if inRanges(fetched.Withheld, slot) {
				continue
			}
			ttl := absentRecentTTL
			if fetched.AsOf.Sub(finalAt) >= absentAge {
				ttl = absentSettledTTL
			}
			entry.expires = now.Add(ttl)
		case unserved:
			entry = rememberedSlot{expires: now.Add(unservedTTL), unserved: true, failed: failed}
		default:
			continue
		}
		add = append(add, slotRecord{slot: slot, entry: entry})
	}
	s.memory.record(series, fetched.Bars, add, now)
}
