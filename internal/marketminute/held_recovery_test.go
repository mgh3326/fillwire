package marketminute

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/mgh3326/fillwire/internal/kst"
)

// heldRow is a KR row with its own accumulated value, so a test can tell a
// proven turnover from an unproven one.
func heldRow(clock, volume, accumulated string) FrameRow {
	row := krRow("2026-12-22 "+clock, volume)
	row.Value = &accumulated
	return row
}

// heldPoller runs one live poll that holds the given empty minutes of every
// target, then leaves the live pages empty so that only recovery reads remain.
// pages lists each recovery read as "symbol HH:MM".
type heldPoller struct {
	*Poller
	clock  *testClock
	reader *recoveryReader
	output *recordSink
	pages  []string
	answer func(Target, string) FetchResult
}

func newHeldPoller(t *testing.T, at string, targets []Target, minutes ...string) *heldPoller {
	t.Helper()
	h := &heldPoller{clock: &testClock{now: closingTestAt(t, "2026-12-22 "+at)}, output: &recordSink{}}
	h.reader = &recoveryReader{scriptedReader: scriptedReader{results: map[string]FetchResult{}}}
	var live []FrameRow
	for _, minute := range minutes {
		live = append(live, heldRow(minute, "0", "900"))
	}
	for _, target := range targets {
		h.reader.results[target.Symbol] = FetchResult{Rows: live}
	}
	h.reader.page = func(target Target, cursor string) FetchResult {
		clock := cursor[8:10] + ":" + cursor[10:12]
		h.pages = append(h.pages, target.Symbol+" "+clock)
		return h.answer(target, clock)
	}
	h.Poller = newTestPoller(t, h.reader, h.output, h.clock, targets, 1)
	if report := runRecovery(t, h.Poller); report.HeldEmpty != len(targets)*len(minutes) || report.Rows != 0 || len(h.pages) != 0 {
		t.Fatalf("setup poll = %+v, pages %v", report, h.pages)
	}
	clear(h.reader.results)
	h.reader.calls = nil
	return h
}

// poll runs one cycle and returns the recovery reads it made.
func (h *heldPoller) poll(t *testing.T) (Report, []string) {
	t.Helper()
	h.pages = nil
	report := runRecovery(t, h.Poller)
	return report, h.pages
}

func (h *heldPoller) written() []string {
	var rows []string
	for _, bar := range h.output.bars {
		value := "null"
		if bar.Value != nil {
			value = *bar.Value
		}
		rows = append(rows, bar.TimeUTC.In(kst.Zone).Format("15:04")+" "+value)
	}
	return rows
}

func TestHeldRecoveryOfTargetRemovedFromPlan(t *testing.T) {
	removed, stays := Target{"kr", "005930", "NTX"}, Target{"kr", "000660", "KRX"}
	for name, plan := range map[string][]Target{"plan emptied": nil, "other venue stays": {stays}} {
		t.Run(name, func(t *testing.T) {
			h := newHeldPoller(t, "10:01:48", []Target{removed, stays}, "10:00")
			if len(plan) == 0 {
				delete(h.heldEmpty, stays)
			}
			h.answer = func(target Target, _ string) FetchResult {
				if target != removed {
					return FetchResult{}
				}
				return FetchResult{Rows: []FrameRow{heldRow("10:00", "0", "900"), heldRow("09:59", "5", "900")}}
			}
			// A requested gap scan must not revive a target that left.
			refreshBackfill(t, h.Poller, plan, removed.Symbol)
			h.clock.now = closingTestAt(t, "2026-12-22 10:10:59")
			if report, pages := h.poll(t); len(pages) != 0 || report.BackfillIncomplete != 0 {
				t.Fatalf("young held minute was read: %+v, %v", report, pages)
			}
			h.clock.advance(time.Second)
			report, _ := h.poll(t)
			if report.Rows != 1 || !reflect.DeepEqual(h.written(), []string{"10:00 0"}) || h.output.bars[0].Venue != "NTX" {
				t.Fatalf("mature minute = %+v, rows %v", report, h.written())
			}
			if _, held := h.heldEmpty[removed]; held {
				t.Fatalf("removed target stayed in the held set: %v", h.heldEmpty)
			}
			h.clock.advance(time.Minute)
			if report, pages := h.poll(t); report.Rows != 0 || len(h.written()) != 1 || containsSymbol(pages, removed.Symbol) {
				t.Fatalf("recovered minute repeated: %+v, %v", report, pages)
			}
			for _, call := range h.reader.calls {
				if call == removed {
					t.Fatal("a live page was read for the removed target")
				}
			}
		})
	}
}

func containsSymbol(pages []string, symbol string) bool {
	for _, page := range pages {
		if len(page) > len(symbol) && page[:len(symbol)] == symbol {
			return true
		}
	}
	return false
}

func TestHeldRecoveryKeepsLeftEdgeUntilPredecessorIsRead(t *testing.T) {
	target := Target{"kr", "005930", "KRX"}
	h := newHeldPoller(t, "10:06:48", []Target{target}, "10:00", "10:05")
	h.answer = func(_ Target, cursor string) FetchResult {
		if cursor == "10:05" {
			return FetchResult{Rows: []FrameRow{heldRow("10:05", "0", "900"), heldRow("10:04", "5", "900"), heldRow("10:00", "0", "900")}}
		}
		// The provider may end a page with the previous session.
		previous := krRow("2026-12-21 15:30", "5")
		return FetchResult{Rows: []FrameRow{heldRow("10:00", "0", "900"), heldRow("09:59", "5", "800"), previous}}
	}
	h.clock.now = closingTestAt(t, "2026-12-22 10:16:00")
	report, pages := h.poll(t)
	if !reflect.DeepEqual(pages, []string{"005930 10:05"}) || !reflect.DeepEqual(h.written(), []string{"10:05 0"}) || report.HeldEmptyPending != 1 {
		t.Fatalf("first page = %+v, pages %v, rows %v", report, pages, h.written())
	}
	report, pages = h.poll(t)
	if !reflect.DeepEqual(pages, []string{"005930 10:00"}) || !reflect.DeepEqual(h.written(), []string{"10:05 0", "10:00 100"}) || report.HeldEmptyPending != 0 {
		t.Fatalf("second page = %+v, pages %v, rows %v", report, pages, h.written())
	}
}

func TestHeldRecoveryNeverWritesAnUnprovenLeftEdge(t *testing.T) {
	// A previous session's row on the page is not a predecessor.
	for name, older := range map[string][]FrameRow{"only row": nil, "previous session": {krRow("2026-12-21 15:30", "5")}} {
		t.Run(name, func(t *testing.T) {
			h := newHeldPoller(t, "10:01:48", []Target{{"kr", "005930", "KRX"}}, "10:00")
			h.answer = func(Target, string) FetchResult {
				return FetchResult{Rows: append([]FrameRow{heldRow("10:00", "0", "900")}, older...)}
			}
			h.clock.now = closingTestAt(t, "2026-12-22 10:11:00")
			for range 2 {
				if report, pages := h.poll(t); len(pages) != 1 || report.HeldEmptyPending != 1 || len(h.written()) != 0 {
					t.Fatalf("left edge = %+v, pages %v, rows %v", report, pages, h.written())
				}
				h.clock.advance(8 * time.Minute)
			}
			h.clock.now = closingTestAt(t, "2026-12-23 00:00:00")
			if report, pages := h.poll(t); report.HeldEmptyExpired != 1 || len(pages) != 0 || len(h.written()) != 0 {
				t.Fatalf("midnight = %+v, pages %v", report, pages)
			}
		})
	}
}

func TestHeldRecoveryWritesFirstSessionMinuteAtLeftEdge(t *testing.T) {
	for venue, minute := range map[string]string{"KRX": "09:00", "NTX": "08:00"} {
		t.Run(venue, func(t *testing.T) {
			h := newHeldPoller(t, minute[:3]+"01:30", []Target{{"kr", "005930", venue}}, minute)
			h.answer = func(Target, string) FetchResult {
				return FetchResult{Rows: []FrameRow{heldRow(minute, "0", "900")}}
			}
			h.clock.advance(11 * time.Minute)
			if report, _ := h.poll(t); report.Rows != 1 || !reflect.DeepEqual(h.written(), []string{minute + " 900"}) {
				t.Fatalf("first minute = %+v, rows %v", report, h.written())
			}
		})
	}
}

// The first session minute is written under the existing rule even when that
// rule leaves its value NULL: no later page could add a predecessor.
func TestHeldRecoveryWritesFirstSessionMinuteWithoutTurnover(t *testing.T) {
	for venue, minute := range map[string]string{"KRX": "09:00", "NTX": "08:00"} {
		for name, accumulated := range map[string]*string{"missing": nil, "invalid": new("x")} {
			t.Run(venue+"/"+name, func(t *testing.T) {
				h := newHeldPoller(t, minute[:3]+"01:30", []Target{{"kr", "005930", venue}}, minute)
				h.answer = func(Target, string) FetchResult {
					row := heldRow(minute, "0", "900")
					row.Value = accumulated
					return FetchResult{Rows: []FrameRow{row}}
				}
				h.clock.advance(11 * time.Minute)
				report, _ := h.poll(t)
				if report.Rows != 1 || report.HeldEmptyPending != 0 || !reflect.DeepEqual(h.written(), []string{minute + " null"}) {
					t.Fatalf("first minute = %+v, rows %v", report, h.written())
				}
			})
		}
	}
}

// provenPage answers with the rows of 09:59 to the cursor.
func provenPage(cursor string) FetchResult {
	var rows []FrameRow
	for _, minute := range []string{"09:59", "10:00", "10:01", "10:02"} {
		if minute <= cursor {
			rows = append(rows, heldRow(minute, "0", "900"))
		}
	}
	return FetchResult{Rows: rows}
}

func TestHeldRecoveryBacksOffAfterWriteFailure(t *testing.T) {
	h := newHeldPoller(t, "10:03:48", []Target{{"kr", "005930", "KRX"}}, "10:00", "10:01", "10:02")
	h.answer = func(_ Target, cursor string) FetchResult { return provenPage(cursor) }
	h.output.err = errors.New("fixture sink failure")
	h.clock.now = closingTestAt(t, "2026-12-22 10:13:00")
	failed := func() {
		t.Helper()
		if report, pages := h.poll(t); len(pages) != 1 || report.BackfillWriteFailed != 1 || report.HeldEmptyPending != 3 {
			t.Fatalf("failing read at %v = %+v, pages %v", h.clock.now, report, pages)
		}
	}
	waits := func(minutes time.Duration) {
		t.Helper()
		h.clock.advance(minutes*time.Minute - time.Second)
		if _, pages := h.poll(t); len(pages) != 0 {
			t.Fatalf("read before %d minutes: %v", minutes, pages)
		}
		h.clock.advance(time.Second)
	}
	failed()
	for _, minutes := range []time.Duration{1, 2, 4, 8} {
		waits(minutes)
		failed()
	}
	// The cap holds, then one minute clears and the wait starts over.
	waits(8)
	h.output.err = nil
	h.answer = func(_ Target, cursor string) FetchResult {
		page := provenPage(cursor)
		return FetchResult{Rows: page.Rows[len(page.Rows)-2:]}
	}
	if report, pages := h.poll(t); len(pages) != 1 || report.Rows != 1 || report.HeldEmptyPending != 2 {
		t.Fatalf("recovery = %+v, pages %v", report, pages)
	}
	h.output.err = errors.New("fixture sink failure")
	if report, pages := h.poll(t); len(pages) != 1 || report.BackfillWriteFailed != 1 {
		t.Fatalf("a success must clear the wait: %+v, pages %v", report, pages)
	}
	waits(1)
	if _, pages := h.poll(t); len(pages) != 1 {
		t.Fatalf("wait after a success = %v, want one minute", pages)
	}
}

type failingReads struct{}

func (failingReads) WriteRead(context.Context, Target, time.Time, []Bar) error {
	return errors.New("fixture write failure")
}

func TestHeldRecoveryWriteFailureStopsThePoll(t *testing.T) {
	first, second := Target{"kr", "000660", "KRX"}, Target{"kr", "005930", "KRX"}
	for name, fail := range map[string]func(*heldPoller){
		"sink":      func(h *heldPoller) { h.output.err = errors.New("fixture sink failure") },
		"read sink": func(h *heldPoller) { h.config.Reads = failingReads{} },
	} {
		t.Run(name, func(t *testing.T) {
			h := newHeldPoller(t, "10:01:48", []Target{first, second}, "10:00")
			h.answer = func(_ Target, cursor string) FetchResult { return provenPage(cursor) }
			fail(h)
			h.clock.now = closingTestAt(t, "2026-12-22 10:11:00")
			if report, pages := h.poll(t); !reflect.DeepEqual(pages, []string{"000660 10:00"}) || report.BackfillWriteFailed != 1 {
				t.Fatalf("first poll = %+v, pages %v", report, pages)
			}
			// The failed target waits, so the other one is read next.
			if _, pages := h.poll(t); !reflect.DeepEqual(pages, []string{"005930 10:00"}) {
				t.Fatalf("second poll pages %v", pages)
			}
		})
	}
}

func TestHeldRecoveryReadsOnePagePerTargetAndReachesOlderMinutes(t *testing.T) {
	for name, miss := range map[string]FetchResult{
		"no row for the minute": {},
		"read failure":          {Err: errors.New("fixture read failure")},
	} {
		t.Run(name, func(t *testing.T) {
			first, second := Target{"kr", "000660", "KRX"}, Target{"kr", "005930", "KRX"}
			h := newHeldPoller(t, "10:03:48", []Target{first, second}, "10:00", "10:01", "10:02")
			h.config.Sleep = func(_ context.Context, d time.Duration) error {
				h.clock.advance(d)
				return nil
			}
			// The newest minute is never returned; older pages are fine.
			h.answer = func(_ Target, cursor string) FetchResult {
				if cursor == "10:02" {
					return miss
				}
				return provenPage(cursor)
			}
			h.clock.now = closingTestAt(t, "2026-12-22 10:13:00")
			if report, pages := h.poll(t); !reflect.DeepEqual(pages, []string{"000660 10:02", "005930 10:02"}) || report.Rows != 0 {
				t.Fatalf("first poll = %+v, pages %v", report, pages)
			}
			if _, pages := h.poll(t); len(pages) != 0 {
				t.Fatalf("second read without a wait: %v", pages)
			}
			h.clock.advance(time.Minute)
			report, pages := h.poll(t)
			if !reflect.DeepEqual(pages, []string{"000660 10:01", "005930 10:01"}) || report.Rows != 4 || report.HeldEmptyPending != 2 {
				t.Fatalf("older minutes = %+v, pages %v", report, pages)
			}
		})
	}
}
