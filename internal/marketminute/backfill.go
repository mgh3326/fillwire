package marketminute

import (
	"context"
	"reflect"
	"time"

	"github.com/mgh3326/fillwire/internal/kst"
	"github.com/mgh3326/fillwire/internal/ratebudget"
)

// BackfillPageReader is the paged part of the KIS minute client used for
// mid-session promotion recovery. Both methods make one upstream request; the
// poller owns rate slots and retries.
type BackfillPageReader interface {
	Reader
	FetchDomesticMinutePage(context.Context, Target, time.Time, func(context.Context) error) FetchResult
	FetchOverseasPage(context.Context, Target, string, func(context.Context) error) FetchResult
}

type targetBackfill struct {
	floor          time.Time
	cursor         time.Time
	frames         map[time.Time]FrameRow
	receipts       map[time.Time]time.Time
	observedBefore time.Time
	walkDone       bool
	complete       bool
	// bars is the completed walk's output frame. outputOffered records that
	// the ordinary sink has taken ownership of that frame; readOffered records
	// the optional ReadSink handoff. While either handoff or durable delivery
	// is unfinished the walk stays open, but an owned output frame is never
	// submitted again merely because fingerprint retention pruned its keys.
	frameBuilt    bool
	bars          []Bar
	readOffered   bool
	outputOffered bool
}

type backfillDelivery struct {
	target Target
	state  *targetBackfill
}

// noteTargetUpdate records the targets of a successful refresh. The first
// list a process sees is its baseline; only later additions, or symbols the
// payload explicitly marks as backfill, start a recovery walk.
func (p *Poller) noteTargetUpdate(targets []Target, backfillSymbols []string) {
	explicit := make(map[string]bool, len(backfillSymbols))
	for _, symbol := range backfillSymbols {
		explicit[symbol] = true
	}
	now := p.config.Clock()
	for _, target := range targets {
		key := targetKey(target)
		added := p.targetsBaseline && !p.seenTargets[key]
		if added || explicit[target.Symbol] {
			p.startBackfill(target, now)
		}
		p.seenTargets[key] = true
	}
	if !p.targetsBaseline {
		p.targetsBaseline = true
	}
}

func (p *Poller) startBackfill(target Target, addedAt time.Time) {
	key := targetKey(target)
	if p.backfills[key] != nil {
		return
	}
	floor, ok := p.backfillFloor(target, addedAt)
	if !ok {
		return
	}
	p.backfills[key] = &targetBackfill{
		floor:    floor,
		frames:   make(map[time.Time]FrameRow),
		receipts: make(map[time.Time]time.Time),
	}
}

// backfillFloor is the first minute of the promoted target's current session.
// KR uses the venue first minute auto_trader uses for the cumulative-value
// chain (KRX 09:00, NTX 08:00 KST) and never starts a new recovery after the
// 20:00 KST session end. US uses 04:00 ET of the ET trading day.
func (p *Poller) backfillFloor(target Target, addedAt time.Time) (time.Time, bool) {
	latestClosed := addedAt.Add(-closeGrace).Truncate(time.Minute)
	switch target.Market {
	case "kr":
		minute, ok := firstMinute(target.Venue)
		if !ok {
			return time.Time{}, false
		}
		local := addedAt.In(kst.Zone)
		day := time.Date(local.Year(), local.Month(), local.Day(), 0, 0, 0, 0, kst.Zone)
		if !p.config.Calendar.krTradingDay(day) {
			return time.Time{}, false
		}
		floor := day.Add(time.Duration(minute) * time.Minute)
		if addedAt.Before(floor) || !addedAt.Before(day.Add(20*time.Hour)) || latestClosed.Before(floor) {
			return time.Time{}, false
		}
		return floor, true
	case "us":
		if isDayVenue(target.Venue) {
			return time.Time{}, false
		}
		sessionDay := usSessionDate(addedAt)
		floor := time.Date(sessionDay.Year(), sessionDay.Month(), sessionDay.Day(), 4, 0, 0, 0, Eastern)
		if _, _, ok := p.config.Calendar.usRegularBounds(floor); !ok {
			return time.Time{}, false
		}
		if addedAt.Before(floor) || latestClosed.Before(floor) {
			return time.Time{}, false
		}
		return floor, true
	default:
		return time.Time{}, false
	}
}

// runBackfills advances every incomplete promoted target by its small per-poll
// budget. A page failure or a ratebudget refusal leaves the walk incomplete;
// the next poll resumes at the stored cursor instead of starting over.
func (p *Poller) runBackfills(ctx context.Context, report *Report) ([]backfillDelivery, error) {
	defer func() { report.BackfillIncomplete = p.incompleteBackfills() }()
	reader, ok := p.config.Reader.(BackfillPageReader)
	if !ok {
		return nil, nil
	}
	waiting := make([]backfillDelivery, 0)
	for _, target := range p.config.Targets {
		state := p.backfills[targetKey(target)]
		if state == nil || state.complete {
			continue
		}
		if err := p.walkBackfill(ctx, reader, target, state, report); err != nil {
			return nil, err
		}
		if state.walkDone && !state.complete {
			waiting = append(waiting, backfillDelivery{target: target, state: state})
		}
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
	}
	return waiting, nil
}

func (p *Poller) incompleteBackfills() int {
	current := make(map[string]bool, len(p.config.Targets))
	for _, target := range p.config.Targets {
		current[targetKey(target)] = true
	}
	count := 0
	for key, state := range p.backfills {
		if current[key] && !state.complete {
			count++
		}
	}
	return count
}

func (p *Poller) walkBackfill(ctx context.Context, reader BackfillPageReader, target Target, state *targetBackfill, report *Report) error {
	now := p.config.Clock()
	if state.cursor.IsZero() {
		state.cursor = now.Add(-closeGrace).Truncate(time.Minute)
	}
	if state.walkDone || state.cursor.Before(state.floor) {
		if state.cursor.Before(state.floor) {
			state.walkDone = true
		}
		return p.finishBackfill(ctx, target, state, report)
	}
	budget := p.config.KRBackfillPageBudget
	if target.Market == "us" {
		budget = p.config.USBackfillPageBudget
	}
	for page := 0; page < budget && !state.cursor.Before(state.floor); page++ {
		complete, stop, err := p.readBackfillPage(ctx, reader, target, state, report)
		if err != nil {
			return err
		}
		if complete {
			state.walkDone = true
			return p.finishBackfill(ctx, target, state, report)
		}
		if stop {
			return nil
		}
	}
	return nil
}

func (p *Poller) readBackfillPage(ctx context.Context, reader BackfillPageReader, target Target, state *targetBackfill, report *Report) (complete, stop bool, err error) {
	observedBefore := p.config.Clock()
	if state.observedBefore.IsZero() {
		state.observedBefore = observedBefore
	}
	key, ok := p.acquireBackfill(target, report)
	if !ok {
		return false, true, nil
	}
	var response FetchResult
	if target.Market == "kr" {
		response = reader.FetchDomesticMinutePage(ctx, target, state.cursor, nil)
	} else {
		keyb := state.cursor.In(Eastern).Format("20060102150405")
		response = reader.FetchOverseasPage(ctx, target, keyb, nil)
	}
	receivedAt := p.config.Clock().UTC()
	if response.Err == nil || !localFailure(response.Err) {
		p.config.Limiter.Observe(key, ratebudget.Outcome{StatusCode: response.StatusCode, Err: response.Err, RetryAfter: response.RetryAfter, RateLimited: response.RateLimited})
	}
	if response.Err != nil {
		report.Errors = append(report.Errors, backfillError(target, ErrorClass(response.Err)))
		return false, true, nil
	}
	report.BackfillPages++
	if len(response.Rows) == 0 {
		if target.Market == "kr" || !response.HasMore {
			return true, false, nil
		}
		report.Errors = append(report.Errors, backfillError(target, classMalformedResponse))
		return false, true, nil
	}
	location := kst.Zone
	if target.Market == "us" {
		location = Eastern
	}
	oldest, malformed := state.addRows(response.Rows, location, state.cursor, state.floor, receivedAt)
	if malformed || oldest.IsZero() {
		report.Errors = append(report.Errors, backfillError(target, classMalformedResponse))
		return false, true, nil
	}
	if !oldest.After(state.floor) {
		return true, false, nil
	}
	if target.Market == "us" && !response.HasMore {
		return true, false, nil
	}
	next := oldest
	if target.Market == "us" {
		// Overseas KEYB is the minute BEFORE the oldest bar already read.
		next = oldest.Add(-time.Minute)
	} else if !oldest.Before(state.cursor) {
		// The KR cursor is the oldest known minute itself, as in auto_trader.
		// When a page cannot move behind that overlap there is no earlier KR
		// history to merge; auto_trader stops the walk the same way.
		return true, false, nil
	}
	if !next.Before(state.cursor) {
		report.Errors = append(report.Errors, backfillError(target, classMalformedResponse))
		return false, true, nil
	}
	state.cursor = next
	return false, false, nil
}

func (p *Poller) acquireBackfill(target Target, report *Report) (ratebudget.Key, bool) {
	endpoint, err := Endpoint(target.Venue)
	if err != nil {
		report.Errors = append(report.Errors, backfillError(target, ErrorClass(err)))
		return ratebudget.Key{}, false
	}
	key := ratebudget.Key{Provider: p.config.Provider, AccountRef: p.config.AccountRef, Endpoint: endpoint}
	if err := p.config.Limiter.Acquire(key); err != nil {
		if code := ratebudget.CodeOf(err); code != "" {
			report.Refusals[string(code)]++
		} else {
			report.Errors = append(report.Errors, backfillError(target, ErrorClass(err)))
		}
		return key, false
	}
	return key, true
}

func backfillError(target Target, class string) TargetError {
	return TargetError{Market: target.Market, Symbol: target.Symbol, Venue: target.Venue, Class: class, Origin: "backfill"}
}

// addRows merges one page. Rows before the session floor are not stored, but
// the oldest row of the page still proves that the walk reached the floor.
func (state *targetBackfill) addRows(rows []FrameRow, location *time.Location, cursor, floor time.Time, receivedAt time.Time) (oldest time.Time, malformed bool) {
	staged := make(map[time.Time]FrameRow, len(rows))
	stagedReceipts := make(map[time.Time]time.Time, len(rows))
	for _, row := range rows {
		at, ok := parseBarLabel(row.DateTime, location)
		if !ok {
			return oldest, true
		}
		if oldest.IsZero() || at.Before(oldest) {
			oldest = at
		}
		if at.After(cursor) {
			if previous, seen := state.frames[at]; !seen || !reflect.DeepEqual(previous, row) {
				return oldest, true
			}
			continue
		}
		if at.Before(floor) {
			continue
		}
		previous, seen := staged[at]
		if !seen {
			previous, seen = state.frames[at]
		}
		if seen {
			if !reflect.DeepEqual(previous, row) {
				return oldest, true
			}
			continue
		}
		staged[at] = row
		stagedReceipts[at] = receivedAt
	}
	// A page is transactional: a malformed later row must not leave earlier
	// rows behind, because the cursor does not advance and a corrected retry
	// must be able to carry the same minute with a different value.
	for at, row := range staged {
		state.frames[at] = row
	}
	for at, receipt := range stagedReceipts {
		if _, seen := state.receipts[at]; !seen {
			state.receipts[at] = receipt
		}
	}
	return oldest, false
}

// finishBackfill stages the recovered frame once. It is intentionally done
// only when the walk reaches the session floor (or the endpoint says there is
// no more history): KR minute values are cumulative, and emitting a partial
// chain would either guess or needlessly null the first minutes. The handoff
// flags make the staging idempotent while durable delivery keeps the walk
// open; retention pruning must never cause the same output frame to be
// submitted to the sink again.
func (p *Poller) finishBackfill(ctx context.Context, target Target, state *targetBackfill, report *Report) error {
	if !state.frameBuilt {
		rows := make([]FrameRow, 0, len(state.frames))
		for _, row := range state.frames {
			rows = append(rows, row)
		}
		observedBefore := state.observedBefore
		if observedBefore.IsZero() {
			observedBefore = p.config.Clock()
		}
		frame := BarsFromFrame(rows, target.Market, target.Symbol, target.Venue, observedBefore, p.config.Calendar)
		report.SkippedForming += frame.SkippedForming
		report.SkippedInvalid += frame.SkippedInvalid
		report.NullValue += frame.NullValue
		now := p.config.Clock().UTC()
		for index := range frame.Bars {
			received := state.receipts[frame.Bars[index].TimeUTC]
			if received.IsZero() {
				received = now
			}
			frame.Bars[index].ReceivedAt = received
			frame.Bars[index].Backfill = true
		}
		if target.Market == "kr" {
			// BarsFromFrame differences the accumulated values it is given. In a
			// sparse recovered frame that difference can span a missing minute, so
			// the first bar after every non-adjacent gap is unproven. This is the
			// same guard minutebackfill applies after its KIS walk; the venue-first
			// minute proof is unaffected because it has no previous bar.
			for index := 1; index < len(frame.Bars); index++ {
				if frame.Bars[index].TimeUTC.Sub(frame.Bars[index-1].TimeUTC) != time.Minute && frame.Bars[index].Value != nil {
					frame.Bars[index].Value = nil
					report.NullValue++
				}
			}
		}
		state.bars = frame.Bars
		state.frameBuilt = true
	}
	if p.config.Reads == nil || len(state.bars) == 0 {
		state.readOffered = true
	} else if !state.readOffered {
		observedBefore := state.observedBefore
		if observedBefore.IsZero() {
			observedBefore = p.config.Clock()
		}
		if err := p.config.Reads.WriteRead(ctx, target, observedBefore, state.bars); err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			report.Errors = append(report.Errors, backfillError(target, readSinkClass(err)))
		} else {
			state.readOffered = true
		}
	}
	if state.outputOffered {
		return nil
	}
	fresh := p.unemittedBars(target, state.bars)
	report.Duplicates += len(state.bars) - len(fresh)
	if err := p.write(ctx, fresh); err != nil {
		return err
	}
	report.Rows += len(fresh)
	p.markEmitted(target, fresh)
	state.outputOffered = true
	return nil
}

// completeBackfills marks staged walks complete after the pass-level sink
// flush. Delivery is checked together here so twenty waiting recoveries cost
// one retry pass, not twenty scans of the same failed queue.
func (p *Poller) completeBackfills(waiting []backfillDelivery, report *Report) {
	for _, item := range waiting {
		state := item.state
		if state.complete || !state.readOffered || !state.outputOffered {
			continue
		}
		delivered := true
		for _, bar := range state.bars {
			if !deliveryAcknowledged(p.config.Sink, bar) {
				// A write-mode US store can accept a row into memory while its insert
				// goes to the retry queue. The walk is finished, but completion is a
				// durable-delivery fact, so leave the state open until the retry has
				// landed. Sinks without delivery tracking do not hold recovery open.
				delivered = false
				break
			}
		}
		if !delivered {
			continue
		}
		state.complete = true
		state.frames = nil
		state.receipts = nil
		state.bars = nil
		report.BackfillCompleted++
	}
	report.BackfillIncomplete = p.incompleteBackfills()
}
