package marketminute

import (
	"context"
	"errors"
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

// targetBackfill identifies a waiting or completed recovery in one session.
// Page cursors, rows and delivery state belong to a single poll.
type targetBackfill struct {
	target Target
	floor  time.Time
}

type backfillSeed struct {
	bars       []Bar
	readFailed bool
}

// backfillWalk is the per-walk working set. It never survives to the next
// poll: a failed walk is retried from the first page on a later turn.
type backfillWalk struct {
	floor          time.Time
	cursor         time.Time
	frames         map[time.Time]FrameRow
	receipts       map[time.Time]time.Time
	observedBefore time.Time
}

type backfillDelivery struct {
	key        string
	bars       []Bar
	readFailed bool
}

const (
	maxKRBackfillWalksPerPoll = 1
	maxUSBackfillWalksPerPoll = 2
	backfillAdmissionBudget   = 30 * time.Second
)

// noteTargetUpdate records the targets of a successful refresh. The first
// list a process sees is its baseline; only later additions, or symbols the
// payload explicitly marks as backfill, join the recovery waiting list.
func (p *Poller) noteTargetUpdate(targets []Target, backfillSymbols []string) {
	explicit := make(map[string]bool, len(backfillSymbols))
	for _, symbol := range backfillSymbols {
		explicit[symbol] = true
	}
	now := p.config.Clock()
	// Expiry happens before explicit requeueing: a stale entry from a previous
	// trading date must not make today's explicit request look already covered.
	p.expireBackfills(now)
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
	if !ok || p.completedBackfills[key].floor.Equal(floor) {
		return
	}
	p.backfills[key] = &targetBackfill{target: target, floor: floor}
	p.backfillOrder = append(p.backfillOrder, key)
}

func (p *Poller) removeBackfill(key string) {
	delete(p.backfills, key)
	for index, waiting := range p.backfillOrder {
		if waiting == key {
			p.backfillOrder = append(p.backfillOrder[:index], p.backfillOrder[index+1:]...)
			return
		}
	}
}

func (p *Poller) rotateBackfill(key string) {
	for index, waiting := range p.backfillOrder {
		if waiting != key {
			continue
		}
		rotated := make([]string, 0, len(p.backfillOrder))
		rotated = append(rotated, p.backfillOrder[:index]...)
		rotated = append(rotated, p.backfillOrder[index+1:]...)
		rotated = append(rotated, key)
		p.backfillOrder = rotated
		return
	}
}

// expireBackfills keeps waiting and completed entries for the current session.
func (p *Poller) expireBackfills(now time.Time) {
	for _, key := range append([]string(nil), p.backfillOrder...) {
		state := p.backfills[key]
		if state == nil {
			p.removeBackfill(key)
			continue
		}
		if backfillSessionExpired(state.target, state.floor, now) {
			p.removeBackfill(key)
		}
	}
	for key, state := range p.completedBackfills {
		if backfillSessionExpired(state.target, state.floor, now) {
			delete(p.completedBackfills, key)
		}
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

// runBackfills synchronously walks the front of the waiting list: at most one
// KR and two US symbols per poll. Each selected symbol is walked from its
// first page to the session floor (or the endpoint's no-more-history answer)
// in this poll. A failed or capped walk goes to the back of the list and starts
// from the first page again on a later turn.
func (p *Poller) runBackfills(ctx context.Context, report *Report) ([]backfillDelivery, error) {
	defer func() { report.BackfillIncomplete = len(p.backfillOrder) }()
	p.expireBackfills(p.config.Clock())
	reader, ok := p.config.Reader.(BackfillPageReader)
	if !ok {
		return nil, nil
	}
	if len(p.backfillOrder) == 0 {
		return nil, nil
	}
	active := make(map[string]bool, len(p.config.Targets))
	for _, target := range p.config.Targets {
		active[targetKey(target)] = true
	}
	krLeft, usLeft := maxKRBackfillWalksPerPoll, maxUSBackfillWalksPerPoll
	selected := make([]string, 0, krLeft+usLeft)
	for _, key := range append([]string(nil), p.backfillOrder...) {
		state := p.backfills[key]
		if state == nil || !active[key] {
			p.removeBackfill(key)
			continue
		}
		switch state.target.Market {
		case "kr":
			if krLeft == 0 {
				continue
			}
			krLeft--
		case "us":
			if usLeft == 0 {
				continue
			}
			usLeft--
		default:
			continue
		}
		selected = append(selected, key)
	}
	deadline := time.Now().Add(backfillAdmissionBudget)
	if parent, ok := ctx.Deadline(); ok && parent.Before(deadline) {
		deadline = parent
	}
	waiting := make([]backfillDelivery, 0, len(selected))
	for _, key := range selected {
		state := p.backfills[key]
		delivery, terminal, err := p.walkBackfill(ctx, reader, state, deadline, report)
		if err != nil {
			return nil, err
		}
		if terminal {
			waiting = append(waiting, delivery)
		} else {
			p.rotateBackfill(key)
		}
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
	}
	return waiting, nil
}

func backfillSessionExpired(target Target, floor, now time.Time) bool {
	location := kst.Zone
	nowSession := now.In(location)
	if target.Market == "us" {
		location = Eastern
		// US session_date rolls over at 20:00 ET, not at midnight. Compare the
		// recovery floor's session day with that trading-day clock.
		nowSession = usSessionDate(now)
	}
	floorYear, floorMonth, floorDay := floor.In(location).Date()
	nowYear, nowMonth, nowDay := nowSession.In(location).Date()
	return floorYear != nowYear || floorMonth != nowMonth || floorDay != nowDay
}

// walkBackfill reads one target synchronously until the session floor, the
// endpoint says there is no more history, a page fails, or the page cap is
// reached. Only the terminal case stages output; partial frames are discarded
// with the walk.
func (p *Poller) walkBackfill(ctx context.Context, reader BackfillPageReader, pending *targetBackfill, deadline time.Time, report *Report) (backfillDelivery, bool, error) {
	target := pending.target
	key := targetKey(target)
	now := p.config.Clock()
	cursor := now.Add(-closeGrace).Truncate(time.Minute)
	if seed, ok := p.liveBackfillSeeds[key]; ok {
		oldest := seed.bars[0].TimeUTC
		if oldest.Equal(pending.floor) {
			// The live pass already offered these rows. Check their delivery
			// after the usual pass-level flush without sending a page request.
			return backfillDelivery{key: key, bars: seed.bars, readFailed: seed.readFailed}, true, nil
		}
		if target.Market == "us" {
			// Overseas KEYB continues before the oldest bar already read.
			cursor = oldest.Add(-time.Minute)
		} else {
			// The KR time cursor is the oldest known minute itself (auto_trader's
			// inclusive overlap, which also proves the cumulative-value chain).
			cursor = oldest
		}
	}
	walk := &backfillWalk{
		floor:    pending.floor,
		cursor:   cursor,
		frames:   make(map[time.Time]FrameRow),
		receipts: make(map[time.Time]time.Time),
	}
	budget := p.config.KRBackfillPageBudget
	if target.Market == "us" {
		budget = p.config.USBackfillPageBudget
	}
	for page := 0; page < budget && !walk.cursor.Before(walk.floor); page++ {
		complete, stop, err := p.readBackfillPage(ctx, reader, target, walk, deadline, report)
		if err != nil {
			return backfillDelivery{}, false, err
		}
		if complete {
			delivery, err := p.offerBackfill(ctx, target, walk, report)
			return delivery, err == nil, err
		}
		if stop {
			return backfillDelivery{}, false, nil
		}
	}
	return backfillDelivery{}, false, nil
}

func (p *Poller) readBackfillPage(ctx context.Context, reader BackfillPageReader, target Target, walk *backfillWalk, deadline time.Time, report *Report) (complete, stop bool, err error) {
	key := p.Key(target)
	if !p.acquireBackfill(ctx, key, target, deadline, report) {
		return false, true, nil
	}
	observedBefore := p.config.Clock()
	if walk.observedBefore.IsZero() {
		walk.observedBefore = observedBefore
	}
	var response FetchResult
	if target.Market == "kr" {
		response = reader.FetchDomesticMinutePage(ctx, target, walk.cursor, nil)
	} else {
		keyb := walk.cursor.In(Eastern).Format("20060102150405")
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
	oldest, malformed := walk.addRows(response.Rows, location, walk.cursor, walk.floor, receivedAt)
	if malformed || oldest.IsZero() {
		report.Errors = append(report.Errors, backfillError(target, classMalformedResponse))
		return false, true, nil
	}
	if !oldest.After(walk.floor) {
		return true, false, nil
	}
	if target.Market == "us" && !response.HasMore {
		return true, false, nil
	}
	next := oldest
	if target.Market == "us" {
		// Overseas KEYB is the minute BEFORE the oldest bar already read.
		next = oldest.Add(-time.Minute)
	} else if !oldest.Before(walk.cursor) {
		// The KR cursor is the oldest known minute itself, as in auto_trader.
		// When a page cannot move behind that overlap there is no earlier KR
		// history to merge; auto_trader stops the walk the same way.
		return true, false, nil
	}
	if !next.Before(walk.cursor) {
		report.Errors = append(report.Errors, backfillError(target, classMalformedResponse))
		return false, true, nil
	}
	walk.cursor = next
	return false, false, nil
}

func (p *Poller) acquireBackfill(ctx context.Context, key ratebudget.Key, target Target, deadline time.Time, report *Report) bool {
	for ctx.Err() == nil && time.Now().Before(deadline) {
		err := p.config.Limiter.Acquire(key)
		if err == nil {
			return true
		}
		var refusal *ratebudget.Refusal
		if !errors.As(err, &refusal) {
			report.Errors = append(report.Errors, backfillError(target, ErrorClass(err)))
			return false
		}
		report.Refusals[string(refusal.Code)]++
		wait := time.Second
		if refusal.RetryAfter > 0 {
			wait = max(refusal.RetryAfter, time.Millisecond)
		}
		if wait >= time.Until(deadline) || p.config.Sleep(ctx, wait) != nil {
			return false
		}
	}
	return false
}

func backfillError(target Target, class string) TargetError {
	return TargetError{Market: target.Market, Symbol: target.Symbol, Venue: target.Venue, Class: class, Origin: "backfill"}
}

// addRows merges one page transactionally. Rows before the session floor are
// not stored, but the oldest row still proves that the walk reached the floor.
// A minute repeated inside one page is malformed. A minute repeated across a
// page boundary is the overlap minute: the later page may carry a correction,
// so its row and receipt replace the earlier copy after the whole page validates.
func (walk *backfillWalk) addRows(rows []FrameRow, location *time.Location, cursor, floor time.Time, receivedAt time.Time) (oldest time.Time, malformed bool) {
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
			return oldest, true
		}
		if at.Before(floor) {
			continue
		}
		if _, seen := staged[at]; seen {
			return oldest, true
		}
		staged[at] = row
		stagedReceipts[at] = receivedAt
	}
	for at, row := range staged {
		walk.frames[at] = row
	}
	for at, receipt := range stagedReceipts {
		walk.receipts[at] = receipt
	}
	return oldest, false
}

// buildBackfillBars converts the terminal walk's frame once. It is done only
// when the walk reaches the session floor (or the endpoint says there is no
// more history): KR minute values are cumulative, and emitting a partial chain
// would either guess or needlessly null the first minutes.
func (p *Poller) buildBackfillBars(target Target, walk *backfillWalk, report *Report) []Bar {
	rows := make([]FrameRow, 0, len(walk.frames))
	for _, row := range walk.frames {
		rows = append(rows, row)
	}
	observedBefore := walk.observedBefore
	if observedBefore.IsZero() {
		observedBefore = p.config.Clock()
	}
	frame := BarsFromFrame(rows, target.Market, target.Symbol, target.Venue, observedBefore, p.config.Calendar)
	report.SkippedForming += frame.SkippedForming
	report.SkippedInvalid += frame.SkippedInvalid
	report.NullValue += frame.NullValue
	now := p.config.Clock().UTC()
	for index := range frame.Bars {
		received := walk.receipts[frame.Bars[index].TimeUTC]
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
	return frame.Bars
}

// offerBackfill writes one terminal walk's full frame. The read sink receives
// the full frame every time because it is the durable writer for KR; ordinary
// output still goes through fingerprint dedupe, with DeliveryRetry reopening
// only copies whose previous durable write is known not to have landed.
func (p *Poller) offerBackfill(ctx context.Context, target Target, walk *backfillWalk, report *Report) (backfillDelivery, error) {
	bars := p.buildBackfillBars(target, walk, report)
	delivery := backfillDelivery{key: targetKey(target), bars: bars}
	if p.config.Reads != nil && len(bars) != 0 {
		observedBefore := walk.observedBefore
		if observedBefore.IsZero() {
			observedBefore = p.config.Clock()
		}
		if err := p.config.Reads.WriteRead(ctx, target, observedBefore, bars); err != nil {
			if ctx.Err() != nil {
				return delivery, ctx.Err()
			}
			delivery.readFailed = true
			report.Errors = append(report.Errors, backfillError(target, readSinkClass(err)))
		}
	}
	fresh := p.unemittedBars(target, bars)
	report.Duplicates += len(bars) - len(fresh)
	if err := p.write(ctx, fresh); err != nil {
		return delivery, err
	}
	report.Rows += len(fresh)
	p.markEmitted(target, fresh)
	return delivery, nil
}

// completeBackfills removes terminal walks only after the pass-level sink
// flush acknowledges every bar they offered. Any page failure, cap, read
// failure, flush failure or unacknowledged write sends the waiting entry to the
// back of the list; its next turn starts from the first page again.
func (p *Poller) completeBackfills(waiting []backfillDelivery, report *Report, flushFailed bool) {
	for _, item := range waiting {
		delivered := !item.readFailed && !flushFailed
		if delivered {
			for _, bar := range item.bars {
				if !deliveryAcknowledged(p.config.Sink, bar) {
					delivered = false
					break
				}
			}
		}
		if delivered {
			p.completedBackfills[item.key] = *p.backfills[item.key]
			p.removeBackfill(item.key)
			report.BackfillCompleted++
		} else {
			p.rotateBackfill(item.key)
		}
	}
	report.BackfillIncomplete = len(p.backfillOrder)
}
