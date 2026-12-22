package marketminute

import (
	"cmp"
	"context"
	"errors"
	"slices"
	"time"

	"github.com/mgh3326/fillwire/internal/kst"
	"github.com/mgh3326/fillwire/internal/ratebudget"
)

const (
	krBackfillPages = 26
	usBackfillPages = 8
	backfillBudget  = 30 * time.Second
)

// The wait after a held-minute recovery read that cleared nothing doubles
// from the first to the cap.
const (
	heldRetryFirst = time.Minute
	heldRetryCap   = 8 * time.Minute
)

// ClassBackfillWriteFailed is the Report.Errors class of a backfill sink
// write failure, separate from a read failure.
const ClassBackfillWriteFailed = "backfill_write_failed"

type backfillReader interface {
	FetchDomesticMinutePage(context.Context, Target, time.Time, func(context.Context) error) FetchResult
	FetchOverseasPage(context.Context, Target, string, func(context.Context) error) FetchResult
}

// heldRetry paces the recovery reads of one target that has held minutes.
type heldRetry struct {
	// cursor is the minute of the last recovery read. The next read takes the
	// newest mature minute older than it, or the newest one when there is none,
	// so a minute the provider never returns cannot starve the others.
	cursor time.Time
	wait   time.Duration
	until  time.Time
}

type backfillEntry struct {
	target Target
	day    time.Time
}

func backfillDay(target Target, now time.Time) time.Time {
	if target.Market == "us" {
		return usSessionDate(now)
	}
	y, m, d := now.In(kst.Zone).Date()
	return time.Date(y, m, d, 0, 0, 0, 0, kst.Zone)
}

func (entry backfillEntry) floor() time.Time {
	if entry.target.Market == "us" {
		// Construct in local time since the DST change occurs before 04:00.
		return time.Date(entry.day.Year(), entry.day.Month(), entry.day.Day(), 4, 0, 0, 0, Eastern)
	}
	minute, _ := firstMinute(entry.target.Venue)
	return entry.day.Add(time.Duration(minute) * time.Minute)
}

func (p *Poller) expireBackfills(now time.Time) {
	p.backfillPending = slices.DeleteFunc(p.backfillPending, func(entry backfillEntry) bool {
		return !entry.day.Equal(backfillDay(entry.target, now))
	})
	for entry := range p.backfillCompleted {
		if !entry.day.Equal(backfillDay(entry.target, now)) {
			delete(p.backfillCompleted, entry)
		}
	}
}

func (p *Poller) queuePromotions(targets []Target, symbols []string) {
	now := p.config.Clock()
	p.expireBackfills(now)
	for _, target := range targets {
		if !slices.Contains(symbols, target.Symbol) && (!p.backfillBaseline || slices.Contains(p.config.Targets, target)) {
			continue
		}
		day := backfillDay(target, now)
		if target.Market == "kr" {
			if !p.config.Calendar.krTradingDay(day) {
				continue
			}
		} else if _, _, ok := p.config.Calendar.usRegularBounds(day); !ok {
			continue
		}
		entry := backfillEntry{target, day}
		if !p.backfillCompleted[entry] && !slices.Contains(p.backfillPending, entry) {
			p.backfillPending = append(p.backfillPending, entry)
		}
	}
	p.backfillBaseline = true
}

// Leave unselected entries in their existing order. Only an attempted walk
// rotates to the back, so a slow walk cannot starve the entry immediately behind it.
func (p *Poller) selectBackfills() []backfillEntry {
	now := p.config.Clock()
	p.expireBackfills(now)
	p.backfillPending = slices.DeleteFunc(p.backfillPending, func(entry backfillEntry) bool {
		return !slices.Contains(p.config.Targets, entry.target)
	})
	left := map[string]int{"kr": 1, "us": 2}
	var selected []backfillEntry
	for _, entry := range p.backfillPending {
		market := entry.target.Market
		if left[market] > 0 && !now.Add(-closeGrace).Before(entry.floor()) {
			selected = append(selected, entry)
			left[market]--
		}
	}
	return selected
}

type livePage struct {
	response FetchResult
	observed time.Time
	received time.Time
}

type backfillRow struct {
	row      FrameRow
	observed time.Time
	received time.Time
	seed     bool
}

func (p *Poller) runBackfills(ctx context.Context, selected []backfillEntry, seeds map[Target]livePage, report *Report) {
	reader, ok := p.config.Reader.(backfillReader)
	if !ok {
		return
	}
	pagesCtx, cancel := context.WithTimeout(ctx, backfillBudget)
	defer cancel()
	for _, entry := range selected {
		p.expireBackfills(p.config.Clock())
		if pagesCtx.Err() != nil {
			break
		}
		if !slices.Contains(p.backfillPending, entry) {
			continue
		}
		bars, observed, terminal := p.walkBackfill(pagesCtx, reader, entry, seeds[entry.target], report)
		if terminal && entry.day.Equal(backfillDay(entry.target, p.config.Clock())) {
			if err := p.writeBackfill(ctx, entry.target, observed, bars, report); err == nil {
				p.backfillCompleted[entry] = true
				report.BackfillCompleted++
			} else {
				report.BackfillWriteFailed++
				report.Errors = append(report.Errors, TargetError{entry.target.Market, entry.target.Symbol, entry.target.Venue, ClassBackfillWriteFailed})
			}
		}
		i := slices.Index(p.backfillPending, entry)
		p.backfillPending = slices.Delete(p.backfillPending, i, i+1)
		if !p.backfillCompleted[entry] {
			p.backfillPending = append(p.backfillPending, entry)
		}
	}
	p.expireBackfills(p.config.Clock())
}

// mergeBackfillPage leaves the newest page's row and receipt at each overlap.
// The provider may include a previous session at the end of a page.
func mergeBackfillPage(frame map[time.Time]backfillRow, page livePage, floor, ceiling time.Time, seed bool) (time.Time, bool) {
	var oldest time.Time
	for _, row := range page.response.Rows {
		at, ok := parseBarLabel(row.DateTime, floor.Location())
		_, seen := frame[at]
		if !ok || (at.After(ceiling) && !seen) {
			return time.Time{}, false
		}
		if oldest.IsZero() || at.Before(oldest) {
			oldest = at
		}
		if !seen && !at.Before(floor) {
			frame[at] = backfillRow{row, page.observed, page.received, seed}
		}
	}
	return oldest, true
}

func (p *Poller) walkBackfill(ctx context.Context, reader backfillReader, entry backfillEntry, seed livePage, report *Report) ([]Bar, time.Time, bool) {
	target, floor := entry.target, entry.floor()
	us := target.Market == "us"
	limit := krBackfillPages
	if us {
		limit = usBackfillPages
	}
	observed := seed.observed
	cursor := p.config.Clock().Add(-closeGrace).Truncate(time.Minute)
	// Same-day KR cursors must stay inside this session's date and hours.
	if !us {
		if last := entry.day.Add(20*time.Hour - time.Minute); cursor.After(last) {
			cursor = last
		}
	}
	frame := make(map[time.Time]backfillRow)
	terminal := false
	var previousOldest time.Time
	if !observed.IsZero() && entry.day.Equal(backfillDay(target, observed)) {
		oldest, valid := mergeBackfillPage(frame, seed, floor, observed.Truncate(time.Minute), true)
		if !valid {
			return nil, observed, false
		}
		previousOldest = oldest
		terminal = (!oldest.IsZero() && !oldest.After(floor)) || (us && !seed.response.HasMore)
		if !terminal && !oldest.IsZero() {
			cursor = oldest
			if us {
				cursor = cursor.Add(-time.Minute)
			}
		}
	} else {
		observed = p.config.Clock()
	}
	for pageNumber := 0; !terminal && pageNumber < limit; pageNumber++ {
		if ctx.Err() != nil || !entry.day.Equal(backfillDay(target, p.config.Clock())) {
			break
		}
		page := p.readBackfillPage(ctx, reader, target, cursor, report)
		if page.response.Err != nil {
			break
		}
		oldest, valid := mergeBackfillPage(frame, page, floor, cursor, false)
		if !valid || (oldest.IsZero() && us && page.response.HasMore) {
			report.Errors = append(report.Errors, TargetError{target.Market, target.Symbol, target.Venue, classMalformedResponse})
			break
		}
		terminal = oldest.IsZero() || !oldest.After(floor) || (us && !page.response.HasMore) ||
			(!us && oldest.Equal(previousOldest))
		if terminal {
			break
		}
		if !previousOldest.IsZero() && !oldest.Before(previousOldest) {
			break
		}
		previousOldest = oldest
		cursor = oldest
		if us {
			cursor = cursor.Add(-time.Minute)
		}
	}
	if !terminal {
		return nil, observed, false
	}
	rows := make([]FrameRow, 0, len(frame))
	for _, row := range frame {
		rows = append(rows, row.row)
	}
	result := barsFromFrame(rows, target.Market, target.Symbol, target.Venue, observed, p.config.Calendar, true)
	if result.SkippedInvalid > 0 {
		report.Errors = append(report.Errors, TargetError{target.Market, target.Symbol, target.Venue, classMalformedResponse})
		return nil, observed, false
	}
	for i := range result.Bars {
		bar := &result.Bars[i]
		bar.ReceivedAt = frame[bar.TimeUTC].received
	}
	if !us {
		var held []time.Time
		result.Bars, held = holdEmptyBars(result.Bars, func(bar Bar) time.Time { return frame[bar.TimeUTC].observed })
		// The seed was already counted by the live pass.
		newHolds := slices.DeleteFunc(held, func(minute time.Time) bool { return frame[minute].seed })
		p.recordHeldEmpties(target, newHolds, report)
	}
	return result.Bars, observed, true
}

var errBackfillAdmission = errors.New("marketminute: backfill admission expired")

func (p *Poller) readBackfillPage(ctx context.Context, reader backfillReader, target Target, cursor time.Time, report *Report) livePage {
	if target.Market == "kr" {
		return p.readDomesticBackfillPage(ctx, reader, target, cursor, report)
	}
	return p.admitBackfillPage(ctx, target, report, func(admit func(context.Context) error) FetchResult {
		return reader.FetchOverseasPage(ctx, target, cursor.In(Eastern).Format("20060102150405"), admit)
	})
}

func (p *Poller) readDomesticBackfillPage(ctx context.Context, reader closingReader, target Target, cursor time.Time, report *Report) livePage {
	return p.admitBackfillPage(ctx, target, report, func(admit func(context.Context) error) FetchResult {
		return reader.FetchDomesticMinutePage(ctx, target, cursor, admit)
	})
}

func (p *Poller) admitBackfillPage(ctx context.Context, target Target, report *Report, fetch func(func(context.Context) error) FetchResult) livePage {
	key := p.Key(target)
	admitted := false
	var observed time.Time
	admit := func(ctx context.Context) error {
		for ctx.Err() == nil {
			err := p.config.Limiter.Acquire(key)
			if err == nil {
				admitted = true
				observed = p.config.Clock()
				return nil
			}
			var refusal *ratebudget.Refusal
			if !errors.As(err, &refusal) {
				return err
			}
			report.Refusals[string(refusal.Code)]++
			wait := refusal.RetryAfter
			if wait <= 0 {
				wait = time.Second
			}
			deadline, _ := ctx.Deadline()
			if wait >= time.Until(deadline) || p.config.Sleep(ctx, wait) != nil {
				break
			}
		}
		return errBackfillAdmission
	}
	response := fetch(admit)
	if admitted {
		if response.StatusCode == 0 && (ctx.Err() != nil || errors.Is(response.Err, errBackfillAdmission) || localFailure(response.Err)) {
			p.config.Limiter.Release(key)
		} else {
			p.config.Limiter.Observe(key, ratebudget.Outcome{StatusCode: response.StatusCode, Err: response.Err, RetryAfter: response.RetryAfter, RateLimited: response.RateLimited})
		}
	}
	if response.Err != nil && !errors.Is(response.Err, errBackfillAdmission) && ctx.Err() == nil {
		report.Errors = append(report.Errors, TargetError{target.Market, target.Symbol, target.Venue, ErrorClass(response.Err)})
	}
	return livePage{response: response, observed: observed, received: p.config.Clock()}
}

func (p *Poller) writeBackfill(ctx context.Context, target Target, observed time.Time, bars []Bar, report *Report) error {
	var readErr error
	if p.config.Reads != nil && len(bars) > 0 {
		if writer, ok := p.config.Reads.(interface {
			WriteBackfillRead(context.Context, Target, time.Time, []Bar) error
		}); ok {
			readErr = writer.WriteBackfillRead(ctx, target, observed, bars)
		} else {
			readErr = p.config.Reads.WriteRead(ctx, target, observed, bars)
		}
	}
	if readErr != nil {
		return readErr
	}
	fresh := p.unemittedBars(target, bars)
	err := writeBackfillSink(ctx, p.config.Sink, bars, fresh)
	if err == nil {
		report.Duplicates += len(bars) - len(fresh)
		report.Rows += len(fresh)
		if target.Market == "kr" {
			for _, bar := range fresh {
				if p.heldEmpty[target][bar.TimeUTC] {
					p.markEmitted(target, []Bar{bar})
				}
			}
			for _, bar := range bars {
				p.clearHeld(target, bar.TimeUTC)
			}
		}
	}
	return err
}

func (p *Poller) recordHeldEmpties(target Target, held []time.Time, report *Report) {
	report.HeldEmpty += len(held)
	if len(held) == 0 {
		return
	}
	if p.heldEmpty[target] == nil {
		p.heldEmpty[target] = make(map[time.Time]bool)
	}
	for _, minute := range held {
		p.heldEmpty[target][minute] = true
	}
}

// clearHeld forgets a written minute. Progress on a target ends its wait.
func (p *Poller) clearHeld(target Target, minute time.Time) {
	if !p.heldEmpty[target][minute] {
		return
	}
	delete(p.heldEmpty[target], minute)
	retry := p.heldRetry[target]
	retry.wait, retry.until = 0, time.Time{}
	p.heldRetry[target] = retry
}

// Recover only tracked, mature holes, also of targets that have left the plan.
// Each target gets at most one page per poll, with a cursor at a missing
// minute: that works even when the live page has jumped past it or promotion
// recovery completed.
func (p *Poller) recoverHeldEmpties(ctx context.Context, report *Report) {
	type gap struct {
		target Target
		minute time.Time
	}
	now := p.config.Clock()
	day := kstMidnight(now)
	var gaps []gap
	for target, minutes := range p.heldEmpty {
		retry := p.heldRetry[target]
		var newest, older time.Time
		for minute := range minutes {
			if minute.Before(day) {
				delete(minutes, minute)
				report.HeldEmptyExpired++
				continue
			}
			if now.Before(krEmptyMaturity(minute)) {
				continue
			}
			if minute.After(newest) {
				newest = minute
			}
			if minute.Before(retry.cursor) && minute.After(older) {
				older = minute
			}
		}
		if newest.IsZero() || now.Before(retry.until) {
			continue
		}
		if !older.IsZero() {
			newest = older
		}
		gaps = append(gaps, gap{target, newest})
	}
	slices.SortFunc(gaps, func(a, b gap) int {
		if order := b.minute.Compare(a.minute); order != 0 {
			return order
		}
		return cmp.Compare(targetKey(a.target), targetKey(b.target))
	})
	if reader, ok := p.config.Reader.(closingReader); ok && len(gaps) > 0 {
		pages, cancel := context.WithTimeout(ctx, backfillBudget)
		defer cancel()
		for _, gap := range gaps {
			if pages.Err() != nil {
				break
			}
			if err := p.recoverHeldPage(pages, reader, gap.target, gap.minute, now, report); err != nil {
				report.BackfillWriteFailed++
				report.Errors = append(report.Errors, TargetError{gap.target.Market, gap.target.Symbol, gap.target.Venue, ClassBackfillWriteFailed})
				break
			}
		}
	}
	for target, minutes := range p.heldEmpty {
		report.HeldEmptyPending += len(minutes)
		if len(minutes) == 0 {
			delete(p.heldEmpty, target)
			delete(p.heldRetry, target)
		}
	}
}

// recoverHeldPage reads the page that ends at minute and writes the held
// minutes it proves. A sent read that clears none of the target's held minutes,
// or fails to write, delays the target's next one. The error is a write failure.
func (p *Poller) recoverHeldPage(ctx context.Context, reader closingReader, target Target, minute, now time.Time, report *Report) error {
	page := p.readDomesticBackfillPage(ctx, reader, target, minute, report)
	if page.observed.IsZero() {
		return nil // Never admitted, so nothing was spent.
	}
	pending := len(p.heldEmpty[target])
	var err error
	if page.response.Err == nil {
		err = p.writeHeldPage(ctx, target, minute, page, report)
	}
	retry := p.heldRetry[target]
	retry.cursor = minute
	if len(p.heldEmpty[target]) == pending {
		retry.wait = min(max(2*retry.wait, heldRetryFirst), heldRetryCap)
		retry.until = now.Add(retry.wait)
	}
	p.heldRetry[target] = retry
	return err
}

func (p *Poller) writeHeldPage(ctx context.Context, target Target, minute time.Time, page livePage, report *Report) error {
	frame := barsFromFrame(page.response.Rows, target.Market, target.Symbol, target.Venue, page.observed, p.config.Calendar, true)
	day := kstMidnight(minute)
	oldest := slices.IndexFunc(frame.Bars, func(bar Bar) bool { return !bar.TimeUTC.Before(day) })
	first, _ := firstMinute(target.Venue)
	sessionOpen := day.Add(time.Duration(first) * time.Minute)
	var bars []Bar
	for index, bar := range frame.Bars {
		// The page's oldest row of the day has no predecessor. Unless it is
		// the first session minute, which none ever has, a row left without a
		// value stays held for the page that ends at it.
		if index == oldest && bar.Value == nil && !bar.TimeUTC.Equal(sessionOpen) {
			continue
		}
		if !bar.TimeUTC.After(minute) && p.heldEmpty[target][bar.TimeUTC] {
			bar.ReceivedAt = page.received
			bars = append(bars, bar)
		}
	}
	bars, held := holdEmptyBars(bars, func(Bar) time.Time { return page.observed })
	p.recordHeldEmpties(target, held, report)
	if len(bars) == 0 {
		return nil
	}
	// These are first receipts for held minutes, not provisional promotion
	// rows. Use the same writer and deduplication as a regular read.
	var refused []time.Time
	var err error
	if sink, ok := p.config.Reads.(HeldReadSink); ok {
		refused, err = sink.WriteHeldRead(ctx, target, page.observed, bars)
	} else if p.config.Reads != nil {
		err = p.config.Reads.WriteRead(ctx, target, page.observed, bars)
	}
	if err != nil {
		return err
	}
	fresh := p.unemittedBars(target, bars)
	if err := writeBackfillSink(ctx, p.config.Sink, bars, fresh); err != nil {
		return err
	}
	report.Duplicates += len(bars) - len(fresh)
	report.Rows += len(fresh)
	p.markEmitted(target, fresh)
	for _, bar := range bars {
		if !slices.ContainsFunc(refused, bar.TimeUTC.Equal) {
			p.clearHeld(target, bar.TimeUTC)
		}
	}
	return nil
}
