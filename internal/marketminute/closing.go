package marketminute

import (
	"context"
	"errors"
	"strconv"
	"time"

	"github.com/mgh3326/fillwire/internal/kst"
	"github.com/mgh3326/fillwire/internal/ratebudget"
)

// The KRX closing-auction read (hk 9770). KIS fills the 15:30 closing trade
// late: a normal read after 15:59 pages the 30 minutes up to its own request
// time and does not contain the 15:30 bar. The closing read asks one KRX page
// whose last bar is 15:30:00 KST, in the first poll cycle at or after 16:05
// KST, and again in later cycles only while the 15:30 bar is still unrevised.
// It stops for good at 16:30 KST.
//
// Only the 15:30 bar of that page goes to the ReadSink (the writer). The
// writer revises it under its own rules; see krcandles.AuctionWindowAt.

const (
	// closingFirstClock is 16:05 KST in minutes after KST midnight.
	closingFirstClock = 16*60 + 5
	// closingStopClock is 16:30 KST: no closing read starts at or after it.
	closingStopClock = 16*60 + 30
	// closingBarClock is the 15:30 KST bar start the closing page ends at.
	closingBarClock = 15*60 + 30

	// classClosingWindow is the TargetError class of a closing read the
	// window closed on before it could go out. It is not a failure.
	classClosingWindow = "closing_window"
)

// errClosingWindow stops a closing read that would start, or wait past, 16:30.
var errClosingWindow = errors.New("marketminute: closing window closed")

// closingReader is the optional capability a Reader needs for the closing
// read. The KIS client has it: FetchDomesticMinutePage pages the KRX chart up
// to the cursor, inclusive, through the same admit hook as the backfill walk.
type closingReader interface {
	FetchDomesticMinutePage(context.Context, Target, time.Time, func(context.Context) error) FetchResult
}

// ClosingReport counts the closing reads of one poll. It is present only in a
// poll that falls in the closing window (16:05 to 16:30 KST on a KRX trading
// day) or closes it.
type ClosingReport struct {
	// Reads counts closing reads whose request went out.
	Reads int `json:"reads"`
	// Revised counts targets whose positive-volume 15:30 bar was accepted by
	// the ReadSink. The writer decides whether a revision row was added.
	Revised int `json:"revised"`
	// Refused counts 15:30 bars refused by a sink that can report it.
	Refused int `json:"refused"`
	// StillEmpty counts targets whose 15:30 bar was not revised and whose last
	// read was not refused when the window closed at 16:30.
	StillEmpty int `json:"still_empty"`
	// RefusedAtClose counts targets whose last 15:30 bar was refused.
	RefusedAtClose int `json:"refused_at_close"`
	// Failed counts closing reads that failed or whose write failed. Each is
	// tried again in the next poll cycle.
	Failed int `json:"failed"`
}

// closingKey identifies one target's closing read state on one KST day.
type closingKey struct {
	target Target
	day    time.Time
}

type closingState uint8

const (
	closingPending closingState = iota
	closingRefused
	closingFinished
)

// closingTarget reports whether a listed target takes the closing read: a KR
// target on the KRX venue. NTX is never read.
func closingTarget(target Target) bool {
	return target.Market == "kr" && target.Venue == "KRX"
}

// kstMidnight is the KST date of at, as an instant at KST midnight.
func kstMidnight(at time.Time) time.Time {
	y, m, d := at.In(kst.Zone).Date()
	return time.Date(y, m, d, 0, 0, 0, 0, kst.Zone)
}

// closingBarStart is the 15:30:00 KST instant of day.
func closingBarStart(day time.Time) time.Time {
	return day.Add(time.Duration(closingBarClock) * time.Minute)
}

// closingPass runs the closing read for the KRX targets of this poll. It runs
// after the live reads and their flush, so a closing failure cannot delay or
// fail them. Its 15:30 bar goes to the ReadSink only: the Sink (JSONL, Redis)
// keeps the live rows. It returns an error only for a context that ended.
func (p *Poller) closingPass(ctx context.Context, report *Report) error {
	reader, ok := p.config.Reader.(closingReader)
	if !ok || p.config.Reads == nil {
		return nil
	}
	now := p.config.Clock()
	today := kstMidnight(now)
	local := now.In(kst.Zone)
	clock := local.Hour()*60 + local.Minute()

	listed := make(map[Target]bool, len(p.config.Targets))
	for _, target := range p.config.Targets {
		if closingTarget(target) {
			listed[target] = true
		}
	}
	// State for another day, or for a target that left the list, is dropped
	// without a count: nothing was asked of it in this window.
	for key := range p.closing {
		if !key.day.Equal(today) || !listed[key.target] {
			delete(p.closing, key)
		}
	}
	if len(listed) == 0 || !p.config.Calendar.krTradingDay(today) || clock < closingFirstClock {
		return nil
	}
	if clock >= closingStopClock {
		// The window is over: every target not revised by now stays empty.
		// The first poll at or after 16:30 counts them and clears the state,
		// so later polls find nothing to count.
		for key, finished := range p.closing {
			if report.Closing == nil {
				report.Closing = &ClosingReport{}
			}
			switch finished {
			case closingRefused:
				report.Closing.RefusedAtClose++
			case closingPending:
				report.Closing.StillEmpty++
			}
			delete(p.closing, key)
		}
		return nil
	}
	if report.Closing == nil {
		report.Closing = &ClosingReport{}
	}
	for _, target := range p.config.Targets {
		if !closingTarget(target) {
			continue
		}
		key := closingKey{target: target, day: today}
		if _, seen := p.closing[key]; !seen {
			p.closing[key] = closingPending
		}
	}
	var reads []Target
	for _, target := range p.config.Targets {
		if closingTarget(target) && p.closing[closingKey{target: target, day: today}] != closingFinished {
			reads = append(reads, target)
		}
	}
	if len(reads) == 0 {
		return nil
	}
	deadline := today.Add(time.Duration(closingStopClock) * time.Minute)
	results := make([]jobResult, len(reads))
	if err := runPool(ctx, p.config.Workers, len(reads), -1, func(index int) {
		results[index] = p.fetchClosing(ctx, reader, reads[index], today, deadline)
	}); err != nil {
		return err
	}
	for index, target := range reads {
		result := results[index]
		key := closingKey{target: target, day: today}
		for _, code := range result.refusals {
			report.Refusals[code]++
		}
		if result.made {
			report.Closing.Reads++
		}
		if result.targetError != nil {
			if result.targetError.Class != classClosingWindow {
				report.Closing.Failed++
				report.Errors = append(report.Errors, *result.targetError)
			}
			continue
		}
		if result.readErr != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			report.Closing.Failed++
			report.Errors = append(report.Errors, TargetError{Market: target.Market, Symbol: target.Symbol, Venue: target.Venue, Class: readSinkClass(result.readErr)})
			continue
		}
		if !result.refused && len(result.bars) == 1 && p.config.Sink == nil {
			delete(p.heldEmpty[target], result.bars[0].TimeUTC)
		}
		// The completed read decides the state: a refusal counts at close,
		// a positive 15:30 bar finishes the target, and any other accepted
		// read (volume 0, or no 15:30 bar) leaves it still empty. A failed
		// read has continued above and keeps the previous state.
		switch {
		case result.refused:
			report.Closing.Refused++
			p.closing[key] = closingRefused
		case len(result.bars) == 1 && positiveVolume(result.bars[0].Volume):
			report.Closing.Revised++
			p.closing[key] = closingFinished
		default:
			p.closing[key] = closingPending
		}
	}
	return nil
}

// positiveVolume reports whether a volume string is a positive number.
func positiveVolume(volume string) bool {
	value, err := strconv.ParseFloat(volume, 64)
	return err == nil && value > 0
}

// fetchClosing performs one closing read. Admission goes through the rate
// budget exactly as the backfill walk does, and every wait stops at deadline,
// so no closing read starts at or after 16:30 KST. The page is kept only for
// its 15:30 bar, which is the one bar handed to the ReadSink.
func (p *Poller) fetchClosing(ctx context.Context, reader closingReader, target Target, day, deadline time.Time) jobResult {
	result := jobResult{}
	key := p.Key(target)
	admitted := false
	admit := func(ctx context.Context) error {
		for ctx.Err() == nil {
			if !p.config.Clock().Before(deadline) {
				return errClosingWindow
			}
			err := p.config.Limiter.Acquire(key)
			if err == nil {
				admitted = true
				return nil
			}
			code := ratebudget.CodeOf(err)
			if code == "" {
				return err
			}
			result.refusals = append(result.refusals, string(code))
			wait := time.Second
			var refusal *ratebudget.Refusal
			if errors.As(err, &refusal) && refusal.RetryAfter > 0 {
				wait = max(refusal.RetryAfter, time.Millisecond)
			}
			if !p.config.Clock().Add(wait).Before(deadline) {
				return errClosingWindow
			}
			if sleepErr := p.config.Sleep(ctx, wait); sleepErr != nil {
				return sleepErr
			}
		}
		return ctx.Err()
	}
	observedBefore := p.config.Clock()
	response := reader.FetchDomesticMinutePage(ctx, target, closingBarStart(day), admit)
	if admitted {
		if response.StatusCode == 0 && (ctx.Err() != nil || errors.Is(response.Err, errClosingWindow) || localFailure(response.Err)) {
			p.config.Limiter.Release(key)
		} else {
			p.config.Limiter.Observe(key, ratebudget.Outcome{
				StatusCode:  response.StatusCode,
				Err:         response.Err,
				RetryAfter:  response.RetryAfter,
				RateLimited: response.RateLimited,
			})
			result.made = true
		}
	}
	if errors.Is(response.Err, errClosingWindow) {
		result.targetError = &TargetError{Market: target.Market, Symbol: target.Symbol, Venue: target.Venue, Class: classClosingWindow}
		return result
	}
	if response.Err != nil {
		result.targetError = &TargetError{Market: target.Market, Symbol: target.Symbol, Venue: target.Venue, Class: ErrorClass(response.Err)}
		return result
	}
	receivedAt := p.config.Clock()
	if len(response.Rows) == 0 {
		result.empty = true
		return result
	}
	frame := barsFromFrame(response.Rows, target.Market, target.Symbol, target.Venue, observedBefore, p.config.Calendar, false)
	closingAt := closingBarStart(day)
	for _, bar := range frame.Bars {
		if bar.TimeUTC.Equal(closingAt) {
			bar.ReceivedAt = receivedAt
			result.bars = []Bar{bar}
			break
		}
	}
	if len(result.bars) > 0 {
		if sink, ok := p.config.Reads.(ClosingReadSink); ok {
			result.refused, result.readErr = sink.WriteClosingRead(ctx, target, observedBefore, result.bars[0])
		} else {
			result.readErr = p.config.Reads.WriteRead(ctx, target, observedBefore, result.bars)
		}
	}
	return result
}
