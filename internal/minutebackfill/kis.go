package minutebackfill

import (
	"context"
	"errors"
	"reflect"
	"time"

	"github.com/mgh3326/fillwire/internal/kst"
	"github.com/mgh3326/fillwire/internal/marketminute"
	"github.com/mgh3326/fillwire/internal/sourcepool"
)

type kisPages interface {
	FetchDomesticDatedPage(context.Context, marketminute.Target, time.Time, func(context.Context) error) marketminute.FetchResult
}

func KIS(client kisPages, calendar *marketminute.Calendar, rate float64, now func() time.Time) Source {
	if now == nil {
		now = time.Now
	}
	return Source{Name: sourcepool.SourceKIS, TR: marketminute.DomesticDatedTR, Adjustment: "AS_RETURNED_UNSPECIFIED", Rate: rate,
		Evidence: map[Scope]Verification{{"kr", "KRX"}: {}, {"kr", "NXT"}: {}},
		read: func(ctx context.Context, job Job) History {
			return readKIS(ctx, client, calendar, now, job)
		},
	}
}

func readKIS(ctx context.Context, client kisPages, cal *marketminute.Calendar, now func() time.Time, job Job) History {
	item, err := job.item("")
	if err != nil {
		return History{Err: err}
	}
	observed := now()
	if !kisRetainsDate(job.Day, observed) {
		return History{End: "outside_retention", Err: errors.New("outside KIS dated retention")}
	}
	return walkKIS(ctx, client, cal, item, observed, item.From.Add(20*time.Hour), item.From.Add(8*time.Hour), nil, nil)
}

// ReadKISWindow reads the closed KR slots of one source-pool item using the
// same dated pages as minute-backfill. The walk looks behind the request
// far enough to establish the cumulative-turnover state.
func ReadKISWindow(ctx context.Context, client kisPages, cal *marketminute.Calendar, item sourcepool.Item, now func() time.Time, admit func(context.Context) error) sourcepool.Result {
	observed := now()
	day := item.From.In(kst.Zone).Format(DateLayout)
	if !kisRetainsDate(day, observed) {
		return sourcepool.Result{Incomplete: true, Local: true}
	}
	cursor := item.To.Add(-time.Minute)
	latestClosed := observed.Add(-70 * time.Second).Truncate(time.Minute)
	if cursor.After(latestClosed) {
		cursor = latestClosed
	}
	if cursor.Before(item.From) {
		return sourcepool.Result{Local: true}
	}
	history := walkKIS(ctx, client, cal, item, observed, cursor, item.From, admit, now)
	var bars []marketminute.Bar
	for _, bar := range history.Bars {
		if !bar.TimeUTC.Before(item.From) && bar.TimeUTC.Before(item.To) {
			bars = append(bars, bar)
		}
	}
	return sourcepool.Result{Bars: bars, Partial: history.Err != nil, Err: history.Err,
		RateLimited: history.rateLimited, Local: history.Err != nil}
}

func walkKIS(ctx context.Context, client kisPages, cal *marketminute.Calendar, item sourcepool.Item, observed, cursor, floor time.Time, admit func(context.Context) error, receiptClock func() time.Time) History {
	target := marketminute.Target{Market: "kr", Symbol: item.Symbol, Venue: item.Venue}
	day := item.From.In(kst.Zone).Format(DateLayout)
	h := History{End: "page_limit"}
	frames := make(map[time.Time]marketminute.FrameRow)
	var receipts map[time.Time]time.Time
	if receiptClock != nil {
		receipts = make(map[time.Time]time.Time)
	}

	// Do not infer exhaustion from a short page. Stop at an explicit empty
	// response, a preceding date, or the lower bound of the requested session.
	for range 30 {
		var admitted bool
		var refusal error
		response := client.FetchDomesticDatedPage(ctx, target, cursor, func(ctx context.Context) error {
			refusal = sourcepool.AcquireRequest(ctx)
			if refusal == nil && admit != nil {
				refusal = admit(ctx)
			}
			admitted = refusal == nil
			return refusal
		})
		var receivedAt time.Time
		if receiptClock != nil && response.Err == nil {
			receivedAt = receiptClock().UTC()
		}
		if refusal != nil {
			h.Err, h.End = refusal, "request_blocked"
			if admit == nil {
				return h
			}
			break
		}
		class := marketminute.ErrorClass(response.Err)
		if admitted {
			sourcepool.ObserveRequest(ctx, sourcepool.Result{Err: response.Err, StatusCode: response.StatusCode,
				RetryAfter: response.RetryAfter, RateLimited: response.RateLimited,
				Local: class == "token_unavailable" || class == "credential_host" || ctx.Err() != nil})
		}
		if response.Err != nil {
			h.End, h.Err = "request_failed", errors.New(class)
			h.rateLimited = response.RateLimited
			if admit == nil {
				return h
			}
			if ctx.Err() != nil {
				h.Err = ctx.Err()
			}
			break
		}
		h.Pages++
		if len(response.Rows) == 0 {
			h.End = "empty_page"
			break
		}
		h.Raw += len(response.Rows)
		oldest := cursor.Add(time.Minute)
		for _, row := range response.Rows {
			at, err := time.ParseInLocation("2006-01-02 15:04", row.DateTime, kst.Zone)
			if err != nil {
				h.Invalid++
				h.End, h.Err = "malformed_label", sourcepool.ErrMalformed
				return h
			}
			at = at.Truncate(time.Minute)
			date := at.Format(DateLayout)
			if h.Oldest == "" || date < h.Oldest {
				h.Oldest = date
			}
			if at.Before(oldest) {
				oldest = at
			}
			if date != day {
				h.OtherDate++
				if date < day {
					continue
				}
			}
			if at.After(cursor) {
				// An identical overlap is harmless if this page advances.
				if previous, ok := frames[at]; ok && reflect.DeepEqual(previous, row) {
					continue
				}
				h.End, h.Err = "invalid_cursor", errIncomplete
				return h
			}
			if previous, ok := frames[at]; ok && !reflect.DeepEqual(previous, row) {
				h.End, h.Err = "conflicting_minute", sourcepool.ErrMalformed
				return h
			}
			frames[at] = row
			if receipts != nil {
				key := at.UTC()
				if _, seen := receipts[key]; !seen {
					receipts[key] = receivedAt
				}
			}
		}
		next := oldest.Add(-time.Minute)
		if oldest.After(cursor) {
			h.End, h.Err = "stalled_cursor", errIncomplete
			return h
		}
		if oldest.In(kst.Zone).Format(DateLayout) < day {
			h.End = "previous_date"
			break
		}
		if next.Before(floor) {
			if admit == nil {
				h.End = "session_start"
				break
			}
			proven := marketminute.KRValueProvenFrom(frameRows(frames), item.Venue)
			if !proven.IsZero() && !proven.After(item.From) {
				h.End = "baseline_proven"
				break
			}
		}
		cursor = next
	}
	if h.End == "page_limit" {
		h.Err = errIncomplete
		if admit == nil {
			return h
		}
	}
	rows := frameRows(frames)
	var provenFrom time.Time
	if admit != nil {
		provenFrom = marketminute.KRValueProvenFrom(rows, item.Venue)
	}
	result := marketminute.BarsFromFrame(rows, "kr", item.Symbol, item.Venue, observed, cal)
	h.Invalid = result.SkippedInvalid
	if h.Invalid > 0 || result.SkippedForming > 0 {
		if h.Err == nil {
			h.End, h.Err = "invalid_rows", errIncomplete
		}
		if admit == nil {
			return h
		}
	}
	h.Bars = result.Bars
	for i := range h.Bars {
		h.Bars[i].ReceivedAt = receipts[h.Bars[i].TimeUTC]
		// A difference across a missing minute could include that minute's
		// trades. The first-minute proof in BarsFromFrame still applies.
		if (admit != nil && (provenFrom.IsZero() || h.Bars[i].TimeUTC.Before(provenFrom))) ||
			(i > 0 && h.Bars[i].TimeUTC.Sub(h.Bars[i-1].TimeUTC) != time.Minute) {
			h.Bars[i].Value = nil
		}
	}
	return h
}

func frameRows(frames map[time.Time]marketminute.FrameRow) []marketminute.FrameRow {
	rows := make([]marketminute.FrameRow, 0, len(frames))
	for _, row := range frames {
		rows = append(rows, row)
	}
	return rows
}

func kisRetainsDate(day string, now time.Time) bool {
	local := now.In(kst.Zone)
	earliest := time.Date(local.Year()-1, local.Month(), local.Day(), 0, 0, 0, 0, kst.Zone)
	return day >= earliest.Format(DateLayout)
}

type kisOverseasPages interface {
	FetchOverseasPage(context.Context, marketminute.Target, string, func(context.Context) error) marketminute.FetchResult
}

const overseasPageLimit = 30

// ReadKISOverseasWindow reads the closed US slots of one source-pool item
// through the overseas minute keyb cursor (HHDFS76950200). The walk starts at
// the item's end cursor (YYYYMMDDHHMMSS in the venue's local clock, capped at
// the last closed minute) and pages backwards with the oldest row minus one
// minute until a page reaches item.From. A day whose pages never reach
// item.From (KIS no longer serves it, or the page limit) stays incomplete, so
// its missing minutes stay not_collected.
func ReadKISOverseasWindow(ctx context.Context, client kisOverseasPages, cal *marketminute.Calendar, item sourcepool.Item, now func() time.Time, admit func(context.Context) error) sourcepool.Result {
	observed := now()
	local := marketminute.Eastern
	if item.Pool == sourcepool.PoolUSDay {
		local = kst.Zone
	}
	latestClosed := observed.Add(-70 * time.Second).Truncate(time.Minute)
	cursor := item.To.Add(-time.Minute)
	if cursor.After(latestClosed) {
		cursor = latestClosed
	}
	if cursor.Before(item.From) {
		return sourcepool.Result{Local: true}
	}
	target := marketminute.Target{Market: "us", Symbol: item.Symbol, Venue: item.Venue}
	frames := make(map[time.Time]marketminute.FrameRow)
	receipts := make(map[time.Time]time.Time)
	var walkErr error
	rateLimited := false
	covered := false
	for range overseasPageLimit {
		keyb := cursor.In(local).Format("20060102150405")
		var admitted bool
		var refusal error
		response := client.FetchOverseasPage(ctx, target, keyb, func(ctx context.Context) error {
			refusal = sourcepool.AcquireRequest(ctx)
			if refusal == nil && admit != nil {
				refusal = admit(ctx)
			}
			admitted = refusal == nil
			return refusal
		})
		var receivedAt time.Time
		if response.Err == nil {
			receivedAt = now().UTC()
		}
		if refusal != nil {
			walkErr = refusal
			rateLimited = errors.Is(refusal, sourcepool.ErrBudgetWait)
			break
		}
		class := marketminute.ErrorClass(response.Err)
		if admitted {
			sourcepool.ObserveRequest(ctx, sourcepool.Result{Err: response.Err, StatusCode: response.StatusCode,
				RetryAfter: response.RetryAfter, RateLimited: response.RateLimited,
				Local: class == "token_unavailable" || class == "credential_host" || ctx.Err() != nil})
		}
		if response.Err != nil {
			walkErr = errors.New(class)
			rateLimited = response.RateLimited
			if ctx.Err() != nil {
				walkErr = ctx.Err()
			}
			break
		}
		if len(response.Rows) == 0 {
			walkErr = errIncomplete
			break
		}
		var oldest time.Time
		bad := false
		for _, row := range response.Rows {
			at, err := parseOverseasLabel(row.DateTime, local)
			if err != nil {
				walkErr = sourcepool.ErrMalformed
				bad = true
				break
			}
			if oldest.IsZero() || at.Before(oldest) {
				oldest = at
			}
			if at.After(cursor) {
				if previous, ok := frames[at]; ok && reflect.DeepEqual(previous, row) {
					continue
				}
				walkErr = sourcepool.ErrMalformed
				bad = true
				break
			}
			if at.Before(item.From) {
				continue
			}
			if previous, ok := frames[at]; ok && !reflect.DeepEqual(previous, row) {
				walkErr = sourcepool.ErrMalformed
				bad = true
				break
			}
			frames[at] = row
			if _, seen := receipts[at]; !seen {
				receipts[at] = receivedAt
			}
		}
		if bad {
			break
		}
		if oldest.IsZero() {
			walkErr = sourcepool.ErrMalformed
			break
		}
		if !oldest.After(item.From) {
			covered = true
			break
		}
		next := oldest.Add(-time.Minute)
		if !next.Before(cursor) {
			walkErr = errIncomplete
			break
		}
		cursor = next
	}
	if walkErr == nil && !covered {
		walkErr = errIncomplete
	}
	rows := make([]marketminute.FrameRow, 0, len(frames))
	for _, row := range frames {
		rows = append(rows, row)
	}
	frame := marketminute.BarsFromFrame(rows, "us", item.Symbol, item.Venue, observed, cal)
	if walkErr == nil && (frame.SkippedInvalid > 0 || frame.SkippedForming > 0) {
		walkErr = errIncomplete
	}
	var bars []marketminute.Bar
	for _, bar := range frame.Bars {
		if !bar.TimeUTC.Before(item.From) && bar.TimeUTC.Before(item.To) {
			bar.ReceivedAt = receipts[bar.TimeUTC]
			bars = append(bars, bar)
		}
	}
	if walkErr != nil {
		if errors.Is(walkErr, errIncomplete) {
			return sourcepool.Result{Bars: bars, Partial: len(bars) > 0, Incomplete: true, RateLimited: rateLimited, Local: true}
		}
		return sourcepool.Result{Bars: bars, Partial: len(bars) > 0, Err: walkErr, RateLimited: rateLimited, Local: true}
	}
	return sourcepool.Result{Bars: bars}
}

func parseOverseasLabel(raw string, local *time.Location) (time.Time, error) {
	for _, layout := range []string{"2006-01-02 15:04", "2006-01-02 15:04:05"} {
		if at, err := time.ParseInLocation(layout, raw, local); err == nil {
			return at.UTC().Truncate(time.Minute), nil
		}
	}
	return time.Time{}, sourcepool.ErrMalformed
}
