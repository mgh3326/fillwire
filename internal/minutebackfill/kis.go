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
func ReadKISWindow(ctx context.Context, client kisPages, cal *marketminute.Calendar, item sourcepool.Item, now func() time.Time, admit func(context.Context, bool) error) sourcepool.Result {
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
	var partialFrom time.Time
	history := walkKIS(ctx, client, cal, item, observed, cursor, item.From, admit, now)
	if history.provenFrom.After(item.From) && history.provenFrom.Before(item.To) {
		partialFrom = history.provenFrom
	}
	if history.Err != nil && partialFrom.IsZero() {
		// Request outcomes were already recorded by the page reader.
		return sourcepool.Result{Err: history.Err, Local: true}
	}
	var bars []marketminute.Bar
	for _, bar := range history.Bars {
		if !bar.TimeUTC.Before(item.From) && !bar.TimeUTC.Before(partialFrom) && bar.TimeUTC.Before(item.To) {
			bars = append(bars, bar)
		}
	}
	return sourcepool.Result{Bars: bars, PartialFrom: partialFrom, Err: history.Err, Local: history.Err != nil}
}

func isBudgetRefusal(err error) bool {
	return errors.Is(err, sourcepool.ErrBudgetWait) || errors.Is(err, sourcepool.ErrCircuitOpen)
}

func walkKIS(ctx context.Context, client kisPages, cal *marketminute.Calendar, item sourcepool.Item, observed, cursor, floor time.Time, admit func(context.Context, bool) error, receiptClock func() time.Time) History {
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
				refusal = admit(ctx, h.Pages > 0)
			}
			admitted = refusal == nil
			return refusal
		})
		var receivedAt time.Time
		if receiptClock != nil && response.Err == nil {
			receivedAt = receiptClock().UTC()
		}
		if refusal != nil {
			if admit != nil && errors.Is(ctx.Err(), context.DeadlineExceeded) {
				refusal = sourcepool.ErrBudgetWait
			}
			h.Err, h.End = refusal, "request_blocked"
			if admit == nil || h.Pages == 0 || !isBudgetRefusal(refusal) {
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
			if admit != nil && h.Pages > 0 && errors.Is(ctx.Err(), context.DeadlineExceeded) {
				h.End, h.Err = "request_timeout", context.DeadlineExceeded
				break
			}
			h.End, h.Err = "request_failed", errors.New(class)
			return h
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
		return h
	}
	rows := frameRows(frames)
	if isBudgetRefusal(h.Err) || h.End == "request_timeout" {
		h.provenFrom = marketminute.KRValueProvenFrom(rows, item.Venue)
	}
	result := marketminute.BarsFromFrame(rows, "kr", item.Symbol, item.Venue, observed, cal)
	h.Invalid = result.SkippedInvalid
	if h.Invalid > 0 || result.SkippedForming > 0 {
		h.End, h.Err = "invalid_rows", errIncomplete
		return h
	}
	h.Bars = result.Bars
	for i := range h.Bars {
		h.Bars[i].ReceivedAt = receipts[h.Bars[i].TimeUTC]
		// A difference across a missing minute could include that minute's
		// trades. The first-minute proof in BarsFromFrame still applies.
		if i > 0 && h.Bars[i].TimeUTC.Sub(h.Bars[i-1].TimeUTC) != time.Minute {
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
