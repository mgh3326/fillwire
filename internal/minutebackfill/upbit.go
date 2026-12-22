package minutebackfill

import (
	"context"
	"errors"
	"io"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/mgh3326/fillwire/internal/chartapi/upbitsrc"
	"github.com/mgh3326/fillwire/internal/marketminute"
	"github.com/mgh3326/fillwire/internal/sourcepool"
	"github.com/mgh3326/fillwire/internal/upbitminute"
)

const (
	// SourceUpbit names the source in --verified, the rate budget and the
	// manifest. Stored bars carry upbitRowSource, the research store's name
	// for Upbit REST rows.
	SourceUpbit    = "UPBIT"
	upbitRowSource = "UPBIT_REST"
	upbitTR        = "candles/minutes/1"
	// UpbitMaxRate is Upbit's per-IP limit of the candle group, per second.
	UpbitMaxRate = 10
	// upbitAttempts bounds the requests spent on one rate-limited page.
	upbitAttempts = 6
	// upbitBlockWait is the least wait after 418, Upbit's temporary IP block.
	upbitBlockWait = time.Minute
	// upbitCloseMargin is how long after a day ends its last bar is final.
	upbitCloseMargin = 10 * time.Second
)

var (
	// ErrUpbitBlocked stops the run on 418, Upbit's temporary IP block: Upbit
	// gave no usable wait, or the page's upbitAttempts are spent. Another
	// request could extend the block.
	ErrUpbitBlocked = errors.New("Upbit refused with 418 and the run stopped; wait before running again")
	errDayUnproven  = errors.New("Upbit's Date does not show the day as closed")
)

type upbitResponse struct {
	status     int
	header     http.Header
	roundTrip  time.Duration
	retryAfter time.Duration
	// exhausted: Remaining-Req reports no request left in this second.
	exhausted bool
	// broken is set when the body could not be read.
	broken error
}

type upbitBody struct {
	io.ReadCloser
	broken *error
}

func (b upbitBody) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
	if err != nil && err != io.EOF {
		*b.broken = err
	}
	return n, err
}

type roundTripper func(*http.Request) (*http.Response, error)

func (f roundTripper) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

// Upbit reads one UTC day of a KRW market by paging Upbit's public 1m candles
// backwards with the "to" cursor. It needs no credential. Upbit sends no candle
// for a minute without trades, and none is made up here.
func Upbit(env Environment, client *http.Client, rate float64) Source {
	// The wait Upbit asked for, and a block, outlive one job: both are per IP.
	var hold time.Time
	var blocked bool
	source := Source{Name: SourceUpbit, TR: upbitTR, Adjustment: "UNADJUSTED", Rate: rate,
		Evidence: map[Scope]Verification{{"crypto", "UPBIT"}: {}}}
	source.read = func(ctx context.Context, job Job) History {
		item, err := job.item("")
		if err != nil {
			return History{Err: err}
		}
		base := client.Transport
		if base == nil {
			base = http.DefaultTransport
		}
		if blocked {
			return History{End: "upbit_blocked", Err: ErrUpbitBlocked}
		}
		var response upbitResponse
		observed := *client
		observed.Transport = roundTripper(func(request *http.Request) (*http.Response, error) {
			sent := env.clock().Now()
			result, err := base.RoundTrip(request)
			if result != nil {
				now := env.clock().Now()
				response = readUpbitResponse(result, now)
				response.roundTrip = now.Sub(sent)
				result.Body = upbitBody{result.Body, &response.broken}
			}
			return result, err
		})
		api := &upbitsrc.Client{HTTP: &observed, Now: env.clock().Now}

		h := History{}
		// A failed day is read again whole, so its manifest keeps no partial rows.
		fail := func(end string, err error) History {
			h.Bars, h.End, h.Err = nil, end, err
			return h
		}
		cursor, limited, proven := item.To, 0, false
		for {
			if wait := hold.Sub(env.clock().Now()); wait > 0 {
				if err := env.sleeper()(ctx, wait); err != nil {
					return fail("request_blocked", err)
				}
			}
			if err := sourcepool.AcquireRequest(ctx); err != nil {
				return fail("request_blocked", err)
			}
			response = upbitResponse{}
			requested := env.clock().Now()
			page, received, err := api.MinutePage(ctx, job.Symbol, cursor)
			result := sourcepool.Result{StatusCode: response.status, RetryAfter: response.retryAfter,
				RateLimited: response.status == http.StatusTeapot, Local: ctx.Err() != nil}
			// A transport failure counts against the endpoint even when
			// headers arrived first.
			if response.status == 0 || response.broken != nil {
				result.Err = err
			}
			sourcepool.ObserveRequest(ctx, result)

			now := env.clock().Now()
			var wait time.Duration
			if response.exhausted {
				wait = time.Second
			}
			rateLimited := response.status == http.StatusTooManyRequests || response.status == http.StatusTeapot
			if rateLimited {
				// Without Retry-After the budget backs off exponentially.
				wait = max(wait, response.retryAfter)
				if response.status == http.StatusTeapot {
					wait = max(wait, upbitBlockWait)
				}
			}
			if until := now.Add(wait); wait > 0 && until.After(hold) {
				hold = until
			}
			if rateLimited {
				if limited++; limited < upbitAttempts && (response.status != http.StatusTeapot || response.retryAfter > 0) {
					continue
				}
				if response.status == http.StatusTeapot {
					blocked = true
					return fail("upbit_blocked", ErrUpbitBlocked)
				}
				return fail("rate_limited", err)
			}
			if err != nil {
				return fail("request_failed", err)
			}
			limited = 0
			// The host clock alone cannot close a day: until Upbit's own clock
			// has passed it, the first page may hold a forming 23:59 bar or
			// none yet. Such a day stays retryable.
			if !proven {
				if !upbitminute.ServerPast(response.header, response.roundTrip, item.To.Add(upbitCloseMargin)) {
					return fail("day_not_closed", errDayUnproven)
				}
				proven = true
			}

			raw := make([]sourcepool.Row, len(page))
			for i, candle := range page {
				raw[i] = sourcepool.Row{At: candle.Time}
			}
			sourcepool.RecordHistoryPage(ctx, raw, sourcepool.LabelStart, item)
			if len(page) == 0 {
				h.End = "empty_page"
				break
			}
			oldest := cursor
			for _, candle := range page {
				// "to" is exclusive; anything at or after it would loop or repeat.
				if !candle.Time.Before(cursor) {
					return fail("invalid_cursor", errIncomplete)
				}
				if candle.Time.Before(oldest) {
					oldest = candle.Time
				}
				if candle.Time.Before(item.From) || !marketminute.IsClosed(candle.Time, requested) {
					continue
				}
				value := candle.Value
				h.Bars = append(h.Bars, marketminute.Bar{TimeUTC: candle.Time, SessionDate: item.From,
					Symbol: job.Symbol, Venue: item.Venue, Source: SourceUpbit, Open: candle.Open, High: candle.High,
					Low: candle.Low, Close: candle.Close, Volume: candle.Volume, Value: &value, ReceivedAt: received})
			}
			// A short page is not proof of the start of history, so only the day
			// start or an empty page ends the walk.
			if !oldest.After(item.From) {
				h.End = "day_start"
				break
			}
			cursor = oldest
		}
		slices.SortStableFunc(h.Bars, func(a, b marketminute.Bar) int { return a.TimeUTC.Compare(b.TimeUTC) })
		return h
	}
	return source
}

// upbitRetryAfter reads either form of Retry-After, as a wait of at most a
// day. Zero means the header states no usable expiry.
func upbitRetryAfter(header http.Header, now time.Time) time.Duration {
	raw := strings.TrimSpace(header.Get("Retry-After"))
	var wait time.Duration
	if seconds, err := strconv.Atoi(raw); err == nil {
		if seconds > 0 && seconds <= 86400 {
			wait = time.Duration(seconds) * time.Second
		}
	} else if until, err := http.ParseTime(raw); err == nil {
		// Measure a date against the server's clock when it gives one.
		if served, err := http.ParseTime(header.Get("Date")); err == nil {
			now = served
		}
		wait = until.Sub(now)
	}
	if wait > 24*time.Hour {
		return 0
	}
	return max(wait, 0)
}

func readUpbitResponse(response *http.Response, now time.Time) upbitResponse {
	out := upbitResponse{status: response.StatusCode, header: response.Header,
		retryAfter: upbitRetryAfter(response.Header, now)}
	// Remaining-Req: group=candles; min=600; sec=9
	for _, part := range strings.Split(response.Header.Get("Remaining-Req"), ";") {
		out.exhausted = out.exhausted || strings.TrimSpace(part) == "sec=0"
	}
	return out
}
