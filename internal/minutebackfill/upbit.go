package minutebackfill

import (
	"context"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/mgh3326/fillwire/internal/chartapi/upbitsrc"
	"github.com/mgh3326/fillwire/internal/marketminute"
	"github.com/mgh3326/fillwire/internal/sourcepool"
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
)

type upbitResponse struct {
	status     int
	retryAfter time.Duration
	// exhausted: Remaining-Req reports no request left in this second.
	exhausted bool
}

type roundTripper func(*http.Request) (*http.Response, error)

func (f roundTripper) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

// Upbit reads one UTC day of a KRW market by paging Upbit's public 1m candles
// backwards with the "to" cursor. It needs no credential. Upbit sends no candle
// for a minute without trades, and none is made up here.
func Upbit(env Environment, client *http.Client, rate float64) Source {
	// The wait Upbit asked for outlives one job: the limit is per IP.
	var hold time.Time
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
		var response upbitResponse
		observed := *client
		observed.Transport = roundTripper(func(request *http.Request) (*http.Response, error) {
			result, err := base.RoundTrip(request)
			if result != nil {
				response = readUpbitResponse(result)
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
		cursor, limited := item.To, 0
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
			if response.status == 0 {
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
				if limited++; limited < upbitAttempts {
					continue
				}
				return fail("rate_limited", err)
			}
			if err != nil {
				return fail("request_failed", err)
			}
			limited = 0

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

func readUpbitResponse(response *http.Response) upbitResponse {
	out := upbitResponse{status: response.StatusCode}
	if seconds, err := strconv.Atoi(strings.TrimSpace(response.Header.Get("Retry-After"))); err == nil && seconds > 0 && seconds <= 86400 {
		out.retryAfter = time.Duration(seconds) * time.Second
	}
	// Remaining-Req: group=candles; min=600; sec=9
	for _, part := range strings.Split(response.Header.Get("Remaining-Req"), ";") {
		out.exhausted = out.exhausted || strings.TrimSpace(part) == "sec=0"
	}
	return out
}
