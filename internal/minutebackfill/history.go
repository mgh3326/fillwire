// Package minutebackfill reads whole trading days through read-only chart
// adapters and writes the research store's backfill tables.
package minutebackfill

import (
	"context"
	"errors"
	"fmt"
	"math"
	"regexp"
	"time"

	"github.com/mgh3326/fillwire/internal/kst"
	"github.com/mgh3326/fillwire/internal/marketminute"
	"github.com/mgh3326/fillwire/internal/ratebudget"
	"github.com/mgh3326/fillwire/internal/sourcepool"
	"github.com/mgh3326/fillwire/internal/sourcepool/kbchart"
)

const DateLayout = "2006-01-02"

var (
	krSymbol      = regexp.MustCompile(`^[0-9]{6}$`)
	usSymbol      = regexp.MustCompile(`^[A-Z][A-Z0-9.-]{0,31}$`)
	upbitSymbol   = regexp.MustCompile(`^KRW-[A-Z0-9]{1,20}$`)
	ErrDaytime    = errors.New("KIS backfill is blocked on XKRX trading days from 08:00 to 20:00 KST")
	errIncomplete = errors.New("incomplete history")
)

type Scope struct{ Market, Venue string }

type Job struct {
	Scope
	Symbol string
	Day    string
}

func (j Job) Bounds() (time.Time, time.Time, error) {
	var zone *time.Location
	switch j.Scope {
	case Scope{"kr", "KRX"}, Scope{"kr", "NXT"}:
		if krSymbol.MatchString(j.Symbol) {
			zone = kst.Zone
		}
	case Scope{"us", "COMBINED"}:
		if usSymbol.MatchString(j.Symbol) {
			zone = marketminute.Eastern
		}
	case Scope{"crypto", "UPBIT"}:
		if upbitSymbol.MatchString(j.Symbol) {
			zone = time.UTC
		}
	}
	if zone == nil {
		return time.Time{}, time.Time{}, errors.New("invalid market, venue or symbol")
	}
	day, err := time.ParseInLocation(DateLayout, j.Day, zone)
	if err != nil {
		return time.Time{}, time.Time{}, errors.New("invalid job date")
	}
	return day, day.AddDate(0, 0, 1), nil
}

func (j Job) item(class string) (sourcepool.Item, error) {
	from, to, err := j.Bounds()
	item := sourcepool.Item{Symbol: j.Symbol, From: from, To: to, Class: class}
	switch j.Venue {
	case "KRX":
		item.Pool, item.Venue = sourcepool.PoolKRXRegular, "KRX"
	case "NXT":
		item.Pool, item.Venue = sourcepool.PoolNXT, "NTX"
	case "UPBIT":
		// No sourcepool adapter serves crypto; the window is the UTC day.
		item.Venue = "UPBIT"
	case "COMBINED":
		// Use the common US pre/regular/post calendar. The DB row is COMBINED.
		item.Pool, item.Venue = sourcepool.PoolUSRegular, "NASD"
		if err == nil {
			item.From = time.Date(from.Year(), from.Month(), from.Day(), 4, 0, 0, 0, from.Location())
			item.To = time.Date(from.Year(), from.Month(), from.Day(), 20, 0, 0, 0, from.Location())
		}
	}
	return item, err
}

type History struct {
	rateLimited                    bool
	Bars                           []marketminute.Bar
	Pages, Raw, OtherDate, Invalid int
	Oldest, End                    string
	Stage, ErrorClass              string
	Err                            error
}

type Verification struct {
	Evidence  string
	OldestDay string
}

type Source struct {
	Name, TR, Adjustment string
	// Empty evidence is admitted only for the KIS dated KR reader.
	Evidence map[Scope]Verification
	Rate     float64
	read     func(context.Context, Job) History
}

func (s Source) canProbe(scope Scope) bool {
	_, ok := s.Evidence[scope]
	return ok
}

// Adapter reuses a sourcepool reader that already accepts a historical Item.
// Each continuation, including a token retry, uses the same request budget.
func Adapter(adapter sourcepool.Source, rate float64, tr, adjustment, class string, evidence map[Scope]Verification) Source {
	return Source{Name: adapter.Name(), TR: tr, Adjustment: adjustment, Rate: rate, Evidence: evidence,
		read: func(ctx context.Context, job Job) History {
			item, err := job.item(class)
			if err != nil || !sourcepool.Serves(adapter, item.Pool) {
				return History{Err: errors.New("unsupported chart window")}
			}
			result := adapter.Fetch(ctx, item)
			history := History{Bars: result.Bars, Err: result.Err, End: "adapter_complete"}
			if result.Err != nil {
				history.End = "adapter_failed"
				var diagnostic interface {
					DiagnosticStage() string
					DiagnosticClass() string
				}
				if errors.As(result.Err, &diagnostic) {
					history.Stage = diagnostic.DiagnosticStage()
					history.ErrorClass = diagnostic.DiagnosticClass()
				}
			}
			if result.Incomplete {
				history.Err = errIncomplete
				history.End = "adapter_incomplete"
				if adapter.Name() == sourcepool.SourceKB {
					history.Stage = kbchart.StageChartResponse
					history.ErrorClass = kbchart.ClassIncompleteResponse
				}
			}
			return history
		},
	}
}

type Environment struct {
	Calendar     *marketminute.Calendar
	Clock        ratebudget.Clock
	Sleep        func(context.Context, time.Duration) error
	AllowDaytime bool
}

type wallClock struct{}

func (wallClock) Now() time.Time { return time.Now() }

func (e Environment) clock() ratebudget.Clock {
	if e.Clock == nil {
		return wallClock{}
	}
	return e.Clock
}

func (e Environment) sleeper() func(context.Context, time.Duration) error {
	if e.Sleep != nil {
		return e.Sleep
	}
	return func(ctx context.Context, wait time.Duration) error {
		timer := time.NewTimer(wait)
		defer timer.Stop()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-timer.C:
			return nil
		}
	}
}

func (e Environment) CheckDaytime() error {
	now := e.clock().Now().In(kst.Zone)
	if !e.AllowDaytime && now.Hour() >= 8 && now.Hour() < 20 && e.Calendar.KRTradingDay(now) {
		return ErrDaytime
	}
	return nil
}

type reader struct {
	Source
	env         Environment
	limiter     *ratebudget.Limiter
	key         ratebudget.Key
	requestWait time.Duration
}

func (e Environment) reader(source Source) (reader, error) {
	if e.Calendar == nil || source.read == nil || source.Name == "" {
		return reader{}, errors.New("history source and calendar are required")
	}
	interval := float64(time.Second) / source.Rate
	if source.Rate <= 0 || math.IsNaN(interval) || math.IsInf(source.Rate, 0) || interval >= float64(math.MaxInt64-time.Second) {
		return reader{}, errors.New("history rate must have a representable request interval")
	}
	requestWait := max(time.Minute, time.Duration(math.Ceil(interval))+time.Second)
	key := ratebudget.Key{Provider: source.Name, AccountRef: "backfill", Endpoint: source.TR + "|/minute-backfill"}
	limit := ratebudget.Limit{Rate: source.Rate, Burst: 1}
	limiter, err := ratebudget.New(ratebudget.Config{Clock: e.clock(), ResearchShare: 1, Providers: []ratebudget.Provider{
		{Name: key.Provider, AccountRef: key.AccountRef, Limit: limit, Endpoints: []ratebudget.Endpoint{{Name: key.Endpoint, Limit: limit}}},
	}})
	return reader{Source: source, env: e, limiter: limiter, key: key, requestWait: requestWait}, err
}

func (r reader) supports(job Job) bool {
	evidence, ok := r.Evidence[job.Scope]
	if !ok {
		return false
	}
	if r.Name == sourcepool.SourceKIS {
		return kisRetainsDate(job.Day, r.env.clock().Now())
	}
	return evidence.Evidence != "" && job.Day >= evidence.OldestDay
}

func (r reader) fetch(ctx context.Context, job Job) (History, int) {
	item, err := job.item("")
	if err != nil {
		return History{Err: err}, 0
	}
	now := r.env.clock().Now()
	day := item.From
	closed := !time.Date(day.Year(), day.Month(), day.Day(), 20, 1, 10, 0, day.Location()).After(now)
	if job.Market == "crypto" {
		// Crypto trades all day: the day is over once its 23:59 bar is.
		closed = marketminute.IsClosed(item.To.Add(-time.Minute), now)
	}
	if !closed {
		history := History{End: "day_not_closed", Err: errors.New("trading day is still open")}
		if r.Name == sourcepool.SourceKB {
			history.Stage = kbchart.StageInputValidation
			history.ErrorClass = "day_not_closed"
		}
		return history, 0
	}
	if !r.canProbe(job.Scope) {
		return History{Err: errors.New("unsupported source venue")}, 0
	}
	before := func() error {
		if r.Name == sourcepool.SourceKIS {
			return r.env.CheckDaytime()
		}
		return nil
	}
	if err := before(); err != nil {
		return History{Err: err}, 0
	}
	var history History
	stats := sourcepool.WithRequestBudget(ctx, r.limiter, r.key, r.requestWait, r.env.sleeper(), before, func(ctx context.Context) {
		history = r.read(ctx, job)
	})
	if r.Name != sourcepool.SourceKIS {
		history.Pages, history.Raw, history.OtherDate, history.Oldest = stats.Pages, stats.Raw, stats.OtherDate, stats.Oldest
	}
	if history.Err != nil {
		return history, stats.Calls
	}
	previous := time.Time{}
	for i := range history.Bars {
		bar := &history.Bars[i]
		if bar.Symbol != job.Symbol || bar.Source != r.Name || bar.Venue != item.Venue || bar.SessionDate.Format(DateLayout) != job.Day ||
			bar.TimeUTC.Before(item.From) || !bar.TimeUTC.Before(item.To) ||
			!bar.TimeUTC.After(previous) || !bar.TimeUTC.Equal(bar.TimeUTC.Truncate(time.Minute)) ||
			!marketminute.IsClosed(bar.TimeUTC, now) {
			history.End, history.Err = "invalid_rows", fmt.Errorf("invalid history bar at index %d", i)
			break
		}
		if err := validateNumerics(*bar); err != nil {
			history.Invalid++
			history.End, history.Err = "invalid_rows", err
			break
		}
		previous = bar.TimeUTC
		bar.Venue = job.Venue
	}
	return history, stats.Calls
}

func validateNumerics(bar marketminute.Bar) error {
	for _, raw := range []string{bar.Open, bar.High, bar.Low, bar.Close, bar.Volume} {
		if _, err := toFloat(raw); err != nil {
			return err
		}
	}
	if bar.Value != nil {
		_, err := toFloat(*bar.Value)
		return err
	}
	return nil
}
