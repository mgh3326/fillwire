// Package minutebackfill reads whole trading days through read-only chart
// adapters and writes the research store's backfill tables.
package minutebackfill

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"time"

	"github.com/mgh3326/fillwire/internal/kst"
	"github.com/mgh3326/fillwire/internal/marketminute"
	"github.com/mgh3326/fillwire/internal/ratebudget"
	"github.com/mgh3326/fillwire/internal/sourcepool"
)

const DateLayout = "2006-01-02"

var (
	krSymbol      = regexp.MustCompile(`^[0-9]{6}$`)
	usSymbol      = regexp.MustCompile(`^[A-Z][A-Z0-9.-]{0,31}$`)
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
	case "COMBINED":
		// Use the common US pre/regular/post calendar. The DB row is COMBINED.
		item.Pool, item.Venue = sourcepool.PoolUSRegular, "NASD"
	}
	return item, err
}

type History struct {
	Bars                           []marketminute.Bar
	Pages, Raw, OtherDate, Invalid int
	Oldest, End                    string
	Err                            error
}

type Source struct {
	Name, TR, Adjustment string
	// Empty evidence is admitted only for the KIS dated KR reader.
	Evidence map[Scope]string
	Rate     float64
	read     func(context.Context, Job) History
}

func (s Source) supports(scope Scope) bool {
	evidence, ok := s.Evidence[scope]
	return ok && (s.Name == sourcepool.SourceKIS || evidence != "")
}

func (s Source) canProbe(scope Scope) bool {
	_, ok := s.Evidence[scope]
	return ok
}

// Adapter reuses a sourcepool reader that already accepts a historical Item.
// Each continuation, including a token retry, uses the same request budget.
func Adapter(adapter sourcepool.Source, rate float64, tr, adjustment, class string, evidence map[Scope]string) Source {
	return Source{Name: adapter.Name(), TR: tr, Adjustment: adjustment, Rate: rate, Evidence: evidence,
		read: func(ctx context.Context, job Job) History {
			item, err := job.item(class)
			if err != nil || !sourcepool.Serves(adapter, item.Pool) {
				return History{Err: errors.New("unsupported chart window")}
			}
			result := adapter.Fetch(ctx, item)
			history := History{Bars: result.Bars, Err: result.Err, End: "adapter_complete", Raw: len(result.Bars)}
			if result.Incomplete {
				history.Err = errIncomplete
				history.End = "adapter_incomplete"
			}
			if len(result.Bars) > 0 {
				history.Oldest = result.Bars[0].SessionDate.Format(DateLayout)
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

func (e Environment) CheckDaytime() error {
	now := e.clock().Now().In(kst.Zone)
	if !e.AllowDaytime && now.Hour() >= 8 && now.Hour() < 20 && e.Calendar.KRTradingDay(now) {
		return ErrDaytime
	}
	return nil
}

type reader struct {
	Source
	env     Environment
	limiter *ratebudget.Limiter
	key     ratebudget.Key
}

func (e Environment) reader(source Source) (reader, error) {
	if e.Calendar == nil || source.read == nil || source.Name == "" {
		return reader{}, errors.New("history source and calendar are required")
	}
	key := ratebudget.Key{Provider: source.Name, AccountRef: "backfill", Endpoint: source.TR + "|/minute-backfill"}
	limit := ratebudget.Limit{Rate: source.Rate, Burst: 1}
	limiter, err := ratebudget.New(ratebudget.Config{Clock: e.clock(), ResearchShare: 1, Providers: []ratebudget.Provider{
		{Name: key.Provider, AccountRef: key.AccountRef, Limit: limit, Endpoints: []ratebudget.Endpoint{{Name: key.Endpoint, Limit: limit}}},
	}})
	return reader{Source: source, env: e, limiter: limiter, key: key}, err
}

func (r reader) fetch(ctx context.Context, job Job) (History, int) {
	day, _, err := job.Bounds()
	if err != nil {
		return History{Err: err}, 0
	}
	now := r.env.clock().Now()
	if time.Date(day.Year(), day.Month(), day.Day(), 20, 1, 10, 0, day.Location()).After(now) {
		return History{Err: errors.New("trading day is still open")}, 0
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
	sleep := r.env.Sleep
	if sleep == nil {
		sleep = func(ctx context.Context, wait time.Duration) error {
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
	var history History
	calls := sourcepool.WithRequestBudget(ctx, r.limiter, r.key, time.Minute, sleep, before, func(ctx context.Context) {
		history = r.read(ctx, job)
	})
	if history.Pages == 0 && history.Err == nil {
		history.Pages = calls
	}
	if history.Err != nil {
		return history, calls
	}
	previous := time.Time{}
	for i := range history.Bars {
		bar := &history.Bars[i]
		if bar.Symbol != job.Symbol || bar.Source != r.Name || bar.SessionDate.Format(DateLayout) != job.Day ||
			!bar.TimeUTC.After(previous) || !bar.TimeUTC.Equal(bar.TimeUTC.Truncate(time.Minute)) ||
			!marketminute.IsClosed(bar.TimeUTC, now) {
			history.Err = fmt.Errorf("invalid history bar at index %d", i)
			break
		}
		previous = bar.TimeUTC
		bar.Venue = job.Venue
	}
	return history, calls
}
