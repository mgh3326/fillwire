package chartapicmd

import (
	"context"
	"errors"
	"flag"
	"math"
	"os"
	"time"

	"github.com/mgh3326/fillwire/internal/chartapi"
	"github.com/mgh3326/fillwire/internal/chartapi/krsrc"
	"github.com/mgh3326/fillwire/internal/chartapi/ussrc"
	"github.com/mgh3326/fillwire/internal/dailycandle"
	"github.com/mgh3326/fillwire/internal/kismockread"
	"github.com/mgh3326/fillwire/internal/marketminute"
	"github.com/mgh3326/fillwire/internal/netpolicy"
	"github.com/mgh3326/fillwire/internal/ratebudget"
)

const (
	pilotKey           = "kis:p2:active"
	pilotInterval      = 1100 * time.Millisecond
	pilotLookupTimeout = 250 * time.Millisecond
)

type equityOptions struct {
	kr, us       bool
	calendarPath string
	kisRate      float64
	kisBurst     int
}

func (o *equityOptions) flags(fs *flag.FlagSet) {
	fs.BoolVar(&o.kr, "enable-kr", false, "enable KR equity daily charts")
	fs.BoolVar(&o.us, "enable-us", false, "enable US equity daily charts")
	fs.StringVar(&o.calendarPath, "equity-calendar", "", "marketminute session calendar JSON for equity charts")
	fs.Float64Var(&o.kisRate, "kis-rate", 2, "KIS quotation requests per second shared by KR and US")
	fs.IntVar(&o.kisBurst, "kis-burst", 2, "shared KIS bucket capacity")
}

func (o equityOptions) adapters(getenv func(string) string, now func() time.Time) ([]chartapi.Adapter, error) {
	if !o.kr && !o.us {
		return nil, nil
	}
	raw, err := os.ReadFile(o.calendarPath)
	if err != nil {
		return nil, errors.New("equity charts need a readable -equity-calendar")
	}
	calendar, err := marketminute.LoadCalendar(raw)
	if err != nil {
		return nil, err
	}
	redisURL := getenv("BACKFILL_TOKEN_REDIS_URL")
	if redisURL == "" {
		return nil, errors.New("equity charts need BACKFILL_TOKEN_REDIS_URL")
	}
	if err := netpolicy.ValidateRedisURL(redisURL); err != nil {
		return nil, errors.New("invalid BACKFILL_TOKEN_REDIS_URL")
	}
	redis, redisErr := kismockread.NewRedisGETClient(redisURL)
	if redisErr != nil {
		return nil, errors.New("invalid BACKFILL_TOKEN_REDIS_URL")
	}
	tokenKey := getenv("KIS_TOKEN_CACHE_KEY")
	if tokenKey == "" {
		tokenKey = "kis:access_token"
	}
	appKey, appSecret := getenv("KIS_APP_KEY"), getenv("KIS_APP_SECRET")
	if appKey == "" || appSecret == "" {
		return nil, errors.New("KIS_APP_KEY and KIS_APP_SECRET are required")
	}
	budget, err := newKISBudget(redis, now, o.kisRate, o.kisBurst)
	if err != nil {
		return nil, err
	}
	daily := &dailycandle.KISClient{
		Token: func(ctx context.Context) (string, error) {
			token, tokenErr := kismockread.LoadCachedToken(ctx, redis, tokenKey, time.Now())
			if tokenErr != nil {
				return "", tokenErr
			}
			return token, nil
		},
		AppKey: appKey, AppSecret: appSecret,
		Admit: budget.admitDaily, Observe: budget.observeDaily,
	}
	var adapters []chartapi.Adapter
	if o.kr {
		kr := &krsrc.Client{Calendar: calendar, Daily: daily, Now: now}
		for _, adapter := range kr.Adapters() {
			if adapter.Interval == chartapi.Interval1d {
				adapters = append(adapters, adapter)
			}
		}
	}
	if o.us {
		adapters = append(adapters, ussrc.DailyAdapters(&ussrc.Daily{Calendar: calendar, Reader: daily, Now: now})...)
	}
	return adapters, nil
}

type budgetClock func() time.Time

func (c budgetClock) Now() time.Time { return c() }

type kisBudget struct {
	redis     kismockread.RedisGetter
	now       func() time.Time
	limiter   *ratebudget.Limiter
	admission chan struct{}
	last      time.Time
}

func newKISBudget(redis kismockread.RedisGetter, now func() time.Time, rate float64, burst int) (*kisBudget, error) {
	if math.IsInf(rate, 0) {
		return nil, errors.New("-kis-rate must be finite")
	}
	limit := ratebudget.Limit{Rate: rate, Burst: burst}
	limiter, err := ratebudget.New(ratebudget.Config{
		Clock: budgetClock(now), ResearchShare: 1,
		Providers: []ratebudget.Provider{{
			Name: "kis", AccountRef: "live", Limit: limit,
			Endpoints: []ratebudget.Endpoint{
				{Name: kisDailyKey(dailycandle.KISDomesticDailyPath).Endpoint, Limit: limit, Isolated: true},
				{Name: kisDailyKey(dailycandle.KISOverseasDailyPath).Endpoint, Limit: limit, Isolated: true},
			},
		}},
	})
	if err != nil {
		return nil, err
	}
	return &kisBudget{redis: redis, now: now, limiter: limiter, admission: make(chan struct{}, 1)}, nil
}

func kisDailyKey(path string) ratebudget.Key {
	return ratebudget.Key{Provider: "kis", AccountRef: "live", Endpoint: "KIS|" + path}
}

func (b *kisBudget) observeDaily(path string, outcome ratebudget.Outcome) {
	b.limiter.Observe(kisDailyKey(path), outcome)
}

func (b *kisBudget) admitDaily(ctx context.Context, path string) error {
	// Serialize the observation with admission, so an older absent result
	// cannot pass after a newer active result has already admitted a request.
	select {
	case b.admission <- struct{}{}:
		defer func() { <-b.admission }()
	case <-ctx.Done():
		return ctx.Err()
	}
	lookupCtx, cancel := context.WithTimeout(ctx, pilotLookupTimeout)
	_, active, err := b.redis.Get(lookupCtx, pilotKey)
	cancel()
	if ctx.Err() != nil {
		return ctx.Err()
	}
	now := b.now()
	if (active || err != nil) && !b.last.IsZero() && now.Sub(b.last) < pilotInterval {
		return &ratebudget.Refusal{Code: ratebudget.CodeRateLimited, RetryAfter: pilotInterval - now.Sub(b.last)}
	}
	if err := b.limiter.Acquire(kisDailyKey(path)); err != nil {
		return err
	}
	b.last = now
	return nil
}
