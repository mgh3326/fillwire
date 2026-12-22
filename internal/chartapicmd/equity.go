package chartapicmd

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"math"
	"os"
	"time"

	"github.com/mgh3326/fillwire/internal/chartapi"
	"github.com/mgh3326/fillwire/internal/chartapi/krsrc"
	"github.com/mgh3326/fillwire/internal/chartapi/ussrc"
	"github.com/mgh3326/fillwire/internal/charttokens"
	"github.com/mgh3326/fillwire/internal/dailycandle"
	"github.com/mgh3326/fillwire/internal/kismockread"
	"github.com/mgh3326/fillwire/internal/marketminute"
	"github.com/mgh3326/fillwire/internal/minutebackfill"
	"github.com/mgh3326/fillwire/internal/ratebudget"
	"github.com/mgh3326/fillwire/internal/sourcepool"
	"github.com/mgh3326/fillwire/internal/sourcepool/alpacachart"
	"github.com/mgh3326/fillwire/internal/sourcepool/kbchart"
	"github.com/mgh3326/fillwire/internal/sourcepool/kissource"
	"github.com/mgh3326/fillwire/internal/sourcepool/kiwoomchart"
	"github.com/mgh3326/fillwire/internal/sourcepool/nhchart"
	"github.com/mgh3326/fillwire/internal/sourcepool/tosschart"
)

const (
	pilotKey           = "kis:p2:active"
	pilotInterval      = 1100 * time.Millisecond
	pilotLookupTimeout = 250 * time.Millisecond
)

type equityOptions struct {
	kr, us, nhLive         bool
	calendarPath           string
	kisRate                float64
	kisBurst               int
	gatePath, nhTimeField  string
	nhUSTimeField, kbClass string
}

func (o *equityOptions) flags(fs *flag.FlagSet) {
	fs.BoolVar(&o.kr, "enable-kr", false, "enable KR equity charts")
	fs.BoolVar(&o.us, "enable-us", false, "enable US equity charts")
	fs.StringVar(&o.calendarPath, "equity-calendar", "", "marketminute session calendar JSON for equity charts")
	fs.Float64Var(&o.kisRate, "kis-rate", 2, "KIS quotation requests per second shared by KR and US")
	fs.IntVar(&o.kisBurst, "kis-burst", 2, "shared KIS bucket capacity")
	fs.StringVar(&o.gatePath, "equity-gate", "", "JSON array of passed sourcepool gate entries")
	fs.BoolVar(&o.nhLive, "nh-live", false, "use the NH live data host (default: mock host)")
	fs.StringVar(&o.nhTimeField, "nh-minute-time-field", "", "observed NH KR minute response time field")
	fs.StringVar(&o.nhUSTimeField, "nh-us-minute-time-field", "", "observed NH US minute response time field")
	fs.StringVar(&o.kbClass, "kb-class", "", "KB KRX market class (kospi or kosdaq)")
}

func (o equityOptions) adapters(getenv func(string) string, now func() time.Time, fillTimeout time.Duration) ([]chartapi.Adapter, *marketminute.Calendar, error) {
	if !o.kr && !o.us {
		return nil, nil, nil
	}
	raw, err := os.ReadFile(o.calendarPath)
	if err != nil {
		return nil, nil, errors.New("equity charts need a readable -equity-calendar")
	}
	calendar, err := marketminute.LoadCalendar(raw)
	if err != nil {
		return nil, nil, err
	}
	redis, err := charttokens.RedisFromEnv(getenv)
	if err != nil {
		return nil, nil, err
	}
	if redis == nil {
		return nil, nil, errors.New("equity charts need BACKFILL_TOKEN_REDIS_URL")
	}
	token, err := charttokens.Open(sourcepool.SourceKIS, redis, now, getenv)
	if err != nil {
		return nil, nil, err
	}
	appKey, appSecret := getenv("KIS_APP_KEY"), getenv("KIS_APP_SECRET")
	if appKey == "" || appSecret == "" {
		return nil, nil, errors.New("KIS_APP_KEY and KIS_APP_SECRET are required")
	}
	budget, err := newKISBudget(redis, now, o.kisRate, o.kisBurst)
	if err != nil {
		return nil, nil, err
	}
	minutes := &marketminute.Client{Token: token.Token, AppKey: appKey, AppSecret: appSecret, Admit: budget.admit, Now: now}
	tokenKey := getenv("KIS_TOKEN_CACHE_KEY")
	if tokenKey == "" {
		tokenKey = "kis:access_token"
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
	entries, candidates, err := o.candidates(calendar, redis, now, getenv)
	if err != nil {
		return nil, nil, err
	}
	kis := equityKIS{
		Source:  &kissource.Source{Reader: minutes, Calendar: calendar, Clock: now},
		minutes: minutes, admit: budget.admitKR,
	}
	adapters, err := o.equityAdapters(calendar, kis, daily, now, entries, candidates, fillTimeout)
	return adapters, calendar, err
}

type equityKIS struct {
	*kissource.Source
	minutes *marketminute.Client
	admit   func(context.Context) error
}

func (s equityKIS) Fetch(ctx context.Context, item sourcepool.Item) sourcepool.Result {
	ctx, cancel := sourcepool.RequestContext(ctx)
	defer cancel()
	if item.Pool.Market() == "kr" {
		return minutebackfill.ReadKISWindow(ctx, s.minutes, s.Calendar, item, s.Clock, s.admit)
	}
	clock := s.Clock
	if clock == nil {
		clock = time.Now
	}
	latestClosed := clock().Add(-70 * time.Second).Truncate(time.Minute)
	if useLiveKIS(item.To, latestClosed) {
		result := s.Source.Fetch(ctx, item)
		result.Partial = result.Incomplete && len(result.Bars) > 0
		return result
	}
	return minutebackfill.ReadKISOverseasWindow(ctx, s.minutes, s.Calendar, item, s.Clock, s.admit)
}

func useLiveKIS(to, latestClosed time.Time) bool {
	return to.Add(-time.Minute).After(latestClosed)
}

type equityDailyReader interface {
	krsrc.DailyReader
	ussrc.DailyReader
}

func (o equityOptions) equityAdapters(calendar *marketminute.Calendar, kis sourcepool.Source, daily equityDailyReader, now func() time.Time, entries []sourcepool.GateEntry, candidates []sourcepool.Source, fillTimeout time.Duration) ([]chartapi.Adapter, error) {
	sources := append([]sourcepool.Source{kis}, candidates...)
	gate, err := sourcepool.NewGate(entries, sources, nil)
	if err != nil {
		return nil, err
	}
	limiter, err := sourcepool.NewLimiter(sources, ratebudget.Config{ResearchShare: 1})
	if err != nil {
		return nil, err
	}
	runner := sourcepool.Runner{Sources: sources, Gate: gate, Limiter: limiter, MaxWait: fillTimeout, SlowAfter: fillTimeout}
	var adapters []chartapi.Adapter
	if o.kr {
		kr := &krsrc.Client{Calendar: calendar, Minutes: krsrc.PoolRunner{Runner: &runner, ReportRateLimit: true}, Daily: daily, Now: now}
		adapters = append(adapters, kr.Adapters()...)
	}
	if o.us {
		adapters = append(adapters, ussrc.MinuteAdapters(&ussrc.Minutes{Calendar: calendar, Runner: runner, Now: now})...)
		adapters = append(adapters, ussrc.DailyAdapters(&ussrc.Daily{Calendar: calendar, Reader: daily, Now: now})...)
	}
	return adapters, nil
}

// candidates opens only sources explicitly selected with passed evidence. The
// gate still verifies each report against the source, host and pool.
func (o equityOptions) candidates(calendar *marketminute.Calendar, redis *kismockread.RedisGETClient, now func() time.Time, getenv func(string) string) ([]sourcepool.GateEntry, []sourcepool.Source, error) {
	if o.gatePath == "" {
		return nil, nil, nil
	}
	raw, err := os.ReadFile(o.gatePath)
	if err != nil {
		return nil, nil, errors.New("cannot read -equity-gate")
	}
	var entries []sourcepool.GateEntry
	if err := json.Unmarshal(raw, &entries); err != nil || entries == nil {
		return nil, nil, errors.New("-equity-gate needs a JSON array of passed gate entries")
	}
	nhKR, nhUS := false, false
	for _, entry := range entries {
		if entry.State != sourcepool.GatePassed || !(entry.Pool.Market() == "kr" && o.kr || entry.Pool.Market() == "us" && o.us) {
			return nil, nil, errors.New("-equity-gate needs passed entries for enabled markets")
		}
		if entry.Source == sourcepool.SourceNH {
			nhKR = nhKR || entry.Pool.Market() == "kr"
			nhUS = nhUS || entry.Pool.Market() == "us"
		}
	}
	if nhKR && o.nhTimeField == "" {
		return nil, nil, errors.New("NH KR requires -nh-minute-time-field from an observed minute response")
	}
	if nhUS && o.nhUSTimeField == "" {
		if !nhKR && o.nhTimeField != "" {
			// A US-only service can use the single-market flag for the US field.
			o.nhUSTimeField = o.nhTimeField
		} else {
			return nil, nil, errors.New("NH US requires -nh-us-minute-time-field from an observed minute response")
		}
	}
	var sources []sourcepool.Source
	opened := make(map[string]bool)
	for _, entry := range entries {
		if opened[entry.Source] {
			continue
		}
		source, err := o.candidate(entry.Source, calendar, redis, now, getenv)
		if err != nil {
			return nil, nil, err
		}
		sources = append(sources, source)
		opened[entry.Source] = true
	}
	return entries, sources, nil
}

func (o equityOptions) candidate(name string, calendar *marketminute.Calendar, redis *kismockread.RedisGETClient, now func() time.Time, getenv func(string) string) (sourcepool.Source, error) {
	if name == sourcepool.SourceAlpaca {
		// Comparison-only: the chart API never reads or writes Alpaca bars.
		return nil, alpacachart.ErrComparisonOnly
	}
	switch name {
	case sourcepool.SourceKiwoom, sourcepool.SourceNH, sourcepool.SourceKB, sourcepool.SourceToss:
	default:
		return nil, fmt.Errorf("unsupported -equity-gate source %q", name)
	}
	if name == sourcepool.SourceKB {
		if err := kbchart.ValidateHeaders(getenv("KB_CHART_IP_ADDR"), getenv("KB_CHART_MAC_ADDR")); err != nil {
			return nil, err
		}
	}
	token, err := charttokens.Open(name, redis, now, getenv)
	if err != nil {
		return nil, err
	}
	switch name {
	case sourcepool.SourceKiwoom:
		return &kiwoomchart.Source{Enabled: true, Tokens: token, Calendar: calendar, Clock: now, MaxPages: 10}, nil
	case sourcepool.SourceNH:
		return &nhchart.Source{Enabled: true, Live: o.nhLive, Tokens: token, Calendar: calendar, Clock: now,
			MinuteTimeField: o.nhTimeField, USMinuteTimeField: o.nhUSTimeField, Count: 1000}, nil
	case sourcepool.SourceKB:
		if o.kbClass != "kospi" && o.kbClass != "kosdaq" {
			return nil, errors.New("KB requires -kb-class kospi or kosdaq")
		}
		return kbSource{
			Source: &kbchart.Source{Enabled: true, Tokens: token, Calendar: calendar, Clock: now, Count: 1000,
				IPAddr: getenv("KB_CHART_IP_ADDR"), MACAddr: getenv("KB_CHART_MAC_ADDR")},
			class: o.kbClass,
		}, nil
	default: // Toss
		return &tosschart.Source{Enabled: true, Token: token.Token, Calendar: calendar, Clock: now, MaxPages: 12}, nil
	}
}

type kbSource struct {
	*kbchart.Source
	class string
}

func (s kbSource) Fetch(ctx context.Context, item sourcepool.Item) sourcepool.Result {
	item.Class = s.class
	return s.Source.Fetch(ctx, item)
}

var kisRequestKey = ratebudget.Key{Provider: "kis", AccountRef: "live", Endpoint: "KIS|/uapi"}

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
			Name: kisRequestKey.Provider, AccountRef: kisRequestKey.AccountRef, Limit: limit,
			Endpoints: []ratebudget.Endpoint{
				{Name: kisRequestKey.Endpoint, Limit: limit},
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
	key := kisRequestKey
	key.Endpoint = "KIS|" + path
	return key
}

func (b *kisBudget) observeDaily(path string, outcome ratebudget.Outcome) {
	b.limiter.Observe(kisDailyKey(path), outcome)
}

func (b *kisBudget) admitDaily(ctx context.Context, path string) error {
	return b.admitRequest(ctx, kisDailyKey(path))
}

func (b *kisBudget) admit(ctx context.Context) error {
	ctx, cancel := sourcepool.RequestContext(ctx)
	defer cancel()
	err := b.admitRequest(ctx, kisRequestKey)
	var refusal *ratebudget.Refusal
	if errors.As(err, &refusal) {
		return sourcepool.ErrBudgetWait
	}
	return err
}

func (b *kisBudget) admitRequest(ctx context.Context, key ratebudget.Key) error {
	// Serialize the Redis observation and admission across all KIS reads.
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
	if err := b.limiter.Acquire(key); err != nil {
		return err
	}
	b.last = now
	return nil
}

// admitKR applies one deadline to the first slot and all continuations.
// A deadline alone is a timeout. Only a recorded refusal becomes budget_wait.
func (b *kisBudget) admitKR(ctx context.Context) error {
	var refused bool
	for {
		err := b.admitRequest(ctx, kisRequestKey)
		var refusal *ratebudget.Refusal
		if !errors.As(err, &refusal) {
			if refused && errors.Is(err, context.DeadlineExceeded) {
				return sourcepool.ErrBudgetWait
			}
			return err
		}
		refused = true
		wait := max(refusal.RetryAfter, time.Millisecond)
		if deadline, ok := ctx.Deadline(); ok && time.Until(deadline) <= wait {
			return sourcepool.ErrBudgetWait
		}
		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			if errors.Is(ctx.Err(), context.DeadlineExceeded) {
				return sourcepool.ErrBudgetWait
			}
			return ctx.Err()
		case <-timer.C:
		}
	}
}
