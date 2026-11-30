// Package kissource is the KIS reference source of the source pool. It reads
// through the existing marketminute reader (FHKST03010200 domestic,
// HHDFS76950200 overseas and the day-market codes) and applies
// marketminute.BarsFromFrame unchanged, so its rows are the shadow poller's
// rows: the bar START label, KIS's accumulated-value rule and the "KIS"
// source label.
package kissource

import (
	"context"
	"fmt"
	"time"

	"github.com/mgh3326/fillwire/internal/kst"
	"github.com/mgh3326/fillwire/internal/marketminute"
	"github.com/mgh3326/fillwire/internal/ratebudget"
	"github.com/mgh3326/fillwire/internal/sourcepool"
)

// Default budget: the KIS real limit market-tap also uses (20 requests per
// second per account), before ratebudget's research share.
var (
	DefaultLimit         = ratebudget.Limit{Rate: 20, Burst: 20}
	DefaultEndpointLimit = ratebudget.Limit{Rate: 20, Burst: 20}
)

// Source is the KIS reference.
type Source struct {
	Reader   marketminute.Reader
	Calendar *marketminute.Calendar
	Clock    func() time.Time
	// Provider and AccountRef are the ratebudget identity; empty takes
	// "kis" and "live".
	Provider      string
	AccountRef    string
	Limit         ratebudget.Limit
	EndpointLimit ratebudget.Limit
}

var _ sourcepool.Source = (*Source)(nil)

// Name implements sourcepool.Source.
func (s *Source) Name() string { return sourcepool.SourceKIS }

// Host implements sourcepool.Source. The reference reads the live host only:
// a paper-host KIS reader must not judge other sources or serve a pool.
func (s *Source) Host() sourcepool.Host { return sourcepool.HostLive }

// Pools implements sourcepool.Source: KIS serves every pool.
func (s *Source) Pools() []sourcepool.Pool { return sourcepool.Pools() }

func (s *Source) provider() string {
	if s.Provider == "" {
		return "kis"
	}
	return s.Provider
}

func (s *Source) accountRef() string {
	if s.AccountRef == "" {
		return "live"
	}
	return s.AccountRef
}

// Budget implements sourcepool.Source. The day-market endpoint is isolated so
// a failing day source never blocks the regular reads.
func (s *Source) Budget() ratebudget.Provider {
	limit, endpoint := s.Limit, s.EndpointLimit
	if limit == (ratebudget.Limit{}) {
		limit = DefaultLimit
	}
	if endpoint == (ratebudget.Limit{}) {
		endpoint = DefaultEndpointLimit
	}
	domestic, _ := marketminute.Endpoint("KRX")
	overseas, _ := marketminute.Endpoint("NASD")
	return ratebudget.Provider{
		Name: s.provider(), AccountRef: s.accountRef(), Limit: limit,
		Endpoints: []ratebudget.Endpoint{
			{Name: domestic, Limit: endpoint},
			{Name: overseas, Limit: endpoint},
			{Name: marketminute.DayMarketEndpoint, Limit: endpoint, Isolated: true},
		},
	}
}

// Key implements sourcepool.Source.
func (s *Source) Key(item sourcepool.Item) (ratebudget.Key, error) {
	endpoint, err := marketminute.Endpoint(item.Venue)
	if err != nil {
		return ratebudget.Key{}, err
	}
	return ratebudget.Key{Provider: s.provider(), AccountRef: s.accountRef(), Endpoint: endpoint}, nil
}

// KIS page sizes: the domestic minute TR answers at most 30 rows, the
// overseas one the NREC=120 the reader asks for.
const (
	domesticPage = 30
	overseasPage = 120
)

// incomplete reports a KIS read that cannot cover the item: the domestic TR
// reads today only, and a full trailing page whose oldest row starts after
// From was cut short.
func incomplete(item sourcepool.Item, rows []marketminute.FrameRow, observedBefore time.Time) bool {
	page := overseasPage
	if item.Pool.Market() == "kr" {
		page = domesticPage
		today := observedBefore.In(kst.Zone)
		if item.From.Before(time.Date(today.Year(), today.Month(), today.Day(), 0, 0, 0, 0, kst.Zone)) {
			return true
		}
	}
	if len(rows) < page {
		return false
	}
	local := kst.Zone
	if item.Pool.Market() == "us" && item.Pool != sourcepool.PoolUSDay {
		local = marketminute.Eastern
	}
	var oldest time.Time
	for _, row := range rows {
		if len(row.DateTime) < 16 {
			continue
		}
		start, err := time.ParseInLocation("2006-01-02 15:04", row.DateTime[:16], local)
		if err == nil && (oldest.IsZero() || start.Before(oldest)) {
			oldest = start
		}
	}
	return !oldest.IsZero() && oldest.After(item.From)
}

// Fetch implements sourcepool.Source. KIS returns its trailing page (today
// only for domestic); bars outside the item's window are dropped, and a page
// that does not reach the window start is marked Incomplete.
func (s *Source) Fetch(ctx context.Context, item sourcepool.Item) sourcepool.Result {
	if s.Reader == nil || s.Calendar == nil {
		return sourcepool.Result{Err: fmt.Errorf("%w: KIS source needs a reader and a calendar", sourcepool.ErrConfig), Local: true}
	}
	clock := s.Clock
	if clock == nil {
		clock = time.Now
	}
	observedBefore := clock()
	response := s.Reader.Fetch(ctx, marketminute.Target{Market: item.Pool.Market(), Symbol: item.Symbol, Venue: item.Venue})
	result := sourcepool.Result{StatusCode: response.StatusCode, RetryAfter: response.RetryAfter, RateLimited: response.RateLimited, Err: response.Err}
	if response.Err != nil {
		switch marketminute.ErrorClass(response.Err) {
		case "token_unavailable", "credential_host":
			result.Local = true
		}
		return result
	}
	result.Incomplete = incomplete(item, response.Rows, observedBefore)
	frame := marketminute.BarsFromFrame(response.Rows, item.Pool.Market(), item.Symbol, item.Venue, observedBefore, s.Calendar)
	for _, bar := range frame.Bars {
		if bar.TimeUTC.Before(item.From) || !bar.TimeUTC.Before(item.To) {
			continue
		}
		result.Bars = append(result.Bars, bar)
	}
	return result
}
