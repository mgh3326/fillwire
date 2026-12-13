// Package kissource is the KIS reference source of the source pool. It reads
// through the existing marketminute reader (FHKST03010200 domestic,
// HHDFS76950200 overseas and the day-market codes) and applies
// marketminute.BarsFromFrame unchanged, so its rows are the shadow poller's
// rows: the bar START label, KIS's accumulated-value rule and the "KIS"
// source label.
package kissource

import (
	"context"
	"errors"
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

// HostReporter is a Reader that knows the KIS host it sends to. A
// *marketminute.Client is read directly; any other Reader must implement
// this to count as live.
type HostReporter interface {
	KISHost() string
}

// ErrNotLive reports a KIS reader that is not pinned to the live host.
var ErrNotLive = errors.New("kissource: the KIS reader is not pinned to the live host")

// Host implements sourcepool.Source from the reader's effective destination:
// live only when it is marketminute.DefaultHost. A paper-host reader, a
// loopback test host, or a reader that cannot say where it sends is mock,
// so the gate neither admits it nor accepts it as the reference.
func (s *Source) Host() sourcepool.Host {
	host := ""
	switch reader := s.Reader.(type) {
	case *marketminute.Client:
		host = reader.Host
		if host == "" {
			host = marketminute.DefaultHost
		}
	case HostReporter:
		host = reader.KISHost()
	}
	if host == marketminute.DefaultHost {
		return sourcepool.HostLive
	}
	return sourcepool.HostMock
}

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

// incomplete reports a KIS read that cannot establish it covered the item.
// The reader only ever fetches the latest trailing page, so coverage is
// proven one of two ways: the page reaches back to From, or the page is
// short (KIS had nothing older) and the window lies in the session the page
// was read in. The domestic TR reads today only, so a KR window from an
// earlier day is never covered. Every other case, a historical window in
// particular, is incomplete and goes to another source.
func incomplete(item sourcepool.Item, rows []marketminute.FrameRow, observedBefore time.Time) bool {
	market := item.Pool.Market()
	sameSession := marketminute.SessionDate(market, item.From).Equal(marketminute.SessionDate(market, observedBefore))
	if market == "kr" && !sameSession {
		return true
	}
	page := overseasPage
	if market == "kr" {
		page = domesticPage
	}
	local := kst.Zone
	if market == "us" && item.Pool != sourcepool.PoolUSDay {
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
	if !oldest.IsZero() && !oldest.After(item.From) {
		return false
	}
	return !(len(rows) < page && sameSession)
}

// Fetch implements sourcepool.Source. KIS returns its trailing page (today
// only for domestic); bars outside the item's window are dropped, and a page
// that does not reach the window start is marked Incomplete.
func (s *Source) Fetch(ctx context.Context, item sourcepool.Item) sourcepool.Result {
	if s.Reader == nil || s.Calendar == nil {
		return sourcepool.Result{Err: fmt.Errorf("%w: KIS source needs a reader and a calendar", sourcepool.ErrConfig), Local: true}
	}
	if s.Host() != sourcepool.HostLive {
		return sourcepool.Result{Err: ErrNotLive, Local: true}
	}
	clock := s.Clock
	if clock == nil {
		clock = time.Now
	}
	observedBefore := clock()
	response := s.Reader.Fetch(ctx, marketminute.Target{Market: item.Pool.Market(), Symbol: item.Symbol, Venue: item.Venue})
	result := sourcepool.Result{StatusCode: response.StatusCode, RetryAfter: response.RetryAfter, RateLimited: response.RateLimited, Err: response.Err}
	if response.Err != nil {
		if errors.Is(response.Err, sourcepool.ErrBudgetWait) {
			result.Local = true
		}
		switch marketminute.ErrorClass(response.Err) {
		case "token_unavailable", "credential_host":
			result.Local = true
		}
		return result
	}
	// The page is in hand now: its receipt is the first-receipt evidence of
	// every bar it carried (writer contract: retrieved_at records first
	// receipt). observedBefore, read before the request, only closes bars.
	receivedAt := clock()
	result.Incomplete = incomplete(item, response.Rows, observedBefore)
	frame := marketminute.BarsFromFrame(response.Rows, item.Pool.Market(), item.Symbol, item.Venue, observedBefore, s.Calendar)
	for _, bar := range frame.Bars {
		if bar.TimeUTC.Before(item.From) || !bar.TimeUTC.Before(item.To) {
			continue
		}
		bar.ReceivedAt = receivedAt
		result.Bars = append(result.Bars, bar)
	}
	return result
}
