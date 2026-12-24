// Package chartapi is fillwire's chart read-through service (hk 7490,
// decision/2026-11-30/at-market-data-to-fillwire §7).
//
// A request names one series (market, venue, symbol, interval) and a time
// range. The service reads the database first, works out which expected bars
// are missing (the series' Schedule says which bars exist at all), fetches the
// missing ones from the series' upstream through a Fetcher, hands the final
// ones to a Writer, and answers every expected bar with a status:
//
//   - confirmed: a final bar, from the database or just fetched
//   - forming: the bar is not final yet (values when the upstream had them)
//   - no_trade: final, and the store or the upstream certified that the minute
//     or day had no trade (Upbit omits such bars)
//   - not_collected: final, but no data: the fetch failed, timed out, was
//     refused by the rate budget, or did not reach that far
//
// The package owns no network or database client: upstream adapters
// (chartapi/upbitsrc) and the store (internal/chartstore) plug in through the
// Fetcher, Store and Writer interfaces. Venues and sessions never mix: a series
// is one venue, and an adapter refuses a series it does not serve.
package chartapi

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"time"
)

// Interval is a bar width as the API names it.
type Interval string

const (
	Interval1m Interval = "1m"
	Interval1h Interval = "1h"
	Interval4h Interval = "4h"
	Interval1d Interval = "1d"
)

// Status is the closed set of per-bar answers.
type Status string

const (
	StatusConfirmed    Status = "confirmed"
	StatusForming      Status = "forming"
	StatusNoTrade      Status = "no_trade"
	StatusNotCollected Status = "not_collected"
	StatusIncomplete   Status = "incomplete"
)

// The values of the optional session request parameter (US 1m on NASD, NYSE
// and AMEX only). Omitting it is the regular session.
const (
	SessionRegular = "regular"
	SessionPre     = "pre"
	SessionPost    = "post"
)

// Series names one bar sequence. It is one venue and one interval: the
// service never merges venues or sessions into a series.
type Series struct {
	Market   string
	Venue    string
	Symbol   string
	Interval Interval
	// Session is SessionPre or SessionPost for an extended-hours US 1m series
	// and empty for every other series, the regular session included (its
	// identity is the one it had before the session parameter existed).
	Session string
}

// Key is the series identity used for coalescing and logs. An extended-hours
// series carries its session, so a pre and a post fill never coalesce.
func (s Series) Key() string {
	key := s.Market + "|" + s.Venue + "|" + s.Symbol + "|" + string(s.Interval)
	if s.Session != "" {
		key += "|" + s.Session
	}
	return key
}

// Bar is one OHLCV bar keyed by its open time. Prices and volumes are the
// exact decimal text the upstream sent (or the database returned), so nothing
// is rounded through a float. Value is "" when unknown.
type Bar struct {
	Time   time.Time
	Open   string
	High   string
	Low    string
	Close  string
	Volume string
	Value  string
	Source string
	// FirstReceivedAt is when the bar was first received: the stored
	// first-receipt column for a database row, the page receipt time for a
	// fetched one. Zero when the store has no value (older rows).
	FirstReceivedAt time.Time
	// Closed is false only for a stored row its writer marked as not closed.
	Closed bool
}

// Range is the half-open interval [From, Until) over bar open times.
type Range struct {
	From  time.Time
	Until time.Time
}

// Contains reports whether t is inside r.
func (r Range) Contains(t time.Time) bool {
	return !t.Before(r.From) && t.Before(r.Until)
}

// Empty reports whether r holds no instant.
func (r Range) Empty() bool { return !r.From.Before(r.Until) }

// Schedule says which bars a series expects and when each one is final. It is
// where sessions and calendars live: a slot outside a session is never
// expected, so it is never reported missing.
type Schedule interface {
	// Slots returns the expected bar open times in r, ascending. It returns
	// ok=false, and stops early, when r holds more than max slots.
	Slots(r Range, max int) (slots []time.Time, ok bool)
	// FinalAt is the earliest instant the bar opening at open may be written:
	// its close plus the writer contract's margin.
	FinalAt(open time.Time) time.Time
	// Next returns the first slot open time strictly after t's slot, so a
	// request range can be clipped to the bars that have started.
	Next(t time.Time) time.Time
}

// Fetched is an upstream answer for a range.
type Fetched struct {
	// Bars are the upstream bars inside the requested range, ascending. They
	// may include bars that are not final yet.
	Bars []Bar
	// Covered are the sub-ranges the upstream answered completely: a slot in
	// Covered with no bar had no trade (when the series omits no-trade bars).
	Covered []Range
	// AsOf is the instant the fetch started; a bar is final for this fetch
	// when its FinalAt is not after AsOf (the Python collectors' "now").
	AsOf time.Time
	// Unserved are sub-ranges, outside Covered, for which every source was
	// really asked and answered, and none could serve them. A budget refusal,
	// a timeout, a cancellation and an unknown cause are never Unserved. Each
	// range is the whole window that was asked: a narrower read may still be
	// served. Only the source-pool fetchers fill it.
	Unserved []Range
	// Withheld are sub-ranges, possibly inside Covered, that the upstream holds
	// back on purpose (a delayed feed): a slot there with no bar was not
	// answered, and nothing is remembered about it.
	Withheld []Range
}

// RateLimitError is implemented by an upstream error that may be the
// upstream's own rate-limit answer (HTTP 429, Upbit's 418 block); the fill
// then reports rate_limited, as for a local budget refusal.
type RateLimitError interface {
	error
	RateLimited() bool
}

// Fetcher reads bars from one upstream. Implementations pace themselves with
// the shared Budget and stop at the context deadline, returning what they read
// so far together with the error.
type Fetcher interface {
	// Source names the upstream, for responses and logs ("upbit").
	Source() string
	Fetch(ctx context.Context, s Series, r Range) (Fetched, error)
}

// StoredRead is what the store holds for a series and range.
type StoredRead struct {
	Bars []Bar
	// NoTrade are ranges a collector certified as walked completely: a slot
	// inside one with no stored bar had no trade.
	NoTrade []Range
}

// Store reads stored bars. It must not write.
type Store interface {
	Read(ctx context.Context, s Series, r Range) (StoredRead, error)
}

// WriteMode is the closed set of writer modes. The default is dry.
type WriteMode string

const (
	// WriteDry writes nothing.
	WriteDry WriteMode = "dry"
	// WriteShadow appends the rows it would insert to a JSONL file.
	WriteShadow WriteMode = "shadow"
	// WriteDB inserts into the market-data tables with ON CONFLICT DO NOTHING.
	WriteDB WriteMode = "write"
)

// ParseWriteMode accepts the three modes.
func ParseWriteMode(raw string) (WriteMode, error) {
	switch WriteMode(raw) {
	case WriteDry, WriteShadow, WriteDB:
		return WriteMode(raw), nil
	}
	return "", fmt.Errorf("write mode %q must be dry, shadow or write", raw)
}

// Writer records final bars under the writer contract: final bars only, never
// overwriting a stored bar, first receipt preserved. It reports how many bars
// it inserted (zero outside write mode).
type Writer interface {
	Mode() WriteMode
	Write(ctx context.Context, s Series, bars []Bar) (int, error)
}

// AttemptRecorder is an optional Writer extension. After each fill the
// service hands it the final slots the upstream answered for certain (a bar,
// or no trade in a covered range), so a shadow comparison knows which stored
// reference rows the shadow run could have seen: slots that were already
// stored, or that the fill did not reach, are not compared as gaps.
type AttemptRecorder interface {
	RecordAttempt(ctx context.Context, s Series, slots []time.Time) error
}

// Adapter serves one (market, venue, interval). It is the plug-in point for
// the per-market writers' fetchers (hk 7489, 7492-7495).
type Adapter struct {
	Market   string
	Venue    string
	Interval Interval
	// Session is SessionPre or SessionPost for an extended-hours adapter and
	// empty otherwise. It is part of the route.
	Session string
	// SessionParam marks a session-aware route whose Session is empty: the
	// regular session, which a request may also name with session=regular.
	// Every other route with an empty Session refuses an explicit session.
	SessionParam bool
	Schedule     Schedule
	Fetcher      Fetcher
	// Symbol validates and returns the canonical symbol; an error is a 400.
	Symbol func(string) (string, error)
	// OmitsNoTrade is true when the upstream sends no bar for a slot without
	// trades, so a covered slot with no bar is no_trade (Upbit).
	OmitsNoTrade bool
	// MaxBars caps the expected slots of one request.
	MaxBars int
}

// Registry maps a (market, venue, interval, session) to its adapter.
type Registry struct {
	adapters map[string]Adapter
}

// ErrUnsupported marks a series no adapter serves.
var ErrUnsupported = errors.New("chartapi: series not served")

func routeKey(market, venue string, interval Interval, session string) string {
	return market + "|" + venue + "|" + string(interval) + "|" + session
}

// NewRegistry validates and indexes the adapters.
func NewRegistry(adapters ...Adapter) (*Registry, error) {
	reg := &Registry{adapters: make(map[string]Adapter, len(adapters))}
	for _, a := range adapters {
		if a.Market == "" || a.Venue == "" || a.Interval == "" || a.Schedule == nil || a.Symbol == nil || a.MaxBars <= 0 {
			return nil, fmt.Errorf("chartapi: adapter %s/%s/%s is incomplete", a.Market, a.Venue, a.Interval)
		}
		if a.Session != "" && a.Session != SessionPre && a.Session != SessionPost {
			return nil, fmt.Errorf("chartapi: adapter %s/%s/%s has session %q", a.Market, a.Venue, a.Interval, a.Session)
		}
		if a.SessionParam && a.Session != "" {
			return nil, fmt.Errorf("chartapi: adapter %s/%s/%s: only the regular route takes SessionParam", a.Market, a.Venue, a.Interval)
		}
		keys := []string{routeKey(a.Market, a.Venue, a.Interval, a.Session)}
		if a.SessionParam {
			keys = append(keys, routeKey(a.Market, a.Venue, a.Interval, SessionRegular))
		}
		for _, key := range keys {
			if _, dup := reg.adapters[key]; dup {
				return nil, fmt.Errorf("chartapi: adapter %s registered twice", key)
			}
			reg.adapters[key] = a
		}
	}
	return reg, nil
}

// Lookup returns the adapter for a series route. session is the request's
// session parameter: empty (omitted), or one of the Session values.
func (r *Registry) Lookup(market, venue string, interval Interval, session string) (Adapter, error) {
	a, ok := r.adapters[routeKey(market, venue, interval, session)]
	if !ok {
		if session != "" {
			return Adapter{}, fmt.Errorf("%w: market=%q venue=%q interval=%q session=%q", ErrUnsupported, market, venue, interval, session)
		}
		return Adapter{}, fmt.Errorf("%w: market=%q venue=%q interval=%q", ErrUnsupported, market, venue, interval)
	}
	return a, nil
}

var decimalText = regexp.MustCompile(`^[0-9]+(\.[0-9]+)?([eE][-+]?[0-9]+)?$`)

// ValidDecimal reports whether s is a non-negative finite decimal literal,
// the only shape a price or volume may take on the wire.
func ValidDecimal(s string) bool { return decimalText.MatchString(s) }
