// Package ussrc is the US equity adapter of the chart read-through API (hk 8841,
// decision/2026-11-30/at-market-data-to-fillwire §7-§8).
//
// Series. Market is "us". One series is one venue and one session, so a regular
// minute never lands in a day-market series and the reverse:
//
//   - 1m on NASD, NYSE or AMEX: the regular session only (09:30 to the XNYS
//     close, early closes honoured), served by the source pool us_regular. The
//     premarket and aftermarket minutes the same exchange code can label are not
//     part of this series.
//   - 1m on NASD, NYSE or AMEX with session=pre or session=post: the premarket
//     (04:00 ET to the regular open) or the aftermarket (the regular close to
//     20:00 ET, 17:00 ET on an early-close day) minutes, each its own series
//     served by the pool us_pre or us_post (KIS only) and stored under the
//     listing venue with session_segment US_PRE or US_POST.
//   - 1m on BAQ, BAY or BAA (the KIS day-market codes): the calendar's listed
//     day-market windows only, served by the pool us_day and stored under the
//     table venue KIS_DAY.
//   - 1d on NASD, NYSE or AMEX: one bar per XNYS trading day, from the daily
//     source the daily writer uses (KIS overseas daily price).
//
// Any other venue, interval or market is refused by the registry and again by
// the Fetcher, so a series is never answered from another venue's rows.
//
// Minutes. A fill hands the missing span to sourcepool.Runner, which shards it
// across the sources the equivalence gate admits (KIS is the reference; any
// other source only with a passing report) in proportion to their remaining
// rate budget, and moves the rest of a failing or out-of-budget source's share
// to the others. fillwire alone owns the budget: this package never slows a
// request by time of day and never waits past the request's wait bound. When no
// admitted source has budget left, the items stay unserved, the bars stay
// not_collected and the fill reports rate_limited; nothing retries in a loop.
//
// Expected bars. The schedule lists only minutes inside the venue's session, so
// a minute outside it is never reported not_collected. The adapter does not
// claim a source omits minutes without trades (OmitsNoTrade is false): a final
// minute the source returned no bar for is not_collected, never synthesised.
//
// Writes. Only final bars reach the Writer (the service drops bars not final at
// the fetch start); a forming bar is answered and never written. How a bar is
// stored is chartstore's rule (writer contract, hk 8715).
package ussrc

import (
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"

	"github.com/mgh3326/fillwire/internal/chartapi"
	"github.com/mgh3326/fillwire/internal/marketminute"
	"github.com/mgh3326/fillwire/internal/sourcepool"
	"github.com/mgh3326/fillwire/internal/usminute"
)

const (
	// Market is the chart API market name.
	Market = "us"
	// MaxMinuteBars caps one 1m request (a day-market window plus a regular
	// session is under 1000; four sessions fit).
	MaxMinuteBars = 1440
	// MaxDayBars caps one 1d request.
	MaxDayBars = 1000
	// MinuteFinalAfterOpen is the writer contract's margin for equity
	// minutes: a minute is written once its start plus 60s plus 10s has
	// passed (the fetch start).
	MinuteFinalAfterOpen = 70 * time.Second
)

// ErrSeries marks a series this adapter does not serve (another market,
// venue or interval). The registry never routes one here; the Fetchers check
// again so a mis-wired route fails loudly instead of mixing venues.
var ErrSeries = errors.New("ussrc: series not served by this adapter")

var regularVenues = []string{"NASD", "NYSE", "AMEX"}

var dayVenues = []string{
	marketminute.VenueDayNASD, marketminute.VenueDayNYSE, marketminute.VenueDayAMEX,
}

func contains(list []string, value string) bool {
	for _, item := range list {
		if item == value {
			return true
		}
	}
	return false
}

// PoolOf returns the source pool that serves a 1m series: the regular pool
// for NASD, NYSE and AMEX without a session, the premarket or aftermarket pool
// for the same venues with session pre or post, and the day-market pool for
// the day venues (which take no session).
func PoolOf(venue, session string) (sourcepool.Pool, bool) {
	switch {
	case contains(regularVenues, venue):
		switch session {
		case "":
			return sourcepool.PoolUSRegular, true
		case chartapi.SessionPre:
			return sourcepool.PoolUSPre, true
		case chartapi.SessionPost:
			return sourcepool.PoolUSPost, true
		}
	case contains(dayVenues, venue) && session == "":
		return sourcepool.PoolUSDay, true
	}
	return "", false
}

var symbolPattern = regexp.MustCompile(`^[A-Z0-9][A-Z0-9.]{0,15}$`)

// Symbol canonicalises a US symbol to DB dot notation (BRK-B and BRK/B become
// BRK.B, the writer contract's spelling) and refuses anything that is not an
// upper-case ticker.
func Symbol(raw string) (string, error) {
	symbol := usminute.DBSymbol(strings.ToUpper(strings.TrimSpace(raw)))
	if !symbolPattern.MatchString(symbol) {
		return "", fmt.Errorf("symbol %q is not a US ticker", raw)
	}
	return symbol, nil
}

func checkSeries(s chartapi.Series, interval chartapi.Interval, venues []string) error {
	if s.Market != Market || s.Interval != interval || !contains(venues, s.Venue) {
		return fmt.Errorf("%w: %s", ErrSeries, s.Key())
	}
	return nil
}
