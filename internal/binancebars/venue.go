// Package binancebars builds closed Binance 1-minute bars for spot and USD-M
// futures and writes them to auto_trader's public.crypto_candles_1m (hk 7494).
//
// Bars come from the public kline_1m websockets only; REST gap recovery is
// the follow-up hk 7526. Spot and USD-M futures are separate venues end to
// end: separate websocket hosts, separate crypto_instruments rows (product
// "spot" vs "usdm_futures") and separate source labels. A bar never carries a
// symbol alone; its identity is (Venue, Symbol).
//
// The row contract mirrors auto_trader's BinanceCandleIngester
// (app/services/brokers/binance/ingest.py) and MinuteCandlesRepository
// .insert_rows (app/services/minute_candles/repository.py) at auto_trader
// origin/main e6f8cd27b: closed klines only, time = kline open, source_event_at
// = kline close time, vwap and taker-buy columns NULL, ingested_at left to the
// server default, and INSERT ... ON CONFLICT (instrument_id, time) DO NOTHING.
// The package reads crypto_instruments and never creates instrument rows.
package binancebars

import (
	"errors"
	"fmt"
	"net/url"
	"strings"
)

// Venue is one Binance market. Spot and USD-M futures never share a value.
type Venue string

const (
	Spot Venue = "spot"
	USDM Venue = "usdm_futures"
)

// Venues lists every supported venue in a fixed order.
var Venues = []Venue{Spot, USDM}

// ParseVenue accepts only the two supported venue names.
func ParseVenue(raw string) (Venue, error) {
	switch Venue(raw) {
	case Spot, USDM:
		return Venue(raw), nil
	}
	return "", fmt.Errorf("binancebars: unknown venue %q", raw)
}

// venueSpec is everything that differs between the venues. Keeping it in one
// table means a host, path or source can never be borrowed from the other
// venue by a missing branch.
type venueSpec struct {
	// product is crypto_instruments.product.
	product string
	wsHost  string
	wsBase  string
	// wsPath is the only stream path the venue's URL may use.
	wsPath string
	// wsPort is the only port the venue's stream URL may name ("" = default).
	wsPort string
	// wsSource is crypto_candles_1m.source, as the hk 7488 writer contract's
	// Binance table names it (the spot label is also the Python ingester's).
	wsSource string
}

var specs = map[Venue]venueSpec{
	Spot: {
		product:  "spot",
		wsHost:   "stream.binance.com",
		wsBase:   "wss://stream.binance.com:9443/stream",
		wsPath:   "/stream",
		wsPort:   "9443",
		wsSource: "binance_sdk_ws",
	},
	USDM: {
		product: "usdm_futures",
		wsHost:  "fstream.binance.com",
		// USD-M market streams (kline included) moved to /market; the
		// legacy /stream path still accepts the connection but sends no
		// kline frames (probed 2026-11-30).
		wsBase:   "wss://fstream.binance.com/market/stream",
		wsPath:   "/market/stream",
		wsSource: "binance_usdm_ws",
	},
}

func (v Venue) spec() venueSpec {
	s, ok := specs[v]
	if !ok {
		panic("binancebars: unknown venue " + string(v))
	}
	return s
}

// Product is the crypto_instruments.product value for the venue.
func (v Venue) Product() string { return v.spec().product }

// WSSource is the crypto_candles_1m.source label of the venue's rows.
func (v Venue) WSSource() string { return v.spec().wsSource }

// StreamURL is the combined kline_1m stream URL for symbols on this venue.
func (v Venue) StreamURL(symbols []string) string {
	streams := make([]string, len(symbols))
	for i, symbol := range symbols {
		streams[i] = strings.ToLower(symbol) + "@kline_1m"
	}
	return v.spec().wsBase + "?streams=" + strings.Join(streams, "/")
}

// ValidateStreamURL accepts only this venue's public market stream. It runs
// before every dial and performs no I/O, so a spot connection can never be
// pointed at the futures host or the other way round.
func (v Venue) ValidateStreamURL(raw string) error {
	s := v.spec()
	u, err := url.Parse(raw)
	if err != nil || u.Host == "" {
		return errors.New("binancebars: malformed stream URL")
	}
	if u.Scheme != "wss" || u.Hostname() != s.wsHost || u.Port() != s.wsPort {
		return fmt.Errorf("binancebars: %s stream must be wss://%s", v, s.wsHost)
	}
	if u.Path != s.wsPath || u.User != nil || u.Fragment != "" {
		return errors.New("binancebars: stream URL path, userinfo or fragment is not allowed")
	}
	return nil
}

// ValidSymbol reports whether s is an upper-case USDT symbol such as BTCUSDT.
func ValidSymbol(s string) bool {
	if len(s) < 5 || len(s) > 20 || !strings.HasSuffix(s, "USDT") {
		return false
	}
	for _, r := range s {
		if (r < 'A' || r > 'Z') && (r < '0' || r > '9') {
			return false
		}
	}
	return true
}

// DefaultSymbols is the fixed watch set: the P4 universe (auto_trader
// usdm_live_pilot/readiness.py UNIVERSE), which is also the brief's
// BTC/ETH/SOL/XRP USDT base set.
var DefaultSymbols = []string{"BTCUSDT", "ETHUSDT", "SOLUSDT", "XRPUSDT"}
