package krcandles

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"strings"
	"time"

	"github.com/mgh3326/fillwire/internal/kst"
	"github.com/mgh3326/fillwire/internal/marketminute"
)

// Table is the only table bars are inserted into, the operational minute store
// (auto_trader hk 8715). Revisions go to RevisionTable (auto_trader hk 8716).
const (
	Table         = "public.kr_candles_1m"
	RevisionTable = "public.kr_auction_minute_revisions"
)

// Venues and their KIS market codes (auto_trader KR_VENUE_MARKET_CODE).
const (
	VenueKRX = "KRX" // KIS market J
	VenueNTX = "NTX" // KIS market NX, nxt_eligible symbols only
)

// SourceKIS is the source label of every row this writer inserts: both the
// REST minute chart and the websocket trade feed are KIS data. The table's
// source CHECK admits KIWOOM, KIS, TOSS and UNKNOWN only.
const SourceKIS = "KIS"

// Batch id prefixes. They must not contain "backfill" and must not start with
// "promote-": the auction revision rule skips first receipts whose batch_id
// matches either, and these rows are live first receipts. They also differ
// from auto_trader's "session-minutes-" prefix so the compare tool can tell the
// two writers' rows apart.
const (
	BatchPrefixREST = "fillwire-minutes"
	BatchPrefixWS   = "fillwire-ws"
)

// NewBatchID mirrors auto_trader new_batch_id: <prefix>-kr-<UTC
// %Y%m%dT%H%M%SZ>-<8 hex>.
func NewBatchID(prefix string, now time.Time) string {
	var raw [4]byte
	if _, err := rand.Read(raw[:]); err != nil {
		// crypto/rand does not fail on supported platforms; a fixed suffix
		// keeps the id well-formed if it ever does.
		copy(raw[:], []byte{0, 0, 0, 0})
	}
	return prefix + "-kr-" + now.UTC().Format("20060102T150405Z") + "-" + hex.EncodeToString(raw[:])
}

// Row is one public.kr_candles_1m row: a closed bar plus its first-receipt
// time and batch.
type Row struct {
	Bar         marketminute.Bar
	RetrievedAt time.Time
	BatchID     string
}

// rowJSON is the shadow line. Keys follow the INSERT's column order and values,
// so a shadow file reads as the rows write mode would insert. The bar start key
// stays time_utc (the table column is time): it is the compare tool's format.
type rowJSON struct {
	TimeUTC        string  `json:"time_utc"`
	SessionDateKST string  `json:"session_date_kst"`
	Symbol         string  `json:"symbol"`
	Venue          string  `json:"venue"`
	SessionSegment string  `json:"session_segment"`
	Source         string  `json:"source"`
	Open           string  `json:"open"`
	High           string  `json:"high"`
	Low            string  `json:"low"`
	Close          string  `json:"close"`
	Volume         string  `json:"volume"`
	Value          *string `json:"value"`
	RetrievedAt    string  `json:"retrieved_at"`
	BatchID        string  `json:"batch_id"`
}

// MarshalJSON encodes the shadow line.
func (r Row) MarshalJSON() ([]byte, error) {
	return json.Marshal(rowJSON{
		TimeUTC:        r.Bar.TimeUTC.UTC().Format("2006-01-02T15:04:05Z"),
		SessionDateKST: r.Bar.SessionDate.Format("2006-01-02"),
		Symbol:         r.Bar.Symbol,
		Venue:          r.Bar.Venue,
		SessionSegment: r.Bar.SessionSegment,
		Source:         r.Bar.Source,
		Open:           r.Bar.Open,
		High:           r.Bar.High,
		Low:            r.Bar.Low,
		Close:          r.Bar.Close,
		Volume:         r.Bar.Volume,
		Value:          r.Bar.Value,
		RetrievedAt:    r.RetrievedAt.UTC().Format(time.RFC3339Nano),
		BatchID:        r.BatchID,
	})
}

// ErrRefused wraps every bar the guard refuses. The whole read is refused,
// the same outcome as the table CHECK failing inside auto_trader's one
// transaction per symbol x venue.
var ErrRefused = errors.New("krcandles: bar refused")

// segmentsByVenue is each venue's own label set (session_segment_of). A KRX
// bar never carries an NXT label and the reverse, so a venue mix-up is caught
// here instead of being stored.
var segmentsByVenue = map[string]map[string]bool{
	VenueKRX: {marketminute.SegmentKRXRegular: true, marketminute.SegmentKRXAfter: true, marketminute.SegmentUnknown: true},
	VenueNTX: {marketminute.SegmentNXTPre: true, marketminute.SegmentNXTOverlap: true, marketminute.SegmentNXTPost: true, marketminute.SegmentUnknown: true},
}

// ValidateRead checks one symbol x venue read: every bar has the same symbol
// and venue, the venue is KRX or NTX, the label is one of that venue's own
// labels, the source is KIS, the start is minute-aligned, the session date is
// the bar's KST date and the prices are positive decimals.
func ValidateRead(bars []marketminute.Bar) error {
	if len(bars) == 0 {
		return nil
	}
	symbol, venue := bars[0].Symbol, bars[0].Venue
	if !validSymbol(symbol) {
		return fmt.Errorf("%w: symbol %q", ErrRefused, symbol)
	}
	labels, ok := segmentsByVenue[venue]
	if !ok {
		return fmt.Errorf("%w: venue %q is not KRX or NTX", ErrRefused, venue)
	}
	for _, bar := range bars {
		switch {
		case bar.Symbol != symbol || bar.Venue != venue:
			return fmt.Errorf("%w: one read mixes %s/%s with %s/%s", ErrRefused, symbol, venue, bar.Symbol, bar.Venue)
		case !labels[bar.SessionSegment]:
			return fmt.Errorf("%w: %s bar labelled %s", ErrRefused, venue, bar.SessionSegment)
		case bar.Source != SourceKIS:
			return fmt.Errorf("%w: source %q", ErrRefused, bar.Source)
		case bar.TimeUTC.IsZero() || !bar.TimeUTC.Equal(bar.TimeUTC.Truncate(time.Minute)):
			return fmt.Errorf("%w: bar start %s is not a minute", ErrRefused, bar.TimeUTC.UTC().Format(time.RFC3339Nano))
		case bar.SessionDate.Format("2006-01-02") != bar.TimeUTC.In(kst.Zone).Format("2006-01-02"):
			return fmt.Errorf("%w: session date %s is not the KST date of %s", ErrRefused, bar.SessionDate.Format("2006-01-02"), bar.TimeUTC.UTC().Format(time.RFC3339))
		}
		for _, field := range []string{bar.Open, bar.High, bar.Low, bar.Close} {
			if sign(field) <= 0 {
				return fmt.Errorf("%w: price %q", ErrRefused, field)
			}
		}
		if sign(bar.Volume) < 0 {
			return fmt.Errorf("%w: volume %q", ErrRefused, bar.Volume)
		}
		if bar.Value != nil && sign(*bar.Value) < 0 {
			return fmt.Errorf("%w: value %q", ErrRefused, *bar.Value)
		}
	}
	return nil
}

// validSymbol is normalize_symbol("kr", ...) on an already normal symbol: six
// ASCII letters or digits.
func validSymbol(symbol string) bool {
	if len(symbol) != 6 {
		return false
	}
	for _, c := range symbol {
		if !(c >= '0' && c <= '9' || c >= 'A' && c <= 'Z') {
			return false
		}
	}
	return true
}

// sign is the sign of a decimal string; an unparseable string is -2 so every
// caller refuses it.
func sign(raw string) int {
	value, ok := new(big.Rat).SetString(strings.TrimSpace(raw))
	if !ok {
		return -2
	}
	return value.Sign()
}
