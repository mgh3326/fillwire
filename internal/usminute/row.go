package usminute

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"strings"
	"time"

	"github.com/mgh3326/fillwire/internal/marketminute"
)

// Row is one public.us_candles_1m row; Venue is its exchange column. Decimal fields are exact decimal
// strings; Value is nil only for a source that has no per-bar value (never
// for KIS).
type Row struct {
	TimeUTC        time.Time
	SessionDate    string
	Symbol         string
	Venue          string
	SessionSegment string
	Source         string
	Open           string
	High           string
	Low            string
	Close          string
	Volume         string
	Value          *string
	RetrievedAt    time.Time
	BatchID        string
}

// rowJSON is the shadow line. Its keys follow the insert's column order. The
// bar start and venue keys stay time_utc and venue (the table columns are time
// and exchange): they are the compare tool's format.
type rowJSON struct {
	TimeUTC        string  `json:"time_utc"`
	SessionDate    string  `json:"session_date"`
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

const stampLayout = "2006-01-02T15:04:05.000000Z"

// MarshalJSON writes the shadow line shape.
func (r Row) MarshalJSON() ([]byte, error) {
	return json.Marshal(rowJSON{
		TimeUTC:        r.TimeUTC.UTC().Format("2006-01-02T15:04:05Z"),
		SessionDate:    r.SessionDate,
		Symbol:         r.Symbol,
		Venue:          r.Venue,
		SessionSegment: r.SessionSegment,
		Source:         r.Source,
		Open:           r.Open,
		High:           r.High,
		Low:            r.Low,
		Close:          r.Close,
		Volume:         r.Volume,
		Value:          r.Value,
		RetrievedAt:    r.RetrievedAt.UTC().Format(stampLayout),
		BatchID:        r.BatchID,
	})
}

// UnmarshalJSON reads a shadow line.
func (r *Row) UnmarshalJSON(data []byte) error {
	var raw rowJSON
	if err := json.Unmarshal(data, &raw); err != nil {
		return err
	}
	start, err := time.Parse(time.RFC3339, raw.TimeUTC)
	if err != nil {
		return fmt.Errorf("usminute: time_utc %q: %w", raw.TimeUTC, err)
	}
	retrieved, err := time.Parse(time.RFC3339Nano, raw.RetrievedAt)
	if err != nil {
		return fmt.Errorf("usminute: retrieved_at %q: %w", raw.RetrievedAt, err)
	}
	*r = Row{
		TimeUTC: start.UTC(), SessionDate: raw.SessionDate, Symbol: raw.Symbol, Venue: raw.Venue,
		SessionSegment: raw.SessionSegment, Source: raw.Source, Open: raw.Open, High: raw.High,
		Low: raw.Low, Close: raw.Close, Volume: raw.Volume, Value: raw.Value,
		RetrievedAt: retrieved.UTC(), BatchID: raw.BatchID,
	}
	return nil
}

// Key is the row's primary key.
type Key struct {
	TimeUTC time.Time
	Symbol  string
	Venue   string
}

// Key returns the primary key.
func (r Row) Key() Key { return Key{TimeUTC: r.TimeUTC.UTC(), Symbol: r.Symbol, Venue: r.Venue} }

// Refusals a bar can get from FromBar. A refused bar is counted, never written.
var (
	// ErrNotUS marks a bar of another market (KRX/NTX): the US writer never
	// takes it, so the two markets' tables are never mixed.
	ErrNotUS = errors.New("usminute: bar is not a US bar")
	// ErrRefused wraps every rule a US bar breaks.
	ErrRefused = errors.New("usminute: bar refused")
)

// TableVenue maps a marketminute venue to the table venue: the regular
// venues are unchanged and the KIS day-market codes become KIS_DAY. Any other
// venue is not a US venue of this writer.
func TableVenue(venue string) (string, bool) {
	switch {
	case contains(RegularVenues, venue):
		return venue, true
	case kisDayCodes[venue]:
		return VenueKISDay, true
	default:
		return "", false
	}
}

// FromBar turns one marketminute bar into a table row. received is the first
// receipt (the bar's ReceivedAt when set) and must close the bar.
func FromBar(bar marketminute.Bar, received time.Time, batchID string) (Row, error) {
	if bar.Venue == "KRX" || bar.Venue == "NTX" {
		return Row{}, ErrNotUS
	}
	venue, ok := TableVenue(bar.Venue)
	if !ok {
		return Row{}, fmt.Errorf("%w: venue %q", ErrRefused, bar.Venue)
	}
	refuse := func(format string, args ...any) (Row, error) {
		return Row{}, fmt.Errorf("%w: %s %s %s: %s", ErrRefused, bar.Symbol, venue, bar.TimeUTC.UTC().Format(time.RFC3339), fmt.Sprintf(format, args...))
	}
	if bar.Source != SourceKIS {
		return refuse("source %q is not KIS", bar.Source)
	}
	// The key uses the DB dot form (normalize_symbol / to_db_symbol), so a
	// static target spelled BRK/B or brk-b lands on the same BRK.B key that
	// auto_trader and the targets API use.
	symbol := DBSymbol(strings.ToUpper(strings.TrimSpace(bar.Symbol)))
	if symbol == "" {
		return refuse("empty symbol")
	}
	start := bar.TimeUTC.UTC()
	if start.IsZero() || !start.Equal(start.Truncate(time.Minute)) {
		return refuse("start is not a whole minute")
	}
	if start.Before(minBarStart) {
		return refuse("start before %s", minBarStart.Format("2006-01-02"))
	}
	if received.IsZero() || start.Add(closeGrace).After(received) {
		return refuse("bar is not closed at its receipt")
	}
	// The label rule per venue: a regular venue carries the KIS windows (the
	// Python collector reads KIS without a calendar, so never US_DAY), and the
	// day venue carries the calendar's US_DAY or UNKNOWN only.
	switch venue {
	case VenueKISDay:
		if bar.SessionSegment != SegmentDay && bar.SessionSegment != SegmentUnknown {
			return refuse("day-market segment %q", bar.SessionSegment)
		}
	default:
		if bar.SessionSegment == SegmentDay || !contains(TableSegments, bar.SessionSegment) {
			return refuse("regular segment %q", bar.SessionSegment)
		}
	}
	date := bar.SessionDate.Format("2006-01-02")
	if want := SessionDate(start); date != want {
		return refuse("session_date %s, want %s", date, want)
	}
	if bar.Value == nil {
		return refuse("KIS US bar without a value")
	}
	for _, field := range []string{bar.Open, bar.High, bar.Low, bar.Close, bar.Volume, *bar.Value} {
		if field == "" {
			return refuse("empty numeric field")
		}
	}
	if venue == VenueKISDay {
		// auto_trader has no KIS day reader; its rule for KIS_DAY bars is
		// minute_ingest.decide_bar, which refuses these before any insert.
		if reason := dayMarketOHLCV(bar); reason != "" {
			return refuse("%s", reason)
		}
	}
	value := *bar.Value
	return Row{
		TimeUTC: start, SessionDate: date, Symbol: symbol, Venue: venue,
		SessionSegment: bar.SessionSegment, Source: SourceKIS,
		Open: bar.Open, High: bar.High, Low: bar.Low, Close: bar.Close, Volume: bar.Volume,
		Value: &value, RetrievedAt: received.UTC(), BatchID: batchID,
	}, nil
}

// minBarStart is minute_ingest.MIN_BAR_START (also in the hk 7488 contract).
var minBarStart = time.Date(2000, 1, 1, 0, 0, 0, 0, time.UTC)

// DayMarketRefusal is the day-market rule a KIS_DAY row must pass before any
// insert (see dayMarketOHLCV); "" means the bar passes. The chart API's fill
// writer applies it too.
func DayMarketRefusal(bar marketminute.Bar) string { return dayMarketOHLCV(bar) }

// dayMarketOHLCV is decide_bar's _check_ohlcv plus its value rule: positive
// prices, high at least every other price, low at most open and close, and a
// non-negative volume and value. It returns the refusal reason or "".
func dayMarketOHLCV(bar marketminute.Bar) string {
	parse := func(raw string) *big.Rat {
		value, ok := new(big.Rat).SetString(strings.TrimSpace(raw))
		if !ok {
			return nil
		}
		return value
	}
	open, high, low, closeAt := parse(bar.Open), parse(bar.High), parse(bar.Low), parse(bar.Close)
	if open == nil || high == nil || low == nil || closeAt == nil ||
		open.Sign() <= 0 || high.Sign() <= 0 || low.Sign() <= 0 || closeAt.Sign() <= 0 {
		return "invalid_price"
	}
	if high.Cmp(open) < 0 || high.Cmp(closeAt) < 0 || high.Cmp(low) < 0 || low.Cmp(open) > 0 || low.Cmp(closeAt) > 0 {
		return "inconsistent_ohlc"
	}
	if volume := parse(bar.Volume); volume == nil || volume.Sign() < 0 {
		return "invalid_volume"
	}
	if value := parse(*bar.Value); value == nil || value.Sign() < 0 {
		return "invalid_value"
	}
	return ""
}

// SessionDate is us_session_date: the ET date, rolled to the next day at or
// after 20:00 ET.
func SessionDate(at time.Time) string {
	local := at.In(marketminute.Eastern)
	day := time.Date(local.Year(), local.Month(), local.Day(), 0, 0, 0, 0, time.UTC)
	if local.Hour() >= 20 {
		day = day.AddDate(0, 0, 1)
	}
	return day.Format("2006-01-02")
}

// NewBatchID is new_batch_id's format under this writer's prefix:
// fillwire-minutes-us-YYYYMMDDTHHMMSSZ-<8 hex>.
func NewBatchID(now time.Time) string {
	var random [4]byte
	_, _ = rand.Read(random[:])
	return fmt.Sprintf("%s-%s-%s", BatchPrefix, now.UTC().Format("20060102T150405Z"), hex.EncodeToString(random[:]))
}
