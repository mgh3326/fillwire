package krauction

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"

	"github.com/mgh3326/fillwire/internal/kst"
	"github.com/mgh3326/fillwire/internal/marketminute"
)

// Source is the only source the table accepts.
const Source = "KIS"

// Phase is the auction phase of an observation, from the session clock.
type Phase string

// The phases the table accepts.
const (
	PhaseOpen  Phase = "open_auction"
	PhaseClose Phase = "close_auction"
	PhaseOther Phase = "other"
)

// Reasons written to field_reasons for a NULL column. The table requires a
// non-empty string reason for every NULL optional column.
const (
	ReasonMissing              = "missing"
	ReasonInvalidNumber        = "invalid_number"
	ReasonZeroUnverified       = "zero_unverified"
	ReasonNegative             = "negative"
	ReasonUnverifiedSemantics  = "unverified_semantics"
	ReasonExpectedPriceMissing = "expected_price_missing"
	ReasonSignUnverified       = "sign_encoding_unverified"
	ReasonProviderTimeMissing  = "provider_time_missing"
	ReasonInvalidProviderTime  = "invalid_provider_time"
	ReasonProviderDateMissing  = "provider_date_missing"
	ReasonInvalidProviderDate  = "invalid_provider_date"
)

// Columns is research.kr_auction_observations in table order (auto_trader
// alembic 20261130_hk7543_auction_obs). The contract test holds it to the
// schema snapshot.
var Columns = []string{
	"symbol", "session_date", "phase", "venue", "source", "tr_id", "frame_sha256",
	"provider_time_raw", "provider_time_utc", "first_received_at",
	"expected_price", "expected_qty", "expected_change_pct",
	"best_bid_price", "best_bid_qty", "best_ask_price", "best_ask_qty",
	"batch_id", "field_reasons",
}

// OptionalColumns are the nullable columns; each NULL carries a reason.
var OptionalColumns = []string{
	"provider_time_raw", "provider_time_utc",
	"expected_price", "expected_qty", "expected_change_pct",
	"best_bid_price", "best_bid_qty", "best_ask_price", "best_ask_qty",
}

// KeyColumns is the primary key, which is also the ON CONFLICT target.
var KeyColumns = []string{"symbol", "session_date", "phase", "venue", "tr_id", "frame_sha256"}

// Row is one table row. Decimal columns hold exact decimal text (never a
// float); nil is NULL and FieldReasons names why.
type Row struct {
	Symbol            string            `json:"symbol"`
	SessionDate       string            `json:"session_date"`
	Phase             Phase             `json:"phase"`
	Venue             string            `json:"venue"`
	Source            string            `json:"source"`
	TRID              string            `json:"tr_id"`
	FrameSHA256       string            `json:"frame_sha256"`
	ProviderTimeRaw   *string           `json:"provider_time_raw"`
	ProviderTimeUTC   *time.Time        `json:"provider_time_utc"`
	FirstReceivedAt   time.Time         `json:"first_received_at"`
	ExpectedPrice     *string           `json:"expected_price"`
	ExpectedQty       *string           `json:"expected_qty"`
	ExpectedChangePct *string           `json:"expected_change_pct"`
	BestBidPrice      *string           `json:"best_bid_price"`
	BestBidQty        *string           `json:"best_bid_qty"`
	BestAskPrice      *string           `json:"best_ask_price"`
	BestAskQty        *string           `json:"best_ask_qty"`
	BatchID           string            `json:"batch_id"`
	FieldReasons      map[string]string `json:"field_reasons"`
}

// Key is the row's primary key.
type Key struct {
	Symbol, SessionDate string
	Phase               Phase
	Venue, TRID, SHA    string
}

// Key returns the row's primary key.
func (r Row) Key() Key {
	return Key{r.Symbol, r.SessionDate, r.Phase, r.Venue, r.TRID, r.FrameSHA256}
}

var (
	symbolPattern  = regexp.MustCompile(`^[0-9A-Z]{6}$`)
	batchPattern   = regexp.MustCompile(`^[A-Za-z0-9._:-]{1,100}$`)
	decimalPattern = regexp.MustCompile(`^[+-]?[0-9]+(\.[0-9]+)?$`)
)

// ErrRecord marks a record that cannot become a row (bad symbol, a
// transaction the table refuses). It is counted, never stored.
var ErrRecord = errors.New("krauction: record refused")

// BuildRow maps one record to its row. received is the collector's receipt
// clock for the frame, stored as first_received_at.
func BuildRow(rec Record, received time.Time, calendar *marketminute.Calendar, batchID string) (Row, error) {
	venue, ok := VenueOf(rec.TR)
	if !ok {
		return Row{}, fmt.Errorf("%w: transaction %q", ErrRecord, rec.TR)
	}
	if !batchPattern.MatchString(batchID) {
		return Row{}, fmt.Errorf("%w: batch id", ErrRecord)
	}
	field := func(i int) string {
		if i < len(rec.Fields) {
			return strings.TrimSpace(rec.Fields[i])
		}
		return ""
	}
	symbol := field(fieldSymbol)
	if !symbolPattern.MatchString(symbol) {
		return Row{}, fmt.Errorf("%w: symbol %q", ErrRecord, symbol)
	}
	sum := sha256.Sum256([]byte(rec.Raw))
	received = received.UTC()
	row := Row{
		Symbol:          symbol,
		Venue:           venue,
		Source:          Source,
		TRID:            rec.TR,
		FrameSHA256:     hex.EncodeToString(sum[:]),
		FirstReceivedAt: received,
		BatchID:         batchID,
		FieldReasons:    map[string]string{},
	}
	reason := func(column, why string) { row.FieldReasons[column] = why }

	// Provider time: the raw text as sent, and a UTC instant only when the
	// same record carries a valid date and time. A date is never borrowed
	// from the receipt clock.
	date, dateReason := parseProviderDate(field(fieldDate))
	if hour := field(fieldHour); hour == "" {
		reason("provider_time_raw", ReasonMissing)
		reason("provider_time_utc", ReasonProviderTimeMissing)
	} else {
		row.ProviderTimeRaw = &hour
		switch clock, ok := parseProviderClock(hour); {
		case !ok:
			reason("provider_time_utc", ReasonInvalidProviderTime)
		case dateReason != "":
			reason("provider_time_utc", dateReason)
		default:
			at := time.Date(date.Year(), date.Month(), date.Day(), 0, 0, 0, 0, kst.Zone).Add(clock).UTC()
			row.ProviderTimeUTC = &at
		}
	}

	// session_date is the record's own trading date, else the receipt's KST
	// date. The phase is an auction only when that date is the receipt's
	// trading day and the receipt falls in the window (phase.go).
	if dateReason == "" {
		row.SessionDate = date.Format("2006-01-02")
	} else {
		row.SessionDate = received.In(kst.Zone).Format("2006-01-02")
	}
	row.Phase = PhaseAt(received, row.SessionDate, calendar)

	row.ExpectedPrice = positive(field(fieldPrice), "expected_price", reason)
	row.BestBidPrice = positive(field(fieldBid1), "best_bid_price", reason)
	row.BestAskPrice = positive(field(fieldAsk1), "best_ask_price", reason)
	row.BestBidQty = positive(field(fieldBidQty1), "best_bid_qty", reason)
	row.BestAskQty = positive(field(fieldAskQty1), "best_ask_qty", reason)
	// CNTG_VOL is the candidate expected quantity, but the sample alone does
	// not prove that meaning (ACML_VOL is the accumulated volume). It stays
	// NULL until verified; the shadow file keeps the raw record.
	reason("expected_qty", ReasonUnverifiedSemantics)
	row.ExpectedChangePct = changePct(row.ExpectedPrice != nil, field(fieldChangePct), field(fieldSign), reason)
	return row, nil
}

// parseProviderDate returns the BSOP_DATE day, or the reason it is unusable.
func parseProviderDate(raw string) (time.Time, string) {
	if raw == "" {
		return time.Time{}, ReasonProviderDateMissing
	}
	if len(raw) != 8 {
		return time.Time{}, ReasonInvalidProviderDate
	}
	day, err := time.ParseInLocation("20060102", raw, kst.Zone)
	if err != nil {
		return time.Time{}, ReasonInvalidProviderDate
	}
	return day, ""
}

// parseProviderClock parses STCK_CNTG_HOUR (HHMMSS) as an offset into the day.
func parseProviderClock(raw string) (time.Duration, bool) {
	if len(raw) != 6 {
		return 0, false
	}
	for _, c := range raw {
		if c < '0' || c > '9' {
			return 0, false
		}
	}
	h := int(raw[0]-'0')*10 + int(raw[1]-'0')
	m := int(raw[2]-'0')*10 + int(raw[3]-'0')
	s := int(raw[4]-'0')*10 + int(raw[5]-'0')
	if h > 23 || m > 59 || s > 59 {
		return 0, false
	}
	return time.Duration(h)*time.Hour + time.Duration(m)*time.Minute + time.Duration(s)*time.Second, true
}

// canonicalDecimal validates exact decimal text and returns it with no plus
// sign and no redundant leading zeros, keeping every fractional digit (the
// numeric column keeps the scale as sent). sign is -1, 0 or 1.
func canonicalDecimal(raw string) (text string, sign int, ok bool) {
	if !decimalPattern.MatchString(raw) {
		return "", 0, false
	}
	negative := strings.HasPrefix(raw, "-")
	raw = strings.TrimLeft(raw, "+-")
	whole, fraction, _ := strings.Cut(raw, ".")
	whole = strings.TrimLeft(whole, "0")
	if whole == "" {
		whole = "0"
	}
	zero := whole == "0" && strings.Trim(fraction, "0") == ""
	text = whole
	if fraction != "" {
		text += "." + fraction
	}
	switch {
	case zero:
		return text, 0, true
	case negative:
		return "-" + text, -1, true
	default:
		return text, 1, true
	}
}

// positive keeps a price or quantity only when it is a positive exact
// decimal. A zero is not a proven value here (an empty side or no expected
// match reads the same), so it is NULL with a reason, never 0.
func positive(raw, column string, reason func(string, string)) *string {
	if raw == "" {
		reason(column, ReasonMissing)
		return nil
	}
	text, sign, ok := canonicalDecimal(raw)
	switch {
	case !ok:
		reason(column, ReasonInvalidNumber)
		return nil
	case sign == 0:
		reason(column, ReasonZeroUnverified)
		return nil
	case sign < 0:
		reason(column, ReasonNegative)
		return nil
	}
	return &text
}

// changePct keeps PRDY_CTRT only when its own sign agrees with the record's
// PRDY_VRSS_SIGN (1 상한, 2 상승: positive; 3 보합: zero; 4 하한, 5 하락:
// negative). That agreement is what proves the TR sends a signed rate; an
// unsigned or contradicting value is NULL. A zero is kept only under 보합,
// the one case that proves it.
func changePct(hasPrice bool, raw, signCode string, reason func(string, string)) *string {
	const column = "expected_change_pct"
	if !hasPrice {
		reason(column, ReasonExpectedPriceMissing)
		return nil
	}
	if raw == "" {
		reason(column, ReasonMissing)
		return nil
	}
	text, sign, ok := canonicalDecimal(raw)
	if !ok {
		reason(column, ReasonInvalidNumber)
		return nil
	}
	want := map[string]int{"1": 1, "2": 1, "3": 0, "4": -1, "5": -1}
	expected, known := want[signCode]
	if !known || expected != sign {
		reason(column, ReasonSignUnverified)
		return nil
	}
	return &text
}
