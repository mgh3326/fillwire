package krauction

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/mgh3326/fillwire/internal/marketminute"
)

const testBatch = "fillwire-auction-kr-20261129T2330Z-0a1b2c3d"

func testCalendar(t *testing.T) *marketminute.Calendar {
	t.Helper()
	calendar, err := marketminute.LoadCalendar([]byte(`{"kr_closed":["2026-12-25"]}`))
	if err != nil {
		t.Fatal(err)
	}
	return calendar
}

// kstAt is a KST wall-clock instant on 2026-11-30 (a Monday).
func kstAt(hour, minute, second, ms int) time.Time {
	return time.Date(2026, 11, 30, hour, minute, second, ms*int(time.Millisecond), time.FixedZone("KST", 9*3600))
}

func records(t *testing.T, name string) []Record {
	t.Helper()
	_, recs, err := ParseFrame(fixture(t, name))
	if err != nil {
		t.Fatal(err)
	}
	return recs
}

func str(p *string) string {
	if p == nil {
		return "<NULL>"
	}
	return *p
}

func TestBuildRowFromDocumentedKRXRecord(t *testing.T) {
	rec := records(t, "h0stanc0_one.txt")[0]
	received := kstAt(8, 59, 58, 300)
	row, err := BuildRow(rec, received, testCalendar(t), testBatch)
	if err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256([]byte(rec.Raw))
	want := map[string]string{
		"symbol": "005930", "session_date": "2026-11-30", "phase": "open_auction",
		"venue": "KRX", "source": "KIS", "tr_id": "H0STANC0", "frame_sha256": hex.EncodeToString(sum[:]),
		"provider_time_raw": "085958",
		"expected_price":    "71500", "expected_qty": "<NULL>", "expected_change_pct": "0.70",
		"best_bid_price": "71500", "best_bid_qty": "3310", "best_ask_price": "71600", "best_ask_qty": "1204",
		"batch_id": testBatch,
	}
	got := map[string]string{
		"symbol": row.Symbol, "session_date": row.SessionDate, "phase": string(row.Phase),
		"venue": row.Venue, "source": row.Source, "tr_id": row.TRID, "frame_sha256": row.FrameSHA256,
		"provider_time_raw": str(row.ProviderTimeRaw),
		"expected_price":    str(row.ExpectedPrice), "expected_qty": str(row.ExpectedQty),
		"expected_change_pct": str(row.ExpectedChangePct),
		"best_bid_price":      str(row.BestBidPrice), "best_bid_qty": str(row.BestBidQty),
		"best_ask_price": str(row.BestAskPrice), "best_ask_qty": str(row.BestAskQty),
		"batch_id": row.BatchID,
	}
	for column, value := range want {
		if got[column] != value {
			t.Errorf("%s = %q, want %q", column, got[column], value)
		}
	}
	if row.ProviderTimeUTC == nil || !row.ProviderTimeUTC.Equal(time.Date(2026, 11, 29, 23, 59, 58, 0, time.UTC)) {
		t.Fatalf("provider_time_utc %v", row.ProviderTimeUTC)
	}
	if !row.FirstReceivedAt.Equal(received) || row.FirstReceivedAt.Location() != time.UTC {
		t.Fatalf("first_received_at %v", row.FirstReceivedAt)
	}
	// CNTG_VOL's meaning is unverified: NULL with a reason, never the value.
	if len(row.FieldReasons) != 1 || row.FieldReasons["expected_qty"] != ReasonUnverifiedSemantics {
		t.Fatalf("field_reasons %v", row.FieldReasons)
	}
	if err := ValidateRow(row); err != nil {
		t.Fatal(err)
	}
}

func TestBuildRowNegativeRateAndNXT(t *testing.T) {
	pref, err := BuildRow(records(t, "h0stanc0_two.txt")[1], kstAt(8, 59, 58, 0), testCalendar(t), testBatch)
	if err != nil || pref.Symbol != "005935" || str(pref.ExpectedChangePct) != "-0.17" {
		t.Fatalf("preferred row %+v err %v", pref, err)
	}
	nxt, err := BuildRow(records(t, "h0nxanc0_one.txt")[0], kstAt(15, 29, 59, 500), testCalendar(t), testBatch)
	if err != nil {
		t.Fatal(err)
	}
	if nxt.Venue != VenueNXT || nxt.TRID != TRNXT || nxt.Phase != PhaseClose || str(nxt.ExpectedPrice) != "71200" ||
		!nxt.ProviderTimeUTC.Equal(time.Date(2026, 11, 30, 6, 29, 59, 0, time.UTC)) {
		t.Fatalf("NXT row %+v", nxt)
	}
}

// Before a match the record carries zeros and no date: every unknown is
// NULL with a reason, and no timestamp is built from the receipt date.
func TestBuildRowUnknownsAreNullWithReasons(t *testing.T) {
	received := kstAt(8, 30, 1, 0)
	row, err := BuildRow(records(t, "h0stanc0_unmatched.txt")[0], received, testCalendar(t), testBatch)
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]string{
		"provider_time_utc":   ReasonProviderDateMissing,
		"expected_price":      ReasonZeroUnverified,
		"expected_qty":        ReasonUnverifiedSemantics,
		"expected_change_pct": ReasonExpectedPriceMissing,
		"best_bid_price":      ReasonZeroUnverified,
		"best_bid_qty":        ReasonZeroUnverified,
		"best_ask_price":      ReasonZeroUnverified,
		"best_ask_qty":        ReasonZeroUnverified,
	}
	if len(row.FieldReasons) != len(want) {
		t.Fatalf("field_reasons %v", row.FieldReasons)
	}
	for column, reason := range want {
		if row.FieldReasons[column] != reason {
			t.Errorf("%s reason %q, want %q", column, row.FieldReasons[column], reason)
		}
	}
	for _, value := range []*string{row.ExpectedPrice, row.ExpectedQty, row.ExpectedChangePct,
		row.BestBidPrice, row.BestBidQty, row.BestAskPrice, row.BestAskQty} {
		if value != nil {
			t.Fatalf("a zero became a value: %q", *value)
		}
	}
	if row.ProviderTimeUTC != nil || str(row.ProviderTimeRaw) != "083001" {
		t.Fatalf("provider time %v raw %q", row.ProviderTimeUTC, str(row.ProviderTimeRaw))
	}
	// No valid trading date: the receipt's KST date, and the receipt is in
	// the opening window.
	if row.SessionDate != "2026-11-30" || row.Phase != PhaseOpen {
		t.Fatalf("session %s phase %s", row.SessionDate, row.Phase)
	}
	if err := ValidateRow(row); err != nil {
		t.Fatal(err)
	}
}

func withFields(t *testing.T, set map[int]string) Record {
	t.Helper()
	rec := records(t, "h0stanc0_one.txt")[0]
	fields := append([]string(nil), rec.Fields...)
	for i, v := range set {
		fields[i] = v
	}
	return Record{TR: rec.TR, Fields: fields, Raw: strings.Join(fields, "^")}
}

func TestBuildRowFieldRules(t *testing.T) {
	calendar := testCalendar(t)
	received := kstAt(15, 25, 0, 0)
	cases := []struct {
		name   string
		set    map[int]string
		column string
		value  string // "" means NULL
		reason string
	}{
		{"decimal kept exactly", map[int]string{fieldPrice: "0071500.50"}, "expected_price", "71500.50", ""},
		{"plus sign dropped", map[int]string{fieldBid1: "+71500"}, "best_bid_price", "71500", ""},
		{"not a number", map[int]string{fieldAsk1: "1e5"}, "best_ask_price", "", ReasonInvalidNumber},
		{"missing quantity", map[int]string{fieldBidQty1: ""}, "best_bid_qty", "", ReasonMissing},
		{"negative quantity", map[int]string{fieldAskQty1: "-3"}, "best_ask_qty", "", ReasonNegative},
		// The rate is kept only when its sign agrees with PRDY_VRSS_SIGN.
		{"unsigned fall", map[int]string{fieldSign: "5", fieldChangePct: "0.70"}, "expected_change_pct", "", ReasonSignUnverified},
		{"unknown sign code", map[int]string{fieldSign: "9"}, "expected_change_pct", "", ReasonSignUnverified},
		{"proven zero under 보합", map[int]string{fieldSign: "3", fieldChangePct: "0.00"}, "expected_change_pct", "0.00", ""},
		{"zero under a rise", map[int]string{fieldSign: "2", fieldChangePct: "0.00"}, "expected_change_pct", "", ReasonSignUnverified},
		{"limit up", map[int]string{fieldSign: "1", fieldChangePct: "30.00"}, "expected_change_pct", "30.00", ""},
		{"bad clock", map[int]string{fieldHour: "086099"}, "provider_time_utc", "", ReasonInvalidProviderTime},
		{"bad date", map[int]string{fieldDate: "20261331"}, "provider_time_utc", "", ReasonInvalidProviderDate},
		{"missing clock", map[int]string{fieldHour: ""}, "provider_time_raw", "", ReasonMissing},
		{"missing clock utc", map[int]string{fieldHour: ""}, "provider_time_utc", "", ReasonProviderTimeMissing},
	}
	for _, tc := range cases {
		row, err := BuildRow(withFields(t, tc.set), received, calendar, testBatch)
		if err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		values := map[string]*string{
			"expected_price": row.ExpectedPrice, "best_bid_price": row.BestBidPrice, "best_ask_price": row.BestAskPrice,
			"best_bid_qty": row.BestBidQty, "best_ask_qty": row.BestAskQty, "expected_change_pct": row.ExpectedChangePct,
			"provider_time_raw": row.ProviderTimeRaw,
		}
		var got string
		if tc.column == "provider_time_utc" {
			if row.ProviderTimeUTC != nil {
				got = row.ProviderTimeUTC.String()
			}
		} else {
			got = str(values[tc.column])
			if got == "<NULL>" {
				got = ""
			}
		}
		if got != tc.value || row.FieldReasons[tc.column] != tc.reason {
			t.Errorf("%s: %s = %q reason %q, want %q reason %q", tc.name, tc.column, got, row.FieldReasons[tc.column], tc.value, tc.reason)
		}
		if err := ValidateRow(row); err != nil {
			t.Errorf("%s: %v", tc.name, err)
		}
	}
	for _, bad := range []map[int]string{{fieldSymbol: ""}, {fieldSymbol: "5930"}, {fieldSymbol: "00593a"}} {
		if _, err := BuildRow(withFields(t, bad), received, calendar, testBatch); !errors.Is(err, ErrRecord) {
			t.Errorf("symbol %q accepted", bad[fieldSymbol])
		}
	}
	if _, err := BuildRow(Record{TR: "H0UNANC0", Fields: withFields(t, nil).Fields}, received, calendar, testBatch); !errors.Is(err, ErrRecord) {
		t.Fatal("the integrated feed became a row")
	}
}

// The phase follows the receipt clock: start-inclusive, end-exclusive, on
// calendar trading days, and only for the receipt's own session date.
func TestPhaseAt(t *testing.T) {
	calendar := testCalendar(t)
	day := "2026-11-30"
	for _, tc := range []struct {
		at   time.Time
		date string
		want Phase
	}{
		{kstAt(8, 29, 59, 999), day, PhaseOther},
		{kstAt(8, 30, 0, 0), day, PhaseOpen},
		{kstAt(8, 59, 59, 999), day, PhaseOpen},
		{kstAt(9, 0, 0, 0), day, PhaseOther},
		{kstAt(15, 19, 59, 0), day, PhaseOther},
		{kstAt(15, 20, 0, 0), day, PhaseClose},
		{kstAt(15, 30, 0, 0), day, PhaseOther},
		// A replayed record of another trading date is never an auction.
		{kstAt(8, 45, 0, 0), "2026-11-27", PhaseOther},
		// Weekend and a listed holiday.
		{kstAt(8, 45, 0, 0).AddDate(0, 0, -2), "2026-11-28", PhaseOther},
		{time.Date(2026, 12, 25, 8, 45, 0, 0, time.FixedZone("KST", 9*3600)), "2026-12-25", PhaseOther},
	} {
		if got := PhaseAt(tc.at, tc.date, calendar); got != tc.want {
			t.Errorf("%v on %s: %s, want %s", tc.at, tc.date, got, tc.want)
		}
	}
}

func TestNextWindow(t *testing.T) {
	calendar := testCalendar(t)
	for _, tc := range []struct {
		now   time.Time
		phase Phase
		start time.Time
	}{
		{kstAt(7, 0, 0, 0), PhaseOpen, kstAt(8, 30, 0, 0)},
		// Inside the subscription margin the current window is returned.
		{kstAt(9, 0, 20, 0), PhaseOpen, kstAt(8, 30, 0, 0)},
		{kstAt(9, 0, 30, 0), PhaseClose, kstAt(15, 20, 0, 0)},
		// After the close, the next trading day (Tuesday).
		{kstAt(16, 0, 0, 0), PhaseOpen, kstAt(8, 30, 0, 0).AddDate(0, 0, 1)},
		// Friday evening skips the weekend.
		{kstAt(16, 0, 0, 0).AddDate(0, 0, 4), PhaseOpen, kstAt(8, 30, 0, 0).AddDate(0, 0, 7)},
	} {
		w, err := NextWindow(tc.now, calendar)
		if err != nil || w.Phase != tc.phase || !w.Start.Equal(tc.start) {
			t.Errorf("at %v: %+v err %v, want %s at %v", tc.now, w, err, tc.phase, tc.start)
		}
	}
	w, _ := NextWindow(kstAt(7, 0, 0, 0), calendar)
	if !w.SubscribeAt().Equal(kstAt(8, 29, 0, 0)) || !w.UnsubscribeAt().Equal(kstAt(9, 0, 30, 0)) {
		t.Fatalf("margins %v %v", w.SubscribeAt(), w.UnsubscribeAt())
	}
}

// Review r4736933882: the windows follow the dated XKRX bounds. On the
// year's first trading day the opening auction is 09:30-10:00, and a
// kr_sessions override moves both windows.
func TestWindowsFollowDatedSessionBounds(t *testing.T) {
	calendar, err := marketminute.LoadCalendar([]byte(`{"kr_closed":["2026-12-31","2027-01-01"],
		"kr_sessions":{"2026-11-19":{"open":"10:00","close":"16:30"}}}`))
	if err != nil {
		t.Fatal(err)
	}
	kst := time.FixedZone("KST", 9*3600)
	at := func(m time.Month, y, d, h, min, s int) time.Time { return time.Date(y, m, d, h, min, s, 0, kst) }
	w, err := NextWindow(at(12, 2026, 30, 16, 0, 0), calendar)
	if err != nil || w.Phase != PhaseOpen || !w.Start.Equal(at(1, 2027, 4, 9, 30, 0)) || !w.End.Equal(at(1, 2027, 4, 10, 0, 0)) {
		t.Fatalf("new-year window %+v %v", w, err)
	}
	if !w.UnsubscribeAt().After(at(1, 2027, 4, 10, 0, 0)) {
		t.Fatal("the opening feed must stay until the delayed open")
	}
	for _, tc := range []struct {
		at   time.Time
		want Phase
	}{
		{at(1, 2027, 4, 8, 45, 0), PhaseOther},
		{at(1, 2027, 4, 9, 30, 0), PhaseOpen},
		{at(1, 2027, 4, 9, 59, 59), PhaseOpen},
		{at(1, 2027, 4, 10, 0, 0), PhaseOther},
		{at(1, 2027, 5, 8, 45, 0), PhaseOpen},
		{at(11, 2026, 19, 8, 45, 0), PhaseOther},
		{at(11, 2026, 19, 9, 45, 0), PhaseOpen},
		{at(11, 2026, 19, 15, 25, 0), PhaseOther},
		{at(11, 2026, 19, 16, 25, 0), PhaseClose},
	} {
		if got := PhaseAt(tc.at, tc.at.Format("2006-01-02"), calendar); got != tc.want {
			t.Errorf("%v: %s, want %s", tc.at, got, tc.want)
		}
	}
}
