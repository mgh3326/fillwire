package krdisclosure

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/mgh3326/fillwire/internal/kst"
)

func listRows(t *testing.T, name string) map[string]map[string]any {
	t.Helper()
	var page listPage
	if err := json.Unmarshal(readFixture(t, name), &page); err != nil {
		t.Fatal(err)
	}
	out := map[string]map[string]any{}
	for _, row := range page.List {
		out[row["rcept_no"].(string)] = row
	}
	return out
}

var received = time.Date(2026, 12, 1, 8, 43, 5, 0, kst.Zone)

// The hk 7714 evidence filing, joined with its recorded dsac001 time.
func TestNormalizeTimedEvidenceFiling(t *testing.T) {
	row := listRows(t, "list_day_20261201_p1.json")["20261201800134"]
	joined, ok := joinReceiptTime(row, day20261201, "08:42")
	if !ok {
		t.Fatal("time not joined")
	}
	ev, err := normalize(joined, received)
	if err != nil {
		t.Fatal(err)
	}
	if ev.Symbol == nil || *ev.Symbol != "439260" || ev.Category != "disclosure" || ev.EventDate != "2026-12-01" ||
		ev.SourceEventID != "20261201800134" || ev.Source != "dart" || ev.Market != "kr" || ev.Country != "KR" ||
		ev.SourceURL != "https://dart.fss.or.kr/dsaf001/main.do?rcpNo=20261201800134" ||
		ev.GroupKey == nil || *ev.GroupKey != "dart:00182696:단일판매ㆍ공급계약체결" ||
		ev.Title == nil || *ev.Title != "단일판매ㆍ공급계약체결" || ev.CompanyName != "대한조선" ||
		ev.Status != "released" || ev.TimeHint != "unknown" || ev.SourceTimezone != "Asia/Seoul" {
		t.Fatalf("%+v", ev)
	}
	// _dart_publication: a timed receipt has no publication columns and keeps
	// its time in raw rcept_dt.
	if !ev.Timed() || ev.PublishedDate != nil || ev.RawPayload["rcept_dt"] != "2026-12-01 08:42:00" {
		t.Fatalf("timing %+v %v", ev.PublishedDate, ev.RawPayload["rcept_dt"])
	}
	if !ev.FirstReceivedAt.Equal(received) || ev.FirstReceivedAt.Location() != time.UTC {
		t.Fatalf("first_received_at %v", ev.FirstReceivedAt)
	}
	if row["rcept_dt"] != "20261201" {
		t.Fatal("join mutated the official row")
	}
	if _, ok := ev.RawPayload["symbol_resolution_reason"]; ok {
		t.Fatal("listed filer carries a resolution reason")
	}
}

func TestNormalizeDateOnlyRow(t *testing.T) {
	row := listRows(t, "list_day_20261201_p1.json")["20261201000057"]
	joined, ok := joinReceiptTime(row, day20261201, "")
	if ok {
		t.Fatal("joined an empty time")
	}
	ev, err := normalize(joined, received)
	if err != nil {
		t.Fatal(err)
	}
	if ev.Timed() || *ev.PublishedDate != "2026-12-01" || *ev.PublishedPrecision != "date" || ev.RawPayload["rcept_dt"] != "20261201" {
		t.Fatalf("%+v", ev)
	}
}

// join_receipt_times applies a time only when its date is the row's official date.
func TestJoinRefusesAnotherDaysTime(t *testing.T) {
	row := map[string]any{"rcept_no": "20261130001792", "rcept_dt": "20261130"}
	if joined, ok := joinReceiptTime(row, day20261201, "07:30"); ok || joined["rcept_dt"] != "20261130" {
		t.Fatalf("%v %v", joined, ok)
	}
}

func TestNormalizeCategoryAndUnlistedFiler(t *testing.T) {
	rows := listRows(t, "list_day_20261201_p1.json")
	quarterly, err := normalize(rows["20261201000055"], received)
	if err != nil || quarterly.Category != "earnings" || *quarterly.GroupKey != "dart:01549472:분기보고서(2026.09)" {
		t.Fatalf("%+v %v", quarterly, err)
	}
	spv, err := normalize(rows["20261201000044"], received)
	if err != nil || spv.Symbol != nil || spv.RawPayload["symbol_resolution_reason"] != "registry_unavailable" {
		t.Fatalf("%+v %v", spv, err)
	}
	if _, ok := rows["20261201000044"]["symbol_resolution_reason"]; ok {
		t.Fatal("normalize mutated the list row")
	}
	noName, err := normalize(map[string]any{"rcept_no": "1", "rcept_dt": "20261201", "stock_code": ""}, received)
	if err != nil || noName.RawPayload["symbol_resolution_reason"] != "no_registry_match" || noName.GroupKey != nil || noName.Title != nil {
		t.Fatalf("%+v %v", noName, err)
	}
	bad, err := normalize(map[string]any{"rcept_no": "1", "rcept_dt": "20261201", "stock_code": "05930a"}, received)
	if err != nil || bad.Symbol != nil {
		t.Fatalf("%+v %v", bad, err)
	}
	if _, ok := bad.RawPayload["symbol_resolution_reason"]; ok {
		t.Fatal("an invalid explicit code is not a registry lookup")
	}
	if _, err := normalize(map[string]any{"rcept_dt": "20261201"}, received); err == nil {
		t.Fatal("normalized a row without rcept_no")
	}
}

// Cases from auto_trader tests/services/market_events/test_dart_official_list.py.
func TestGroupKeyMatchesAutoTrader(t *testing.T) {
	for _, report := range []string{"사업보고서 (2025.12)", "[기재정정]사업보고서 (2025.12)", "[첨부정정] 사업보고서 (2025.12)", " [기재정정] [첨부추가]사업보고서　(2025.12)"} {
		if got := groupKey("00000001", nil, "x", report); got == nil || *got != "dart:00000001:사업보고서(2025.12)" {
			t.Errorf("%q: %v", report, got)
		}
	}
	if got := groupKey("", nil, "", "보고서"); got != nil {
		t.Errorf("no issuer: %v", *got)
	}
	sym := "123456"
	if got := groupKey(" ", &sym, "회사", "보고서"); *got != "dart:123456:보고서" {
		t.Errorf("symbol issuer: %v", *got)
	}
	if got := groupKey("", nil, " 가나  다 ", "[정정]보고서"); *got != "dart:가나 다:[정정]보고서" {
		t.Errorf("name issuer / unknown tag kept: %v", *got)
	}
	if classifyCategory("감사인지정") != "disclosure" || classifyCategory("분기보고서 (2026.03)") != "earnings" || classifyCategory("") != "disclosure" {
		t.Error("classify")
	}
}
