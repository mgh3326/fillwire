package krdisclosure

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

// Ported from AT tests/services/market_events/test_dart_capital.py.
func TestCapitalFixtureParity(t *testing.T) {
	const receipt = "20261124000001"
	const corp = "00123456"
	const reply = `{"status":"000","list":[{"rcept_no":"20261124000002","corp_code":"00123456"},{"rcept_no":"20261124000001","corp_code":"00123456","bd_fta":"2,500,000","cv_prc":"1,000","cvisstk_cnt":"2,500","cvisstk_tisstk_vs":"6.25","act_mktprcfl_cvprc_lwtrsprc":"500","act_mktprcfl_cvprc_lwtrsprc_bs":"최저 조정가액 근거"}]}`
	n := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n++
		if q := r.URL.Query(); r.URL.Path != "/api/cvbdIsDecsn.json" || q.Get("corp_code") != corp || q.Get("end_de") != "20261124" || q.Get("bgn_de") != "20251124" {
			t.Error("unexpected DART detail request")
		}
		if n == 1 {
			w.Write([]byte(`{"status":"020"}`))
			return
		}
		w.Write([]byte(reply))
	}))
	defer server.Close()
	spent := 0
	client := NewDailyClient(testKey, func() error { spent++; return nil })
	client.list.base = server.URL + "/api/list.json"
	client.list.sleep = func(context.Context, time.Duration) error { return nil }
	row := map[string]any{"rcept_no": receipt, "rcept_dt": "20261124", "corp_code": corp, "corp_name": "테스트", "stock_code": "005930", "report_nm": "[기재정정]주요사항보고서(전환사채권발행결정)"}
	day, _ := time.Parse("20060102", "20261124")
	event, err := NormalizeDaily(row, day, "08:05", day.Add(time.Hour), nil)
	if err != nil {
		t.Fatal(err)
	}
	values, err := client.Capital(context.Background(), CapitalEndpoint(*event.Title), row, &event, nil, map[string]string{})
	if err != nil || spent != 2 || len(values) != 7 || event.RawPayload["dart_reset_floor_basis"] != "최저 조정가액 근거" {
		t.Fatalf("values=%+v attempts=%d error=%v payload=%v", values, spent, err, event.RawPayload)
	}
	metrics := map[string]string{}
	for _, value := range values {
		if value.Actual != nil {
			metrics[value.Metric] = *value.Actual
		}
	}
	if metrics["worst_case_dilution"] != "12.500" || metrics["implied_shares_outstanding"] != "40000" || metrics["conversion_reset_floor"] != "500" {
		t.Fatalf("metric mismatch: %v", metrics)
	}
}

func TestDailyListAndReceiptCoverage(t *testing.T) {
	client, spent := listServer(t, func(w http.ResponseWriter, r *http.Request) {
		w.Write(readFixture(t, "list_day_20261201_p1.json"))
	})
	reader := newReceiptReader()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Write(readFixture(t, "dsac001_20261201_p1.html"))
	}))
	defer server.Close()
	reader.base = server.URL
	daily := DailyClient{list: client, receipts: reader}
	rows, err := daily.List(context.Background(), day20261201)
	if err != nil || len(rows) != 4 || *spent != 1 {
		t.Fatalf("rows=%d spent=%d err=%v", len(rows), *spent, err)
	}
	times, required, other, err := daily.Times(context.Background(), day20261201, rows)
	if err != nil || required != 0 || other != 0 || times["20261201000057"] != "09:47" {
		t.Fatalf("times=%v required=%d other=%d err=%v", times, required, other, err)
	}
	rows = append(rows, map[string]any{"rcept_no": "20261201999999"})
	times, required, other, err = daily.Times(context.Background(), day20261201, rows)
	if err != nil || required != 0 || other != 1 || times["20261201000057"] != "09:47" {
		t.Fatalf("absent row without stock code: times=%v required=%d other=%d err=%v", times, required, other, err)
	}
}

// dailyTimesClient serves the recorded public receipt page, or the given
// status for every request.
func dailyTimesClient(t *testing.T, status int) *DailyClient {
	t.Helper()
	page := readFixture(t, "dsac001_20261201_p1.html")
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if status != http.StatusOK {
			w.WriteHeader(status)
			return
		}
		w.Write(page)
	}))
	t.Cleanup(server.Close)
	reader := newReceiptReader()
	reader.base = server.URL
	reader.sleep = func(context.Context, time.Duration) error { return nil }
	return &DailyClient{receipts: reader}
}

func TestDailyTimesCoverageCounts(t *testing.T) {
	timed := map[string]any{"rcept_no": "20261201000057", "stock_code": "005930"}
	for _, tc := range []struct {
		name     string
		status   int
		extra    map[string]any
		required int
		other    int
		failed   bool
	}{
		{"absent without stock code is other", http.StatusOK, map[string]any{"rcept_no": "20261201999999"}, 0, 1, false},
		{"absent with stock code and same-day receipt is required", http.StatusOK, map[string]any{"rcept_no": "20261201999998", "stock_code": "005930"}, 1, 0, false},
		{"absent with stock code and previous-day receipt is other", http.StatusOK, map[string]any{"rcept_no": "20261130999997", "stock_code": "005930"}, 0, 1, false},
		{"failed read is reported", http.StatusInternalServerError, nil, 0, 0, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			official := []map[string]any{timed}
			if tc.extra != nil {
				official = append(official, tc.extra)
			}
			times, required, other, err := dailyTimesClient(t, tc.status).Times(context.Background(), day20261201, official)
			if tc.failed {
				if err == nil || times != nil {
					t.Fatalf("failed read: times=%v required=%d other=%d err=%v", times, required, other, err)
				}
				return
			}
			if err != nil || required != tc.required || other != tc.other || times["20261201000057"] != "09:47" {
				t.Fatalf("times=%v required=%d other=%d err=%v", times, required, other, err)
			}
		})
	}
}

func TestDailyRegistryIdentity(t *testing.T) {
	day := day20261201
	row := map[string]any{"rcept_no": "20261201000001", "rcept_dt": "20261201", "corp_name": "테스트  회사", "corp_code": "00123456", "report_nm": "사업보고서"}
	registry := Registry{"테스트 회사": {{Name: "테스트 회사", Code: "00123456", Symbol: "0256C0"}, {Name: "테스트 회사", Code: "00123457", Symbol: "123456"}}}
	event, err := NormalizeDaily(row, day, "09:05", day.Add(time.Hour), registry)
	if err != nil || event.Symbol == nil || *event.Symbol != "0256C0" || event.Category != "earnings" || event.PublishedPrecision != nil || event.RawPayload["rcept_dt"] != "2026-12-01 09:05:00" {
		t.Fatalf("event=%+v err=%v", event, err)
	}
}

func TestDividendDateFixture(t *testing.T) {
	document := []byte(`<DOCUMENT><TABLE><TR><TD>1. 배당기준일</TD><TD><SPAN>2026년 12월 31일</SPAN></TD></TR></TABLE></DOCUMENT>`)
	date, err := dividendDate(document, false)
	if err != nil || date != "2026-12-31" {
		t.Fatalf("date=%q err=%v", date, err)
	}
}

func TestCapitalFixtureParityInexactDilution(t *testing.T) {
	values := normalizeCapital("cvbdIsDecsn", map[string]any{
		"bd_fta": "1", "act_mktprcfl_cvprc_lwtrsprc": "1", "cvisstk_cnt": "3", "cvisstk_tisstk_vs": "100",
	})
	last := values[len(values)-1]
	const want = "33.33333333333333333333333333333333333333"
	if last.Actual == nil || *last.Actual != want {
		t.Fatalf("want %s, got %+v", want, last)
	}
}
