package krdisclosure

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func readFixture(t *testing.T, name string) []byte {
	t.Helper()
	b, err := os.ReadFile("testdata/" + name)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

var day20261201 = time.Date(2026, 12, 1, 0, 0, 0, 0, kst)

func TestParseRecordedReceiptPage(t *testing.T) {
	page, err := parseReceiptPage(readFixture(t, "dsac001_20261201_p1.html"))
	if err != nil {
		t.Fatal(err)
	}
	if !page.hasDeclared || page.declared != 68 || len(page.rows) != 68 || page.empty {
		t.Fatalf("declared %v/%d, rows %d, empty %v", page.hasDeclared, page.declared, len(page.rows), page.empty)
	}
	if got := page.rows[0]; got != (Receipt{No: "20261201000057", Time: "09:47", CorpCode: "00121288"}) {
		t.Fatalf("first row %+v", got)
	}
	var evidence *Receipt
	for i := range page.rows {
		if page.rows[i].No == "20261201800134" {
			evidence = &page.rows[i]
		}
	}
	if evidence == nil || evidence.Time != "08:42" || evidence.CorpCode != "00182696" {
		t.Fatalf("evidence filing %+v", evidence)
	}
	for _, r := range page.rows {
		if r.Time == "" || r.CorpCode == "" {
			t.Fatalf("row without time or filer: %+v", r)
		}
	}
}

func TestParseRecordedEmptyPage(t *testing.T) {
	page, err := parseReceiptPage(readFixture(t, "dsac001_20261201_p2_empty.html"))
	if err != nil || !page.empty {
		t.Fatalf("page %+v, err %v", page, err)
	}
}

func TestParseRefusesStructuralSurprises(t *testing.T) {
	for name, body := range map[string]string{
		"no table":          `<html><span id="txtCB">3</span></html>`,
		"no rows, no count": `<table><tbody><tr><td>x</td></tr></tbody></table>`,
	} {
		if _, err := parseReceiptPage([]byte(body)); err == nil {
			t.Errorf("%s: parsed", name)
		}
	}
}

func TestReceiptTimesDropsConflictingTimes(t *testing.T) {
	got := receiptTimes([]Receipt{
		{No: "1", Time: "09:00", CorpCode: "A"},
		{No: "2", Time: "09:01"},
		{No: "1", Time: "09:00"},
		{No: "2", Time: "09:02", CorpCode: "B"},
		{No: "3"},
	})
	want := []Receipt{{"1", "09:00", "A"}, {"2", "", "B"}, {"3", "", ""}}
	if len(got) != len(want) {
		t.Fatalf("%+v", got)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("row %d: %+v, want %+v", i, got[i], want[i])
		}
	}
}

func receiptServer(t *testing.T, pages map[string][]byte) (*receiptReader, *atomic.Int32) {
	t.Helper()
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		if r.URL.Query().Get("selectDate") != "2026.12.01" || r.URL.Query().Get("pageGrouping") != "A" {
			t.Errorf("query %s", r.URL.RawQuery)
		}
		if !strings.HasPrefix(r.Header.Get("User-Agent"), "Mozilla/5.0") {
			t.Errorf("user agent %q", r.Header.Get("User-Agent"))
		}
		body, ok := pages[r.URL.Query().Get("currentPage")]
		if !ok {
			w.WriteHeader(http.StatusBadGateway)
			return
		}
		w.Write(body)
	}))
	t.Cleanup(srv.Close)
	rr := newReceiptReader()
	rr.base = srv.URL
	rr.sleep = func(context.Context, time.Duration) error { return nil }
	return rr, &hits
}

func TestReadNewestReachesTheDeclaredCount(t *testing.T) {
	rr, hits := receiptServer(t, map[string][]byte{"1": readFixture(t, "dsac001_20261201_p1.html")})
	got, err := rr.readNewest(context.Background(), day20261201, func(string) bool { return false })
	if err != nil || len(got) != 68 || hits.Load() != 1 {
		t.Fatalf("rows %d, hits %d, err %v", len(got), hits.Load(), err)
	}
}

// A short page before the declared count is retried and then fails the read;
// it is never taken as the end of the list (auto_trader hk 7434).
func TestReadNewestRefusesAnEarlyEmptyPage(t *testing.T) {
	p1 := strings.Replace(string(readFixture(t, "dsac001_20261201_p1.html")), `id="txtCB">68<`, `id="txtCB">150<`, 1)
	rr, hits := receiptServer(t, map[string][]byte{"1": []byte(p1), "2": readFixture(t, "dsac001_20261201_p2_empty.html")})
	_, err := rr.readNewest(context.Background(), day20261201, func(string) bool { return false })
	if FailureCode(err) != codeBadResponse || hits.Load() != 1+receiptPageAttempts {
		t.Fatalf("err %v, hits %d", err, hits.Load())
	}
}

func TestReadNewestStopsAtAKnownReceipt(t *testing.T) {
	p1 := strings.Replace(string(readFixture(t, "dsac001_20261201_p1.html")), `id="txtCB">68<`, `id="txtCB">150<`, 1)
	rr, hits := receiptServer(t, map[string][]byte{"1": []byte(p1)})
	known := func(no string) bool { return no == "20261130001802" } // page 1's last row
	got, err := rr.readNewest(context.Background(), day20261201, known)
	if err != nil || len(got) != 68 || hits.Load() != 1 {
		t.Fatalf("rows %d, hits %d, err %v", len(got), hits.Load(), err)
	}
}

func TestReadNewestEmptyDay(t *testing.T) {
	rr, _ := receiptServer(t, map[string][]byte{"1": readFixture(t, "dsac001_20261201_p2_empty.html")})
	got, err := rr.readNewest(context.Background(), day20261201, func(string) bool { return false })
	if err != nil || got != nil {
		t.Fatalf("%v %v", got, err)
	}
}

func TestReadNewestHTTPFailureIsClosed(t *testing.T) {
	rr, hits := receiptServer(t, map[string][]byte{})
	_, err := rr.readNewest(context.Background(), day20261201, func(string) bool { return false })
	if FailureCode(err) != codeHTTP5xx || hits.Load() != receiptPageAttempts {
		t.Fatalf("err %v, hits %d", err, hits.Load())
	}
}
