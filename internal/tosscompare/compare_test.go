package tosscompare

import (
	"bytes"
	"compress/gzip"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestCompareTossWSAndREST(t *testing.T) {
	dir := t.TempDir()
	day := filepath.Join(dir, "toss-order", "2026-12-21")
	if err := os.MkdirAll(day, 0700); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile("testdata/ws/toss-order/2026-12-21/3.jsonl")
	if err != nil {
		t.Fatal(err)
	}
	var compressed bytes.Buffer
	writer := gzip.NewWriter(&compressed)
	if _, err := writer.Write(raw); err != nil {
		t.Fatal(err)
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(day, "3.jsonl.gz"), compressed.Bytes(), 0600); err != nil {
		t.Fatal(err)
	}

	got := runFixture(t, dir, "testdata/rest.jsonl")
	s := got.Summary
	if got.WSFiles != 1 || got.RESTStatus != "available" ||
		s.WSOrders != 3 || s.RESTOrders != 3 || s.Matched != 2 || s.WSOnly != 1 ||
		s.RESTOnly != 0 || s.WSUnverified != 1 || s.QuantityAgree != 1 || s.QuantityDiff != 1 ||
		s.MedianLeadMS == nil || *s.MedianLeadMS != 500 || s.P95LeadMS == nil || *s.P95LeadMS != 2000 {
		t.Fatalf("files=%d REST=%s summary=%+v", got.WSFiles, got.RESTStatus, s)
	}
	if len(got.Orders) != 4 {
		t.Fatalf("orders: %+v", got.Orders)
	}
	mismatch, restOnly, same, wsOnly := got.Orders[0], got.Orders[1], got.Orders[2], got.Orders[3]
	if mismatch.OrderID != "mismatch" || mismatch.LeadMS == nil || *mismatch.LeadMS != -1000 || mismatch.QuantityAgree == nil || *mismatch.QuantityAgree ||
		restOnly.OrderID != "rest-only" || restOnly.Result != "ws_unverified" ||
		wsOnly.OrderID != "ws-only" || wsOnly.Result != "ws_only" {
		t.Fatalf("orders: %+v", got.Orders)
	}
	if same.OrderID != "same" || same.WS == nil || same.REST == nil || same.QuantityAgree == nil || !*same.QuantityAgree ||
		!same.WS.First.Equal(got.From) || !same.REST.First.Equal(got.From.Add(2*time.Second)) ||
		same.WS.Quantity != "2.00" || same.REST.Quantity != "2.0" || same.LeadMS == nil || *same.LeadMS != 2000 {
		t.Fatalf("matched observation: %+v", same)
	}
}

func TestCompareWithoutRESTExport(t *testing.T) {
	for _, path := range []string{"", filepath.Join(t.TempDir(), "missing.jsonl")} {
		got := runFixture(t, "testdata/ws", path)
		if got.RESTStatus != "unavailable" || got.RESTNotice == "" || len(got.Orders) != 3 ||
			got.Summary.WSOnly != 0 || got.Summary.MedianLeadMS != nil || got.Summary.P95LeadMS != nil {
			t.Fatalf("without REST: %+v", got)
		}
		for _, order := range got.Orders {
			if order.Result != "rest_unavailable" || order.REST != nil || order.QuantityAgree != nil {
				t.Fatalf("classified an order without REST: %+v", order)
			}
		}
	}
}

func runFixture(t *testing.T, directory, rest string) report {
	t.Helper()
	var out, stderr bytes.Buffer
	code := Run([]string{
		"--directory", directory, "--account-seq", "3", "--rest", rest,
		"--from", "2026-12-21T09:00:00+09:00", "--to", "2026-12-21T09:01:00+09:00",
	}, &out, &stderr)
	if code != 0 {
		t.Fatalf("exit=%d: %s", code, stderr.String())
	}
	var result report
	if err := json.Unmarshal(out.Bytes(), &result); err != nil {
		t.Fatalf("report JSON: %v", err)
	}
	return result
}

func TestCompareFindsTimestampInLaterPartition(t *testing.T) {
	dir := t.TempDir()
	day := filepath.Join(dir, "toss-order", "2026-12-22")
	if err := os.MkdirAll(day, 0700); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile("testdata/ws/toss-order/2026-12-21/3.jsonl")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(day, "3.jsonl"), raw, 0600); err != nil {
		t.Fatal(err)
	}
	got := runFixture(t, dir, "testdata/rest.jsonl")
	if got.WSFiles != 1 || got.Summary.Matched != 2 || got.Summary.RESTOnly != 0 || got.Summary.WSUnverified != 1 {
		t.Fatalf("later partition lost in-window WS observations: %+v", got.Summary)
	}
}

func TestCompareRejectsMissingWSCoverage(t *testing.T) {
	for _, tc := range []struct{ account, directory string }{
		{"99", "testdata/ws"},
		{"3", t.TempDir()},
	} {
		directory := tc.directory
		if tc.account == "3" {
			day := filepath.Join(directory, "toss-order", "2026-12-21")
			if err := os.MkdirAll(day, 0700); err != nil {
				t.Fatal(err)
			}
			raw := []byte(`{"kind":"resync_needed","received_at":"2026-12-21T00:01:00Z","topic":"personal:order:3"}` + "\n")
			if err := os.WriteFile(filepath.Join(day, "3.jsonl"), raw, 0600); err != nil {
				t.Fatal(err)
			}
		}
		var out, stderr bytes.Buffer
		code := Run([]string{
			"--directory", directory, "--account-seq", tc.account, "--rest", "testdata/rest.jsonl",
			"--from", "2026-12-21T00:00:00Z", "--to", "2026-12-21T00:01:00Z",
		}, &out, &stderr)
		if code != 1 || out.Len() != 0 || !bytes.Contains(stderr.Bytes(), []byte("WS 관측 기록이 없습니다")) {
			t.Errorf("account %s: exit=%d stdout=%s stderr=%s", tc.account, code, &out, &stderr)
		}
	}
}

func TestCompareSkipsUnfinishedWSLastLine(t *testing.T) {
	raw, err := os.ReadFile("testdata/ws/toss-order/2026-12-21/3.jsonl")
	if err != nil {
		t.Fatal(err)
	}
	unfinished := append(append([]byte(nil), raw...), []byte(`{"kind":"order","received_at":`)...)
	t.Run("unfinished", func(t *testing.T) {
		dir, path := writeWSFile(t, 3, unfinished)
		code, out, stderr := runCompare(t, dir, "3", "testdata/rest.jsonl", "2026-12-21T09:00:00+09:00", "2026-12-21T09:01:00+09:00")
		if code != 0 {
			t.Fatalf("exit=%d: %s", code, stderr)
		}
		var got report
		if err := json.Unmarshal(out, &got); err != nil {
			t.Fatalf("report JSON: %v", err)
		}
		if got.Summary.Matched != 2 || got.Summary.WSOnly != 1 || got.Summary.WSUnverified != 1 ||
			!bytes.Contains([]byte(got.WSNotice), []byte(path)) || !bytes.Contains([]byte(got.WSNotice), []byte("기록 범위가 불완전할 수 있습니다")) {
			t.Fatalf("report: %+v", got)
		}
	})
	t.Run("newline", func(t *testing.T) {
		dir, _ := writeWSFile(t, 3, append(append([]byte(nil), unfinished...), '\n'))
		code, out, _ := runCompare(t, dir, "3", "testdata/rest.jsonl", "2026-12-21T09:00:00+09:00", "2026-12-21T09:01:00+09:00")
		if code != 1 || len(out) != 0 {
			t.Fatalf("exit=%d stdout=%s", code, out)
		}
	})
	t.Run("gzip", func(t *testing.T) {
		dir := t.TempDir()
		day := filepath.Join(dir, "toss-order", "2026-12-21")
		if err := os.MkdirAll(day, 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(day, "3.jsonl.gz"), gzipBytes(t, unfinished), 0600); err != nil {
			t.Fatal(err)
		}
		code, out, _ := runCompare(t, dir, "3", "testdata/rest.jsonl", "2026-12-21T09:00:00+09:00", "2026-12-21T09:01:00+09:00")
		if code != 1 || len(out) != 0 {
			t.Fatalf("exit=%d stdout=%s", code, out)
		}
	})
	t.Run("valid last line", func(t *testing.T) {
		last := `{"kind":"order","received_at":"2026-12-21T00:00:31Z","session_id":"fixture-session","topic":"personal:order:3","data":{"accountSeq":"3","event":"FILL","order":{"orderId":"last-no-newline","symbol":"005930","execution":{"filledQuantity":"7"}}}}`
		dir, _ := writeWSFile(t, 3, append(append([]byte(nil), raw...), last...))
		code, out, stderr := runCompare(t, dir, "3", "testdata/rest.jsonl", "2026-12-21T09:00:00+09:00", "2026-12-21T09:01:00+09:00")
		if code != 0 {
			t.Fatalf("exit=%d: %s", code, stderr)
		}
		var got report
		if err := json.Unmarshal(out, &got); err != nil {
			t.Fatalf("report JSON: %v", err)
		}
		if got.WSNotice != "" || bytes.Contains(out, []byte(`"ws_notice"`)) || got.Summary.WSOnly != 2 {
			t.Fatalf("report: %+v", got)
		}
		found := false
		for _, order := range got.Orders {
			if order.OrderID == "last-no-newline" && order.Result == "ws_only" {
				found = true
			}
		}
		if !found {
			t.Fatalf("valid final line was not counted: %+v", got.Orders)
		}
	})
	t.Run("REST keeps strict lines", func(t *testing.T) {
		rest, err := os.ReadFile("testdata/rest.jsonl")
		if err != nil {
			t.Fatal(err)
		}
		path := filepath.Join(t.TempDir(), "rest.jsonl")
		if err := os.WriteFile(path, append(append([]byte(nil), rest...), []byte(`{"order_id":`)...), 0600); err != nil {
			t.Fatal(err)
		}
		code, out, _ := runCompare(t, "testdata/ws", "3", path, "2026-12-21T09:00:00+09:00", "2026-12-21T09:01:00+09:00")
		if code != 1 || len(out) != 0 {
			t.Fatalf("exit=%d stdout=%s", code, out)
		}
	})
}

func TestCompareUsesProvenSessionRanges(t *testing.T) {
	ws := ""
	for _, event := range []struct{ session, at, id string }{
		{"a", "2026-12-21T00:00:10Z", "a-first"},
		{"a", "2026-12-21T00:00:20Z", "a-last"},
		{"b", "2026-12-21T00:00:40Z", "b-first"},
		{"b", "2026-12-21T00:00:50Z", "b-last"},
	} {
		ws += fmt.Sprintf(`{"kind":"order","received_at":%q,"session_id":%q,"topic":"personal:order:3","data":{"accountSeq":"3","event":"CANCELED","order":{"orderId":%q,"symbol":"005930","execution":{"filledQuantity":"0"}}}}`+"\n", event.at, event.session, event.id)
	}
	dir, _ := writeWSFile(t, 3, []byte(ws))
	rest := ""
	want := map[string]string{}
	for id, at := range map[string]string{
		"gap":      "2026-12-21T00:00:30Z",
		"a-first":  "2026-12-21T00:00:10Z",
		"a-inside": "2026-12-21T00:00:15Z",
		"a-last":   "2026-12-21T00:00:20Z",
		"b-first":  "2026-12-21T00:00:40Z",
		"b-inside": "2026-12-21T00:00:45Z",
		"b-last":   "2026-12-21T00:00:50Z",
	} {
		rest += fmt.Sprintf(`{"order_id":%q,"observed_at":%q,"filled_quantity":"1"}`+"\n", id, at)
		if id == "gap" {
			want[id] = "ws_unverified"
		} else {
			want[id] = "rest_only"
		}
	}
	restPath := filepath.Join(t.TempDir(), "rest.jsonl")
	if err := os.WriteFile(restPath, []byte(rest), 0600); err != nil {
		t.Fatal(err)
	}
	code, out, stderr := runCompare(t, dir, "3", restPath, "2026-12-21T00:00:00Z", "2026-12-21T00:01:00Z")
	if code != 0 {
		t.Fatalf("exit=%d: %s", code, stderr)
	}
	var got report
	if err := json.Unmarshal(out, &got); err != nil {
		t.Fatalf("report JSON: %v", err)
	}
	if got.Summary.RESTOrders != 7 || got.Summary.RESTOnly != 6 || got.Summary.WSUnverified != 1 || got.Summary.WSOrders != 0 {
		t.Fatalf("summary: %+v", got.Summary)
	}
	for _, order := range got.Orders {
		if want[order.OrderID] != order.Result {
			t.Fatalf("%s: got %q want %q", order.OrderID, order.Result, want[order.OrderID])
		}
	}
}

func TestCompareResyncOnlyWindow(t *testing.T) {
	dir, _ := writeWSFile(t, 3, []byte(`{"kind":"resync_needed","received_at":"2026-12-21T00:00:30Z","session_id":"only-resync","topic":"personal:order:3"}`+"\n"))
	code, out, stderr := runCompare(t, dir, "3", "testdata/rest.jsonl", "2026-12-21T00:00:00Z", "2026-12-21T00:01:00Z")
	if code != 0 {
		t.Fatalf("exit=%d: %s", code, stderr)
	}
	var got report
	if err := json.Unmarshal(out, &got); err != nil {
		t.Fatalf("report JSON: %v", err)
	}
	if got.WSFiles != 1 || got.RESTStatus != "available" || got.Summary.RESTOnly != 0 || got.Summary.WSUnverified != 3 {
		t.Fatalf("report: %+v", got)
	}
	for _, order := range got.Orders {
		if order.Result != "ws_unverified" {
			t.Fatalf("order %s: %+v", order.OrderID, order)
		}
	}
}

func writeWSFile(t *testing.T, account int, raw []byte) (string, string) {
	t.Helper()
	dir := t.TempDir()
	day := filepath.Join(dir, "toss-order", "2026-12-21")
	if err := os.MkdirAll(day, 0700); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(day, fmt.Sprintf("%d.jsonl", account))
	if err := os.WriteFile(path, raw, 0600); err != nil {
		t.Fatal(err)
	}
	return dir, path
}

func runCompare(t *testing.T, directory, account, rest, from, to string) (int, []byte, string) {
	t.Helper()
	var out, stderr bytes.Buffer
	code := Run([]string{
		"--directory", directory, "--account-seq", account, "--rest", rest,
		"--from", from, "--to", to,
	}, &out, &stderr)
	return code, out.Bytes(), stderr.String()
}

func gzipBytes(t *testing.T, raw []byte) []byte {
	t.Helper()
	var compressed bytes.Buffer
	writer := gzip.NewWriter(&compressed)
	if _, err := writer.Write(raw); err != nil {
		t.Fatal(err)
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	return compressed.Bytes()
}
