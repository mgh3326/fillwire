package tosscompare

import (
	"bytes"
	"compress/gzip"
	"encoding/json"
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
		s.RESTOnly != 1 || s.QuantityAgree != 1 || s.QuantityDiff != 1 ||
		s.MedianLeadMS == nil || *s.MedianLeadMS != 500 || s.P95LeadMS == nil || *s.P95LeadMS != 2000 {
		t.Fatalf("files=%d REST=%s summary=%+v", got.WSFiles, got.RESTStatus, s)
	}
	if len(got.Orders) != 4 {
		t.Fatalf("orders: %+v", got.Orders)
	}
	mismatch, restOnly, same, wsOnly := got.Orders[0], got.Orders[1], got.Orders[2], got.Orders[3]
	if mismatch.OrderID != "mismatch" || mismatch.LeadMS == nil || *mismatch.LeadMS != -1000 || mismatch.QuantityAgree == nil || *mismatch.QuantityAgree ||
		restOnly.OrderID != "rest-only" || restOnly.Result != "rest_only" ||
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
	if got.WSFiles != 1 || got.Summary.Matched != 2 || got.Summary.RESTOnly != 1 {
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
