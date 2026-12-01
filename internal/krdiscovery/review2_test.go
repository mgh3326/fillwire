package krdiscovery

// Regression tests for the PR #92 review round 2 findings.

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// countingWriter succeeds for allow appends, then fails.
type countingWriter struct {
	failingWriter
	allow int
}

func (w *countingWriter) Append(p []byte) error {
	w.mu.Lock()
	if w.allow == 0 {
		w.mu.Unlock()
		return errors.New("disk full")
	}
	w.allow--
	w.mu.Unlock()
	return w.failingWriter.Append(p)
}

// r4748055780 / r4748063282: writing an older promotion of a symbol does
// not publish its newer, unrecorded promotion.
func TestRecordGateIsPerPromotion(t *testing.T) {
	kis := &scriptedKIS{answers: map[string]string{"J:up": rankRow("454910", 88400, 4300)}}
	server := httptest.NewServer(kis)
	defer server.Close()
	records := &countingWriter{}
	now := kstTime("2026-12-01", "10:00:02")
	runner := scriptedRunner(t, server, &now, nil, "")
	runner.cfg.Records = records
	runner.Pass(context.Background()) // promotion 1, not recorded
	kis.set(func(k *scriptedKIS) { k.answers = map[string]string{} })
	now = kstTime("2026-12-01", "10:31:02")
	runner.Pass(context.Background()) // quiet demotion, not recorded
	kis.set(func(k *scriptedKIS) { k.answers = map[string]string{"J:up": rankRow("454910", 88400, 4300)} })
	records.mu.Lock()
	records.allow = 1 // the old promotion line only
	records.mu.Unlock()
	now = kstTime("2026-12-01", "10:32:02")
	runner.Pass(context.Background()) // promotion 2
	if got := activeSymbols(runner); got != "" {
		t.Fatalf("promotion 2 published with only promotion 1 recorded: %q\nrecords %s", got, records.data.String())
	}
	records.mu.Lock()
	records.allow = 100
	records.mu.Unlock()
	now = kstTime("2026-12-01", "10:33:02")
	runner.Pass(context.Background())
	if got := activeSymbols(runner); got != "454910" {
		t.Fatalf("promotion 2 not published after its record: %q", got)
	}
	if n := strings.Count(records.data.String(), `"kind":"promote"`); n != 2 {
		t.Fatalf("promote lines %d, want 2", n)
	}
}

// r4748055780 / r4748063282: a promotion whose event is dropped at the
// pending limit is never published.
func TestDroppedPromotionStaysUnpublished(t *testing.T) {
	defer func(limit int) { maxPending = limit }(maxPending)
	maxPending = 1
	kis := &scriptedKIS{answers: map[string]string{"J:up": rankRow("454910", 88400, 4300)}}
	server := httptest.NewServer(kis)
	defer server.Close()
	now := kstTime("2026-12-01", "10:00:02")
	runner := scriptedRunner(t, server, &now, &failingWriter{fail: true}, "")
	runner.Pass(context.Background())
	kis.set(func(k *scriptedKIS) { k.answers = map[string]string{"J:up": rankRow("006400", 301000, 14500)} })
	now = now.Add(time.Minute)
	report, _ := runner.Pass(context.Background())
	if report.DroppedRecords != 1 {
		t.Fatalf("dropped %d, want 1", report.DroppedRecords)
	}
	if got := activeSymbols(runner); got != "" {
		t.Fatalf("published without records: %q", got)
	}
}

// flakyFile writes half of the next write and fails it, once.
type flakyFile struct {
	*os.File
	fail bool
}

func (f *flakyFile) Write(p []byte) (int, error) {
	if f.fail {
		f.fail = false
		n, _ := f.File.Write(p[:len(p)/2])
		return n, errors.New("no space left on device")
	}
	return f.File.Write(p)
}

// r4748055786 / r4748063287: a write that appends a prefix and fails is cut
// back, so the retried line and every later line decode, and the promotion
// is published only once its whole line is in the file.
func TestPartialAppendIsRolledBack(t *testing.T) {
	path := filepath.Join(t.TempDir(), "records.jsonl")
	file, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	flaky := &flakyFile{File: file, fail: true}
	sink, err := NewFileSink(flaky)
	if err != nil {
		t.Fatal(err)
	}
	kis := &scriptedKIS{answers: map[string]string{"J:up": rankRow("454910", 88400, 4300)}}
	server := httptest.NewServer(kis)
	defer server.Close()
	now := kstTime("2026-12-01", "10:00:02")
	runner := scriptedRunner(t, server, &now, nil, "")
	runner.cfg.Records = sink
	runner.Pass(context.Background())
	if got := activeSymbols(runner); got != "" {
		t.Fatalf("published after a partial append: %q", got)
	}
	now = now.Add(time.Minute)
	runner.Pass(context.Background())
	if got := activeSymbols(runner); got != "454910" {
		t.Fatalf("not published after the retried line: %q", got)
	}
	data, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer data.Close()
	scanner := bufio.NewScanner(data)
	promotes := 0
	for scanner.Scan() {
		var line map[string]any
		if err := json.Unmarshal(scanner.Bytes(), &line); err != nil {
			t.Fatalf("invalid record line %q: %v", scanner.Text(), err)
		}
		if line["kind"] == KindPromote {
			promotes++
		}
	}
	if promotes != 1 {
		t.Fatalf("promote lines %d, want 1", promotes)
	}
}

// r4748063303: every surface's first page is read before any continuation,
// so a surface that keeps paging slowly cannot starve the others.
func TestContinuationPagesDoNotStarveOtherSurfaces(t *testing.T) {
	kis := &scriptedKIS{
		answers: map[string]string{"J:up": rankRow("005930", 61500, 900), "J:up:N": rankRow("005930", 61500, 900), "NX:up": rankRow("034020", 77100, 3800)},
		more:    map[string]bool{"J:up": true, "J:up:N": true},
	}
	server := httptest.NewServer(kis)
	defer server.Close()
	now := kstTime("2026-12-01", "10:00:02")
	runner := scriptedRunner(t, server, &now, nil, "")
	client := runner.cfg.Fetcher
	runner.cfg.Fetcher = fetcherFunc(func(ctx context.Context, s Surface, next bool) RankResult {
		now = now.Add(8 * time.Second) // every page takes 8s
		return client.Fetch(ctx, s, next)
	})
	report, _ := runner.Pass(context.Background())
	if got := activeSymbols(runner); got != "034020" {
		t.Fatalf("promoted %q, want the NXT mover read despite KRX paging (surfaces %+v)", got, report.Surfaces)
	}
}
