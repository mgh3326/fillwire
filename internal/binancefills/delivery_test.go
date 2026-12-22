package binancefills

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestDeliveryRetriesDurableBatchAndRecordsRejection(t *testing.T) {
	dir, fingerprint := t.TempDir(), sha([]byte("fixture account"))
	s, err := openSpool(dir, fingerprint)
	if err != nil {
		t.Fatal(err)
	}
	for i, p := range []product{spot, usdm, spot} {
		f, err := parseFrame(p, fixture(t, string(p)+"-trade"), fingerprint, time.Now())
		if err != nil {
			t.Fatal(err)
		}
		f.TradeID = int64(i + 1)
		if err := s.append("original-run", *f); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := openSpool(dir, fingerprint); err == nil {
		t.Fatal("a second writer opened the live spool")
	}
	var attempts atomic.Int32
	requests := make(chan batch, 10)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.RequestURI() != ingestPath ||
			r.Header.Get("X-Binance-Fills-Ingest-Token") != "fake-ingest-token" ||
			r.Header.Get("Content-Type") != "application/json" {
			t.Error("unexpected AT request shape")
		}
		var b batch
		if json.NewDecoder(r.Body).Decode(&b) != nil {
			t.Error("unreadable request")
		}
		switch attempts.Add(1) {
		case 1:
			w.WriteHeader(http.StatusServiceUnavailable)
		case 2:
			fmt.Fprint(w, `{"results":[{"status":"inserted","reason":null}]}`)
		default:
			fmt.Fprint(w, `{"results":[{"status":"inserted","reason":null},{"status":"unchanged","reason":null},{"status":"rejected","reason":"not logged"}]}`)
		}
		requests <- b
	}))
	defer server.Close()

	d := delivery{client: directClient(time.Second), endpoint: server.URL + ingestPath, token: "fake-ingest-token"}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	startDelivery := func(s *spool) (context.CancelFunc, <-chan error) {
		t.Helper()
		runCtx, stop := context.WithCancel(ctx)
		done := make(chan error, 1)
		go func() { done <- d.run(runCtx, s, logger, time.Now) }()
		t.Cleanup(func() { stop() })
		return stop, done
	}
	checkRequest := func() {
		t.Helper()
		select {
		case b := <-requests:
			if b.SourceRunID != "original-run" || len(b.Fills) != 3 {
				t.Fatalf("unexpected request batch: %+v", b)
			}
			for i, item := range b.Fills {
				if item.TradeID != int64(i+1) || item.AccountFingerprint != fingerprint {
					t.Fatalf("unexpected fill at index %d: %+v", i, item)
				}
			}
		case <-ctx.Done():
			t.Fatal("missing ingest request")
		}
	}

	stop, done := startDelivery(s)
	checkRequest()
	eventually(t, ctx, func() bool {
		return hasGap(t, s.dir, "ingest_unavailable", "")
	})
	stop()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	s.journal.Close()

	s, err = openSpool(dir, fingerprint)
	if err != nil {
		t.Fatal(err)
	}
	defer s.journal.Close()
	stop, done = startDelivery(s)
	checkRequest()
	checkRequest()
	eventually(t, ctx, func() bool {
		_, err := os.Stat(filepath.Join(s.dir, "cursor"))
		return err == nil
	})
	stop()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if b, _, _, err := s.next(); err != nil || len(b.Fills) != 0 {
		t.Fatalf("acknowledged batch still pending: %+v, %v", b, err)
	}
	if !hasGap(t, s.dir, "ingest_rejected", spot) {
		t.Fatal("missing rejection gap")
	}
	journal, err := os.ReadFile(filepath.Join(s.dir, "fills.jsonl"))
	if err != nil || bytes.Count(journal, []byte{'\n'}) != 3 {
		t.Fatalf("append-only journal lost fills: %v", err)
	}
}

func eventually(t *testing.T, ctx context.Context, predicate func() bool) {
	t.Helper()
	for !predicate() {
		if ctx.Err() != nil {
			t.Fatal("condition did not become true")
		}
		wait(ctx, 10*time.Millisecond)
	}
}

func hasGap(t *testing.T, dir, reason string, p product) bool {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join(dir, "gaps.jsonl"))
	if os.IsNotExist(err) {
		return false
	}
	if err != nil {
		t.Fatal(err)
	}
	for _, line := range bytes.Split(raw, []byte{'\n'}) {
		var g gap
		if json.Unmarshal(line, &g) == nil && g.Reason == reason && g.Product == p &&
			g.AccountFingerprint != "" && g.From != nil && !g.From.IsZero() && (g.To == nil || !g.To.Before(*g.From)) {
			return true
		}
	}
	return false
}

func TestSpoolRecordsPartialTailAndContinuesAfterRestart(t *testing.T) {
	dir, fingerprint := t.TempDir(), sha([]byte("fixture account"))
	s, err := openSpool(dir, fingerprint)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.journal.WriteString(`{"source_run_id":"interrupted"`); err != nil {
		t.Fatal(err)
	}
	if err := s.journal.Close(); err != nil {
		t.Fatal(err)
	}
	s, err = openSpool(dir, fingerprint)
	if err != nil {
		t.Fatal(err)
	}
	defer s.journal.Close()
	f, err := parseFrame(spot, fixture(t, "spot-trade"), fingerprint, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	for i := range batchSize + 1 {
		f.TradeID = int64(i)
		if err := s.append("new-run", *f); err != nil {
			t.Fatal(err)
		}
	}
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var b batch
		if json.NewDecoder(r.Body).Decode(&b) != nil {
			t.Error("invalid batch")
			return
		}
		want := batchSize
		if requests.Add(1) == 2 {
			want = 1
		}
		if b.SourceRunID != "new-run" || len(b.Fills) != want {
			t.Errorf("got %d fills from %q, want %d from new-run", len(b.Fills), b.SourceRunID, want)
		}
		results := make([]map[string]any, len(b.Fills))
		for i := range results {
			results[i] = map[string]any{"status": "unchanged", "reason": nil}
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"results": results})
	}))
	defer server.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	done := make(chan error, 1)
	d := delivery{client: directClient(time.Second), endpoint: server.URL + ingestPath}
	go func() { done <- d.run(ctx, s, slog.New(slog.NewTextHandler(io.Discard, nil)), time.Now) }()
	defer func() {
		cancel()
		if err := <-done; err != nil {
			t.Error(err)
		}
	}()
	info, err := s.journal.Stat()
	if err != nil {
		t.Fatal(err)
	}
	eventually(t, ctx, func() bool {
		cursor, err := os.ReadFile(filepath.Join(s.dir, "cursor"))
		return err == nil && string(cursor) == fmt.Sprint(info.Size())
	})
	if requests.Load() != 2 || !hasGap(t, s.dir, "spool_record", "") {
		t.Fatal("expected two batches and a gap for the interrupted append")
	}
}

func TestRetryableItemResultSurvivesRestart(t *testing.T) {
	for _, reason := range []string{"attribution_pending", "attribution_unavailable", "storage_error"} {
		t.Run(reason, func(t *testing.T) {
			dir, fingerprint := t.TempDir(), sha([]byte("fixture"))
			s, err := openSpool(dir, fingerprint)
			if err != nil {
				t.Fatal(err)
			}
			f, err := parseFrame(spot, fixture(t, "spot-trade"), fingerprint, time.Now())
			if err != nil {
				t.Fatal(err)
			}
			if err := s.append("original-run", *f); err != nil {
				t.Fatal(err)
			}
			var recovered atomic.Bool
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var b batch
				if json.NewDecoder(r.Body).Decode(&b) != nil || b.SourceRunID != "original-run" ||
					len(b.Fills) != 1 || b.Fills[0].TradeID != f.TradeID {
					t.Error("wrong fill submitted on replay")
				}
				if recovered.Load() {
					fmt.Fprint(w, `{"results":[{"status":"inserted","reason":null}]}`)
				} else {
					fmt.Fprintf(w, `{"results":[{"status":"rejected","reason":%q}]}`, reason)
				}
			}))
			defer server.Close()
			d := delivery{client: directClient(time.Second), endpoint: server.URL + ingestPath}
			log := slog.New(slog.NewTextHandler(io.Discard, nil))
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			runCtx, stop := context.WithCancel(ctx)
			defer stop()
			done := make(chan error, 1)
			go func(active *spool) { done <- d.run(runCtx, active, log, time.Now) }(s)
			eventually(t, ctx, func() bool {
				_, err := os.Stat(filepath.Join(s.dir, "cursor"))
				return err == nil
			})
			stop()
			if err := <-done; err != nil {
				t.Fatal(err)
			}
			s.journal.Close()
			s, err = openSpool(dir, fingerprint)
			if err != nil {
				t.Fatal(err)
			}
			defer s.journal.Close()
			b, _, _, err := s.next()
			if err != nil || len(b.Fills) != 0 {
				t.Fatalf("retryable fill pinned the main cursor: %v, %v", b, err)
			}
			retryDir := filepath.Join(s.dir, "retry")
			files, err := os.ReadDir(retryDir)
			if err != nil || len(files) != 1 {
				t.Fatalf("retry queue not durable: %v, %v", files, err)
			}
			recovered.Store(true)
			if err := d.retryPass(ctx, s, log); err != nil {
				t.Fatal(err)
			}
			files, err = os.ReadDir(retryDir)
			if err != nil || len(files) != 0 {
				t.Fatalf("acknowledged retry still pending: %v, %v", files, err)
			}
		})
	}
}

func TestFeeFreeUSDMReachesAT(t *testing.T) {
	raw := bytes.Replace(fixture(t, "usdm-trade"), []byte(`"N":"USDT","n":"0.00396400",`), nil, 1)
	f, err := parseFrame(usdm, raw, sha([]byte("fixture")), time.Now())
	if err != nil || f == nil {
		t.Fatalf("missing fee-free fill: %v", err)
	}
	at := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var b batch
		if json.NewDecoder(r.Body).Decode(&b) != nil || len(b.Fills) != 1 ||
			b.Fills[0].Commission != "0" || b.Fills[0].CommissionAsset != "NONE" {
			http.Error(w, "invalid fee-free item", http.StatusBadRequest)
			return
		}
		fmt.Fprint(w, `{"results":[{"status":"inserted","reason":null}]}`)
	}))
	defer at.Close()
	d := delivery{client: directClient(time.Second), endpoint: at.URL + ingestPath}
	if _, err := d.send(context.Background(), batch{SourceRunID: "fixture", Fills: []fill{*f}}); err != nil {
		t.Fatalf("fee-free fill rejected by fake AT: %v", err)
	}
}

func TestRetryableRejectionDoesNotBlockFollowingBatch(t *testing.T) {
	dir, fingerprint := t.TempDir(), sha([]byte("fixture"))
	s, err := openSpool(dir, fingerprint)
	if err != nil {
		t.Fatal(err)
	}
	defer s.journal.Close()
	f, err := parseFrame(usdm, fixture(t, "usdm-trade"), fingerprint, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	if err := s.append("blocked", *f); err != nil {
		t.Fatal(err)
	}
	f.Product = spot
	if err := s.append("later", *f); err != nil {
		t.Fatal(err)
	}
	later := make(chan struct{}, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		var b batch
		if json.NewDecoder(req.Body).Decode(&b) != nil {
			t.Error("invalid request")
			return
		}
		if b.SourceRunID == "blocked" {
			fmt.Fprint(w, `{"results":[{"status":"rejected","reason":"attribution_pending"}]}`)
			return
		}
		fmt.Fprint(w, `{"results":[{"status":"inserted","reason":null}]}`)
		select {
		case later <- struct{}{}:
		default:
		}
	}))
	defer server.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	done := make(chan error, 1)
	d := delivery{client: directClient(time.Second), endpoint: server.URL + ingestPath}
	go func() { done <- d.run(ctx, s, slog.New(slog.NewTextHandler(io.Discard, nil)), time.Now) }()
	defer func() {
		cancel()
		if err := <-done; err != nil {
			t.Error(err)
		}
	}()
	select {
	case <-later:
	case <-ctx.Done():
		t.Fatal("the later batch never reached AT while attribution was pending")
	}
}

func TestFingerprintMismatchStopsAndPreservesSpool(t *testing.T) {
	dir, fingerprint := t.TempDir(), sha([]byte("wrong alias"))
	s, err := openSpool(dir, fingerprint)
	if err != nil {
		t.Fatal(err)
	}
	defer s.journal.Close()
	f, err := parseFrame(usdm, fixture(t, "usdm-trade"), fingerprint, time.Now())
	if err != nil || s.append("fixture", *f) != nil {
		t.Fatal("failed to prepare spool")
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		fmt.Fprint(w, `{"results":[{"status":"rejected","reason":"account_fingerprint_mismatch"}]}`)
	}))
	defer server.Close()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	d := delivery{client: directClient(time.Second), endpoint: server.URL + ingestPath}
	err = d.run(ctx, s, slog.New(slog.NewTextHandler(io.Discard, nil)), time.Now)
	if err == nil || !strings.Contains(err.Error(), "account_fingerprint_mismatch") {
		t.Fatalf("expected a distinct configuration failure, got %v", err)
	}
	b, _, _, err := s.next()
	if err != nil || len(b.Fills) != 1 {
		t.Fatalf("mismatched fill was lost: %v", err)
	}
}
