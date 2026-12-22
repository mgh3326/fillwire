package binancefills

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"
)

// retrySpool opens an empty spool with a retry queue for the fixture account.
func retrySpool(t *testing.T) (*spool, string) {
	t.Helper()
	s, err := openSpool(t.TempDir(), sha([]byte("fixture")))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.journal.Close() })
	dir := filepath.Join(s.dir, "retry")
	if err := os.Mkdir(dir, 0700); err != nil {
		t.Fatal(err)
	}
	return s, dir
}

func writeFile(t *testing.T, path string, raw []byte) {
	t.Helper()
	if err := os.WriteFile(path, raw, 0600); err != nil {
		t.Fatal(err)
	}
}

func wantFile(t *testing.T, path string, want []byte) {
	t.Helper()
	got, err := os.ReadFile(path)
	if err != nil || !bytes.Equal(got, want) {
		t.Fatalf("%s: got %q, %v; want %q", path, got, err, want)
	}
}

// unsent is a delivery that fails the test if it is asked to send anything.
func unsent(t *testing.T) delivery {
	client := directClient(time.Second)
	client.Transport = roundTripper(func(*http.Request) (*http.Response, error) {
		t.Error("a retry file that cannot be used was sent")
		return nil, errors.New("unexpected request")
	})
	return delivery{client: client, endpoint: "http://127.0.0.1" + ingestPath}
}

func TestCorruptRetryFileDoesNotStopOthers(t *testing.T) {
	s, dir := retrySpool(t)
	f, err := parseFrame(spot, fixture(t, "spot-trade"), s.fingerprint, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	good := func(runID string) []byte {
		raw, err := json.Marshal(batch{SourceRunID: runID, Fills: []fill{*f}})
		if err != nil {
			t.Fatal(err)
		}
		return raw
	}
	corrupt := []byte(`{"source_run_id":"secret-content","fills":[`)
	writeFile(t, filepath.Join(dir, "a.json"), good("first"))
	writeFile(t, filepath.Join(dir, "b.json"), corrupt)
	writeFile(t, filepath.Join(dir, "c.json"), good("last"))
	modified := time.Date(2026, 12, 14, 3, 4, 5, 0, time.UTC)
	if err := os.Chtimes(filepath.Join(dir, "b.json"), modified, modified); err != nil {
		t.Fatal(err)
	}

	sent := make(chan string, 10)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		var b batch
		if json.NewDecoder(req.Body).Decode(&b) != nil {
			t.Error("invalid request")
			return
		}
		fmt.Fprint(w, `{"results":[{"status":"inserted","reason":null}]}`)
		sent <- b.SourceRunID
	}))
	defer server.Close()
	d := delivery{client: directClient(time.Second), endpoint: server.URL + ingestPath}
	var logs bytes.Buffer
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	runCtx, stop := context.WithCancel(ctx)
	defer stop()
	done := make(chan error, 1)
	go func() { done <- d.runRetries(runCtx, s, slog.New(slog.NewTextHandler(&logs, nil))) }()

	var runs []string
	for len(runs) < 2 {
		select {
		case run := <-sent:
			runs = append(runs, run)
		case err := <-done:
			t.Fatalf("retry run stopped after %v: %v", runs, err)
		case <-ctx.Done():
			t.Fatalf("good retry files not sent: %v", runs)
		}
	}
	eventually(t, ctx, func() bool {
		select {
		case err := <-done:
			t.Fatalf("retry run stopped: %v", err)
		default:
		}
		files, err := os.ReadDir(dir)
		return err == nil && len(files) == 0
	})
	stop()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	slices.Sort(runs)
	if !slices.Equal(runs, []string{"first", "last"}) {
		t.Fatalf("sent runs = %v", runs)
	}
	wantFile(t, filepath.Join(s.dir, "retry-corrupt", "b.json"), corrupt)

	raw, err := os.ReadFile(filepath.Join(s.dir, "gaps.jsonl"))
	if err != nil || bytes.Count(raw, []byte{'\n'}) != 1 {
		t.Fatalf("want one gap line: %q, %v", raw, err)
	}
	want := fmt.Sprintf(`{"account_fingerprint":%q,"from":null,"to":"2026-12-14T03:04:05Z","reason":"retry_corrupt"}`+"\n", s.fingerprint)
	if string(raw) != want {
		t.Fatalf("gap line = %s want %s", raw, want)
	}
	var errorLines []string
	for _, line := range strings.Split(logs.String(), "\n") {
		if strings.Contains(line, "level=ERROR") {
			errorLines = append(errorLines, line)
		}
	}
	if len(errorLines) != 1 || !strings.Contains(errorLines[0], "file=b.json") ||
		!strings.Contains(errorLines[0], "bytes="+strconv.Itoa(len(corrupt))) ||
		strings.Contains(logs.String(), "secret-content") {
		t.Fatalf("want one error log with the file and size only: %s", logs.String())
	}
}

func TestUnusableRetryFile(t *testing.T) {
	tooMany, err := json.Marshal(batch{SourceRunID: "fixture", Fills: make([]fill, batchSize+1)})
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name string
		raw  []byte // nil makes a file that cannot be read.
	}{
		{"invalid JSON", []byte("{")},
		{"empty", []byte{}},
		{"no source_run_id", []byte(`{"fills":[{}]}`)},
		{"no fills", []byte(`{"source_run_id":"fixture","fills":[]}`)},
		{"too many fills", tooMany},
		{"unreadable", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, dir := retrySpool(t)
			path := filepath.Join(dir, "x.json")
			if tc.raw == nil {
				// A link to itself fails to read even when tests run as root.
				if err := os.Symlink("x.json", path); err != nil {
					t.Fatal(err)
				}
			} else {
				writeFile(t, path, tc.raw)
			}
			err := unsent(t).retryPass(context.Background(), s, slog.New(slog.NewTextHandler(io.Discard, nil)))
			aside := filepath.Join(s.dir, "retry-corrupt", "x.json")
			if tc.raw == nil {
				if !errors.Is(err, errSpool) {
					t.Fatalf("unreadable file: %v, want errSpool", err)
				}
				if _, err := os.Lstat(path); err != nil {
					t.Fatalf("unreadable file moved: %v", err)
				}
				if _, err := os.Lstat(aside); !os.IsNotExist(err) {
					t.Fatalf("unreadable file quarantined: %v", err)
				}
				if hasReason(t, s.dir, "retry_corrupt") {
					t.Fatal("unreadable file recorded as corrupt")
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			wantFile(t, aside, tc.raw)
			if _, err := os.Lstat(path); !os.IsNotExist(err) {
				t.Fatalf("corrupt file still queued: %v", err)
			}
			if !hasReason(t, s.dir, "retry_corrupt") {
				t.Fatal("missing retry_corrupt gap")
			}
		})
	}
}

func hasReason(t *testing.T, dir, reason string) bool {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join(dir, "gaps.jsonl"))
	if err != nil && !os.IsNotExist(err) {
		t.Fatal(err)
	}
	return bytes.Contains(raw, []byte(`"reason":"`+reason+`"`))
}

func TestCorruptRetryFileStaysWhenItCannotBeSetAside(t *testing.T) {
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	t.Run("gap write fails", func(t *testing.T) {
		s, dir := retrySpool(t)
		path := filepath.Join(dir, "x.json")
		writeFile(t, path, []byte("{"))
		if err := os.Mkdir(filepath.Join(s.dir, "gaps.jsonl"), 0700); err != nil {
			t.Fatal(err)
		}
		if err := unsent(t).retryPass(context.Background(), s, log); !errors.Is(err, errSpool) {
			t.Fatalf("got %v, want errSpool", err)
		}
		wantFile(t, path, []byte("{"))
		if _, err := os.Lstat(filepath.Join(s.dir, "retry-corrupt", "x.json")); !os.IsNotExist(err) {
			t.Fatalf("file moved without a gap line: %v", err)
		}
	})
	t.Run("rename fails", func(t *testing.T) {
		if os.Geteuid() == 0 {
			t.Skip("root can rename into a read-only directory")
		}
		s, dir := retrySpool(t)
		path := filepath.Join(dir, "x.json")
		writeFile(t, path, []byte("{"))
		aside := filepath.Join(s.dir, "retry-corrupt")
		if err := os.Mkdir(aside, 0500); err != nil {
			t.Fatal(err)
		}
		if err := unsent(t).retryPass(context.Background(), s, log); !errors.Is(err, errSpool) {
			t.Fatalf("got %v, want errSpool", err)
		}
		wantFile(t, path, []byte("{"))
		if !hasReason(t, s.dir, "retry_corrupt") {
			t.Fatal("the gap line must be written before the rename")
		}
	})
}

func TestCorruptRetryFileKeepsEarlierQuarantine(t *testing.T) {
	s, dir := retrySpool(t)
	aside := filepath.Join(s.dir, "retry-corrupt")
	if err := os.Mkdir(aside, 0700); err != nil {
		t.Fatal(err)
	}
	writeFile(t, filepath.Join(aside, "x.json"), []byte("earlier"))
	writeFile(t, filepath.Join(aside, "x.json.1"), []byte("second"))
	writeFile(t, filepath.Join(dir, "x.json"), []byte("latest"))
	if err := unsent(t).retryPass(context.Background(), s, slog.New(slog.NewTextHandler(io.Discard, nil))); err != nil {
		t.Fatal(err)
	}
	wantFile(t, filepath.Join(aside, "x.json"), []byte("earlier"))
	wantFile(t, filepath.Join(aside, "x.json.1"), []byte("second"))
	wantFile(t, filepath.Join(aside, "x.json.2"), []byte("latest"))
}
