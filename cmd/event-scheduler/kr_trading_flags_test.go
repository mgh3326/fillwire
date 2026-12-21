package main

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/mgh3326/fillwire/internal/krtradingflags"
)

type fixtureFetcher struct {
	zips  map[string][]byte
	naver []byte
}

func (f *fixtureFetcher) KISMasterZip(_ context.Context, zipName string) ([]byte, error) {
	return f.zips[zipName], nil
}

func (f *fixtureFetcher) NaverStatus(_ context.Context, _ int) ([]byte, error) {
	return f.naver, nil
}

func newFixtureFetcher(t *testing.T) *fixtureFetcher {
	t.Helper()
	read := func(name string) []byte {
		data, err := os.ReadFile(filepath.Join("..", "..", "internal", "krtradingflags", "testdata", name))
		if err != nil {
			t.Fatal(err)
		}
		return data
	}
	return &fixtureFetcher{
		zips: map[string][]byte{
			krtradingflags.KOSPIZipName:  read(krtradingflags.KOSPIZipName),
			krtradingflags.KOSDAQZipName: read(krtradingflags.KOSDAQZipName),
		},
		naver: read("naver_management_sample.json"),
	}
}

func TestKRTradingFlagsCLIDefaultsToDryRunAndPrintsRows(t *testing.T) {
	// A poison writer DSN proves the dry run never opens a database: any
	// connection attempt to it would fail.
	t.Setenv("AT_MARKETDATA_WRITER_DSN", "postgres://poison@127.0.0.1:1/never?sslmode=disable")
	for _, source := range []string{"kis-master", "naver-intraday"} {
		var stdout, stderr bytes.Buffer
		code := runKRTradingFlags(context.Background(), []string{"-source", source}, &stdout, &stderr, newFixtureFetcher(t))
		if code != exitOK {
			t.Fatalf("%s: code %d stderr %s", source, code, stderr.String())
		}
		var summary krtradingflags.Summary
		if err := json.Unmarshal(stdout.Bytes(), &summary); err != nil {
			t.Fatalf("%s: stdout is not a summary: %v", source, err)
		}
		if !summary.DryRun || summary.Write != nil {
			t.Fatalf("%s: summary %+v", source, summary)
		}
		if len(summary.Rows) == 0 || len(summary.Rows) != summary.Observations {
			t.Fatalf("%s: rows %d observations %d", source, len(summary.Rows), summary.Observations)
		}
	}
}

func TestKRTradingFlagsCLIEmptyNaverDryRunPrintsRowsArray(t *testing.T) {
	fetcher := newFixtureFetcher(t)
	fetcher.naver = []byte(`[]`)
	var stdout, stderr bytes.Buffer
	code := runKRTradingFlags(context.Background(), []string{"-source", "naver-intraday"}, &stdout, &stderr, fetcher)
	if code != exitOK {
		t.Fatalf("code %d stderr %s", code, stderr.String())
	}
	var decoded map[string]json.RawMessage
	if err := json.Unmarshal(stdout.Bytes(), &decoded); err != nil {
		t.Fatal(err)
	}
	if string(decoded["rows"]) != "[]" || string(decoded["source"]) != `"naver_intraday"` {
		t.Fatalf("stdout %s", stdout.String())
	}
}

func TestWarnOutsideWindowSurfacesOutOfWindowCapture(t *testing.T) {
	report := krtradingflags.CompareReport{
		Window: krtradingflags.CompareWindow{
			From: time.Date(2026, 12, 21, 7, 0, 0, 0, time.UTC),
			To:   time.Date(2026, 12, 21, 8, 0, 0, 0, time.UTC),
		},
		CandidateOutsideWindow: 3,
		ReferenceOutsideWindow: 1,
	}
	var stderr bytes.Buffer
	warnOutsideWindow(&stderr, report)
	text := stderr.String()
	if !strings.Contains(text, "3 candidate rows are outside the compare window [2026-12-21T07:00:00Z, 2026-12-21T08:00:00Z)") ||
		!strings.Contains(text, "1 reference rows are outside the compare window") {
		t.Fatalf("stderr %q", text)
	}
	stderr.Reset()
	warnOutsideWindow(&stderr, krtradingflags.CompareReport{Window: report.Window})
	if stderr.Len() != 0 {
		t.Fatalf("quiet report warned %q", stderr.String())
	}
	captureAt := time.Date(2026, 12, 21, 12, 13, 0, 0, time.UTC)
	stderr.Reset()
	warnOutsideWindow(&stderr, krtradingflags.CompareReport{
		Window:                        report.Window,
		CandidateCaptureAt:            &captureAt,
		CandidateCaptureOutsideWindow: true,
	})
	if !strings.Contains(stderr.String(), "candidate capture at 2026-12-21T12:13:00Z is outside the compare window") {
		t.Fatalf("out-of-window empty capture stderr %q", stderr.String())
	}
	stderr.Reset()
	warnOutsideWindow(&stderr, krtradingflags.CompareReport{
		Window:                        report.Window,
		CandidateOutsideWindow:        2,
		CandidateCaptureAt:            &captureAt,
		CandidateCaptureOutsideWindow: true,
	})
	if strings.Contains(stderr.String(), "candidate capture at") {
		t.Fatalf("row-count warning duplicated as capture warning %q", stderr.String())
	}
}

func TestKRTradingFlagsCLIKISMasterWriteRequiresMorningWindow(t *testing.T) {
	original := cliNow
	defer func() { cliNow = original }()
	missing := filepath.Join(t.TempDir(), "missing.toml")

	// 10:30 KST Monday: refused before reading config.
	cliNow = func() time.Time { return time.Date(2026, 12, 21, 1, 30, 0, 0, time.UTC) }
	var stdout, stderr bytes.Buffer
	if code := runKRTradingFlags(context.Background(), []string{"-source", "kis-master", "-write", "-config", missing}, &stdout, &stderr, newFixtureFetcher(t)); code != exitFailed || !strings.Contains(stderr.String(), "07:00-07:59 KST") {
		t.Fatalf("outside-window write code %d stderr %s", code, stderr.String())
	}
	// The dry run stays available outside the window.
	stdout.Reset()
	stderr.Reset()
	if code := runKRTradingFlags(context.Background(), []string{"-source", "kis-master"}, &stdout, &stderr, newFixtureFetcher(t)); code != exitOK {
		t.Fatalf("dry run outside window code %d stderr %s", code, stderr.String())
	}

	// 07:30 KST Monday: the gate passes and the missing config is reached.
	cliNow = func() time.Time { return time.Date(2026, 12, 20, 22, 30, 0, 0, time.UTC) }
	stdout.Reset()
	stderr.Reset()
	if code := runKRTradingFlags(context.Background(), []string{"-source", "kis-master", "-write", "-config", missing}, &stdout, &stderr, newFixtureFetcher(t)); code != exitConfiguration {
		t.Fatalf("in-window write config code %d stderr %s", code, stderr.String())
	}

	// Sunday 07:30 KST is outside the weekday window.
	cliNow = func() time.Time { return time.Date(2026, 12, 19, 22, 30, 0, 0, time.UTC) }
	stdout.Reset()
	stderr.Reset()
	if code := runKRTradingFlags(context.Background(), []string{"-source", "kis-master", "-write", "-config", missing}, &stdout, &stderr, newFixtureFetcher(t)); code != exitFailed {
		t.Fatalf("weekend write code %d stderr %s", code, stderr.String())
	}
}

func TestKRTradingFlagsCLIWriteNeedsConfigAndWriterDSN(t *testing.T) {
	var stdout, stderr bytes.Buffer
	missing := filepath.Join(t.TempDir(), "missing.toml")
	if code := runKRTradingFlags(context.Background(), []string{"-source", "naver-intraday", "-write", "-config", missing}, &stdout, &stderr, newFixtureFetcher(t)); code != exitConfiguration {
		t.Fatalf("missing config code %d", code)
	}
	path := filepath.Join(t.TempDir(), "event-scheduler.toml")
	if err := os.WriteFile(path, []byte("writer_dsn_env = \"TEST_FLAGS_WRITER_DSN\"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("TEST_FLAGS_WRITER_DSN", "")
	if code := runKRTradingFlags(context.Background(), []string{"-source", "naver-intraday", "-write", "-config", path}, &stdout, &stderr, newFixtureFetcher(t)); code != exitConfiguration {
		t.Fatalf("missing writer DSN code %d", code)
	}
}

func TestKRTradingFlagsCLIUsage(t *testing.T) {
	cases := [][]string{
		{},
		{"-source", "other"},
		{"-source", "naver-intraday", "-page-size", "0"},
		{"-source", "naver-intraday", "-page-size", "1001"},
		{"-source", "naver-intraday", "extra"},
	}
	for _, args := range cases {
		var stdout, stderr bytes.Buffer
		if code := runKRTradingFlags(context.Background(), args, &stdout, &stderr, newFixtureFetcher(t)); code != exitUsage {
			t.Errorf("args %v: code %d", args, code)
		}
	}
}

func TestCompareFlagsCLIUsageAndConfiguration(t *testing.T) {
	var stdout, stderr bytes.Buffer
	usageCases := [][]string{
		{},
		{"-from", "bad", "-to", "2026-12-21T08:00:00Z", "-python-dsn-env", "P", "-go-dsn-env", "G"},
		{"-from", "2026-12-21T08:00:00Z", "-to", "2026-12-21T07:00:00Z", "-python-dsn-env", "P", "-go-dsn-env", "G"},
		{"-from", "2026-12-21T07:00:00Z", "-to", "2026-12-21T08:00:00Z", "-python-dsn-env", "P"},
		{"-from", "2026-12-21T07:00:00Z", "-to", "2026-12-21T08:00:00Z", "-python-dsn-env", "P", "-go-dsn-env", "G", "-dry-run-file", "x.json"},
		{"-from", "2026-12-21T07:00:00Z", "-to", "2026-12-21T08:00:00Z", "-python-dsn-env", "P", "-go-dsn-env", "G", "-sources", "unknown"},
	}
	for _, args := range usageCases {
		if code := runCompareFlags(context.Background(), args, &stdout, &stderr); code != exitUsage {
			t.Errorf("args %v: code %d", args, code)
		}
	}
	t.Setenv("TEST_FLAGS_PYTHON_DSN", "")
	t.Setenv("TEST_FLAGS_GO_DSN", "")
	if code := runCompareFlags(context.Background(), []string{"-from", "2026-12-21T07:00:00Z", "-to", "2026-12-21T08:00:00Z",
		"-python-dsn-env", "TEST_FLAGS_PYTHON_DSN", "-go-dsn-env", "TEST_FLAGS_GO_DSN"}, &stdout, &stderr); code != exitConfiguration {
		t.Fatalf("missing python DSN code %d", code)
	}
}

func TestKRTradingFlagsDefaultOffConfigDoesNotRequireDSNs(t *testing.T) {
	// Poison DSNs: any connection or write attempt would fail, so exit 0
	// proves no database is opened with both sources disabled.
	t.Setenv("AT_MARKETDATA_WRITER_DSN", "postgres://poison@127.0.0.1:1/never?sslmode=disable")
	t.Setenv("FILLWIRE_EVENT_SCHEDULER_DSN", "postgres://poison@127.0.0.1:1/never?sslmode=disable")
	dir := t.TempDir()
	path := filepath.Join(dir, "event-scheduler.toml")
	contents := `health_listen = "127.0.0.1:0"

[sources.kr_trading_flags_kis_master]
enabled = false

[sources.kr_trading_flags_naver_intraday]
enabled = false
`
	if err := os.WriteFile(path, []byte(contents), 0o600); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	var stdout, stderr bytes.Buffer
	if code := run(ctx, []string{"-config", path}, &stdout, &stderr); code != exitOK {
		t.Fatalf("default-off flags config code %d stderr %s", code, stderr.String())
	}
}

func TestKRTradingFlagsEnabledNeedsCheckpointDSNAndFailsClosed(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "event-scheduler.toml")
	contents := `health_listen = "127.0.0.1:0"
checkpoint_dsn_env = "TEST_FLAGS_UNSET_CHECKPOINT_DSN"

[sources.kr_trading_flags_naver_intraday]
enabled = true
`
	if err := os.WriteFile(path, []byte(contents), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("TEST_FLAGS_UNSET_CHECKPOINT_DSN", "")
	var stdout, stderr bytes.Buffer
	if code := run(context.Background(), []string{"-config", path}, &stdout, &stderr); code != exitConfiguration {
		t.Fatalf("enabled flags without DSN code %d stderr %s", code, stderr.String())
	}
}
