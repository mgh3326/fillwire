package main

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/mgh3326/fillwire/internal/eventscheduler"
	"github.com/mgh3326/fillwire/internal/investorflow"
	"github.com/mgh3326/fillwire/internal/krmovers"
	"github.com/mgh3326/fillwire/internal/krnews"
)

func TestDefaultOffConfigServesAndStops(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "event-scheduler.toml")
	if err := os.WriteFile(path, []byte(`health_listen = "127.0.0.1:0"`+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	var stdout, stderr bytes.Buffer
	code := run(ctx, []string{"-config", path}, &stdout, &stderr)
	if code != exitOK {
		t.Fatalf("code %d stderr %s", code, stderr.String())
	}
}

func TestKRXDefaultOffBuildsNoProviderOrDatabaseWriter(t *testing.T) {
	cfg, err := eventscheduler.ParseConfig(nil)
	if err != nil {
		t.Fatal(err)
	}
	scheduler, cleanup, code := buildScheduler(context.Background(), cfg, nil, io.Discard)
	if code != exitOK || scheduler == nil || scheduler.KRXOfficialDaily != nil {
		t.Fatalf("code=%d source=%v", code, scheduler)
	}
	cleanup()
}

func TestKRInvestorFlowDefaultOffBuildsNoProviderOrDatabaseWriter(t *testing.T) {
	cfg, err := eventscheduler.ParseConfig(nil)
	if err != nil {
		t.Fatal(err)
	}
	scheduler, cleanup, code := buildScheduler(context.Background(), cfg, nil, io.Discard)
	if code != exitOK || scheduler == nil || scheduler.KRInvestorFlow != nil {
		t.Fatalf("code=%d source=%v", code, scheduler)
	}
	cleanup()
}

func TestUSMoversWriterExitDistinguishesConfigurationFromOutage(t *testing.T) {
	if got := usMoversWriterExit(krmovers.ErrDSN); got != exitConfiguration {
		t.Fatalf("DSN refusal exit=%d", got)
	}
	if got := usMoversWriterExit(krmovers.ErrWrongRole); got != exitConfiguration {
		t.Fatalf("role refusal exit=%d", got)
	}
	if got := usMoversWriterExit(errors.New("temporary database outage")); got != exitFailed {
		t.Fatalf("transient error exit=%d", got)
	}
}

func TestWriterOpenExitIsSharedBySourcesAndCompareCommands(t *testing.T) {
	if writerOpenExit(krmovers.ErrDSN) != exitConfiguration || writerOpenExit(krmovers.ErrWrongRole) != exitConfiguration {
		t.Fatal("invalid writer configuration did not map to exit 78")
	}
	if writerOpenExit(errors.New("connection refused")) != exitFailed {
		t.Fatal("database outage did not map to exit 1")
	}
}

func TestCompareIdentityExitSeparatesRefusalFromReadFailure(t *testing.T) {
	if compareIdentityExit(krnews.ErrSameDatabase) != exitConfiguration {
		t.Fatal("same-database refusal did not map to exit 78")
	}
	if compareIdentityExit(errors.New("identity query failed")) != exitFailed {
		t.Fatal("identity query failure did not map to exit 1")
	}
}

func TestInvestorFlowCompareIgnoresRunReceiptAndDatabaseNumericScale(t *testing.T) {
	a := investorFlowCompareRow(1.2735049, "2026-12-21T08:00:00Z")
	b := investorFlowCompareRow(1.2735, "2026-12-21T09:00:00Z")
	if !sameInvestorFlowPayload(a, b) {
		t.Fatal("same payload differed on receipt time or numeric scale")
	}
	changed := investorFlowCompareRow(1.2735, "2026-12-21T09:00:00Z")
	net := int64(2)
	changed.ForeignNet = &net
	if sameInvestorFlowPayload(a, changed) {
		t.Fatal("different payload compared equal")
	}
}

func TestInvestorFlowCompareUsesKSTTradingDatesAndRejectsCollapsedWindow(t *testing.T) {
	kstStart, kstEnd, err := investorFlowDateWindow("2026-11-24T00:00:00+09:00", "2026-11-25T00:00:00+09:00")
	if err != nil || kstStart != "2026-11-24" || kstEnd != "2026-11-25" {
		t.Fatalf("KST window=%s..%s err=%v", kstStart, kstEnd, err)
	}
	utcStart, utcEnd, err := investorFlowDateWindow("2026-11-23T15:00:00Z", "2026-11-24T15:00:00Z")
	if err != nil || utcStart != kstStart || utcEnd != kstEnd {
		t.Fatalf("equivalent UTC window=%s..%s err=%v", utcStart, utcEnd, err)
	}
	if _, _, err := investorFlowDateWindow("2026-11-24T09:00:00+09:00", "2026-11-24T17:00:00+09:00"); err == nil {
		t.Fatal("accepted a window with no full KST trading date")
	}
}

func TestInvestorFlowCompareMarksEmptyCoverageInconclusive(t *testing.T) {
	for _, counts := range [][2]int{{0, 0}, {1, 0}, {0, 1}} {
		summary := investorFlowCoverageSummary(counts[0], counts[1])
		if summary.Coverage != "inconclusive" {
			t.Fatalf("coverage for %v=%s", counts, summary.Coverage)
		}
	}
	if investorFlowCoverageSummary(1, 1).Coverage != "complete" {
		t.Fatal("nonempty compare did not report complete coverage")
	}
}

func investorFlowCompareRow(rate float64, collectedAt string) investorflow.Row {
	parsed, _ := time.Parse(time.RFC3339, collectedAt)
	net := int64(1)
	return investorflow.Row{Market: "kr", Symbol: "005930", SnapshotDate: time.Date(2026, 12, 21, 0, 0, 0, 0, time.UTC), ForeignNet: &net, ChangeRate: &rate, Source: "naver_finance", CollectedAt: parsed}
}

func TestCompareNewsBadDSNAndUnreachableHostExitCodes(t *testing.T) {
	args := []string{"compare-news", "-from", "2026-12-21T00:00:00Z", "-to", "2026-12-22T00:00:00Z", "-python-dsn-env", "TEST_PY_DSN", "-go-dsn-env", "TEST_GO_DSN", "-role", "read_only", "-timeout", "1s"}
	var stdout, stderr bytes.Buffer
	t.Setenv("TEST_PY_DSN", "not a valid dsn")
	t.Setenv("TEST_GO_DSN", "not used")
	if code := run(context.Background(), args, &stdout, &stderr); code != exitConfiguration {
		t.Fatalf("bad DSN code=%d stderr=%s", code, stderr.String())
	}
	t.Setenv("TEST_PY_DSN", "postgres://test:test@127.0.0.1:1/test?sslmode=disable&connect_timeout=1")
	if code := run(context.Background(), args, &stdout, &stderr); code != exitFailed {
		t.Fatalf("unreachable host code=%d stderr=%s", code, stderr.String())
	}
}

func TestInvalidConfigAndUsageExitCodes(t *testing.T) {
	dir := t.TempDir()
	badConfig := filepath.Join(dir, "bad.toml")
	if err := os.WriteFile(badConfig, []byte("unknown = true\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	var stdout, stderr bytes.Buffer
	if code := run(context.Background(), []string{"-config", badConfig}, &stdout, &stderr); code != exitConfiguration {
		t.Fatalf("bad config code %d", code)
	}
	if code := run(context.Background(), []string{"-unknown"}, &stdout, &stderr); code != exitUsage {
		t.Fatalf("bad flag code %d", code)
	}
	if code := run(context.Background(), []string{"-h"}, &stdout, &stderr); code != exitOK || !strings.Contains(stdout.String(), "event-scheduler") {
		t.Fatalf("help code %d stdout %q", code, stdout.String())
	}
	if code := run(context.Background(), []string{"compare", "-from", "bad"}, &stdout, &stderr); code != exitUsage {
		t.Fatalf("compare usage code %d", code)
	}
	if code := run(context.Background(), []string{"compare-news", "-from", "2026-12-21T00:00:00+09:00", "-to", "2026-12-22T00:00:00+09:00", "-python-dsn-env", "PY_DSN", "-go-dsn-env", "GO_DSN"}, &stdout, &stderr); code != exitUsage {
		t.Fatalf("compare-news without read-only role code %d", code)
	}
	t.Setenv("TEST_UNSET_PYTHON_DSN", "")
	t.Setenv("TEST_UNSET_GO_DSN", "")
	if code := run(context.Background(), []string{"compare", "-from", "2026-12-21T00:00:00Z", "-to", "2026-12-22T00:00:00Z",
		"-python-dsn-env", "TEST_UNSET_PYTHON_DSN", "-go-dsn-env", "TEST_UNSET_GO_DSN"}, &stdout, &stderr); code != exitConfiguration {
		t.Fatalf("missing dsn code %d stderr %s", code, stderr.String())
	}
}
