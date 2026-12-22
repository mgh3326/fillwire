package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mgh3326/fillwire/internal/eventscheduler"
	"github.com/mgh3326/fillwire/internal/fnguide"
	"github.com/mgh3326/fillwire/internal/investorflow"
	"github.com/mgh3326/fillwire/internal/krmovers"
	"github.com/mgh3326/fillwire/internal/krnews"
	"github.com/mgh3326/fillwire/internal/krtradingflags"
	"github.com/mgh3326/fillwire/internal/naverbudget"
	"github.com/mgh3326/fillwire/internal/naverdisclosures"
	"github.com/mgh3326/fillwire/internal/naverresearch"
	"github.com/mgh3326/fillwire/internal/tosssymbolmaster"
)

func TestDefaultOffConfigServesAndStops(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "event-scheduler.toml")
	var targetRequests atomic.Int32
	targets := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		targetRequests.Add(1)
		http.Error(w, "unexpected request", http.StatusInternalServerError)
	}))
	defer targets.Close()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := listener.Addr().String()
	listener.Close()
	if err := os.WriteFile(path, []byte("health_listen = \""+addr+"\"\nkr_targets_url = \""+targets.URL+"\"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("AT_MARKETDATA_WRITER_DSN", "")
	t.Setenv("RESEARCH_MINUTES_INGEST_TOKEN", "test-token")
	t.Setenv("FILLWIRE_EVENT_SCHEDULER_DSN", "")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var stdout, stderr bytes.Buffer
	done := make(chan int, 1)
	go func() { done <- run(ctx, []string{"-config", path}, &stdout, &stderr) }()
	client := &http.Client{Timeout: time.Second}
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		response, err := client.Get("http://" + addr + "/healthz")
		if err == nil {
			var health struct {
				Sources map[string]eventscheduler.SourceStatus `json:"sources"`
			}
			decodeErr := json.NewDecoder(response.Body).Decode(&health)
			response.Body.Close()
			if decodeErr != nil {
				t.Fatal(decodeErr)
			}
			if naver, ok := health.Sources[naverdisclosures.SourceName]; !ok || naver.Enabled || naver.State != "disabled" {
				t.Fatalf("Naver disclosure default status: %+v (present=%v)", naver, ok)
			}
			if response.StatusCode != http.StatusOK {
				t.Fatalf("health status=%d", response.StatusCode)
			}
			cancel()
			if code := <-done; code != exitOK {
				t.Fatalf("code %d stderr %s", code, stderr.String())
			}
			if targetRequests.Load() != 0 {
				t.Fatal("disabled sources requested KR targets")
			}
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	cancel()
	<-done
	t.Fatalf("health endpoint did not start: %s", stderr.String())
}

func TestDeployExampleParsesWithEverySourceDisabled(t *testing.T) {
	contents, err := os.ReadFile("../../deploy/systemd/event-scheduler.toml.example")
	if err != nil {
		t.Fatal(err)
	}
	cfg, err := eventscheduler.ParseConfig(contents)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.HealthListen != "127.0.0.1:8794" {
		t.Fatalf("deployment example health listen=%q", cfg.HealthListen)
	}
	if cfg.KISKSD.Enabled || cfg.KRMarketDaily.Enabled || cfg.DARTDaily.Enabled || cfg.FinnhubEarnings.Enabled ||
		cfg.CryptoNotices.Enabled || cfg.USMovers.Enabled || cfg.KRNews.Enabled || cfg.NaverDisclosures.Enabled || cfg.NaverResearch.Enabled ||
		cfg.KRXOfficialDaily.Enabled || cfg.KRUniverse.Enabled || cfg.USUniverse.Enabled || cfg.UpbitUniverse.Enabled ||
		cfg.KRTradingFlagsKISMaster.Enabled || cfg.KRTradingFlagsNaverIntraday.Enabled || cfg.KRInvestorFlow.Enabled ||
		cfg.FnGuideConsensus.Enabled || cfg.TossSymbolMaster.Enabled {
		t.Fatal("deployment example enables an event source")
	}
}

func TestCheckpointMigrationCommandDoesNotPrintDSN(t *testing.T) {
	const sentinel = "postgres://username:do-not-print@127.0.0.1:1/db"
	t.Setenv("FILLWIRE_EVENT_SCHEDULER_DSN", sentinel)
	var stdout, stderr bytes.Buffer
	if code := run(context.Background(), []string{"migrate"}, &stdout, &stderr); code != exitFailed {
		t.Fatalf("code=%d stdout=%q stderr=%q", code, stdout.String(), stderr.String())
	}
	if strings.Contains(stdout.String()+stderr.String(), sentinel) {
		t.Fatal("migration command printed the DSN")
	}
}

func TestTossWriterConnectionFailureRequestsRestartButGrantRefusalIsSourceLocal(t *testing.T) {
	if got := tossWriterOpenExit(errors.New("grant refusal")); got != exitOK {
		t.Fatalf("grant refusal exit=%d, want source-local disable", got)
	}
	if got := tossWriterOpenExit(errors.Join(errors.New("pool ping"), tosssymbolmaster.ErrWriterConnection)); got != exitFailed {
		t.Fatalf("connection outage exit=%d, want restartable failure", got)
	}
}

func TestTossProviderSetupFailureDisablesOnlyThatSource(t *testing.T) {
	disabled, code := tossSourceSetupDisposition(errors.New("gatewayd token config unavailable"))
	if !disabled || code != exitOK {
		t.Fatalf("disabled=%v process exit=%d, want source disabled and process running", disabled, code)
	}
}

func TestTossTokenSourceForwardsRejectedToken(t *testing.T) {
	fake := &fakeRejectedToken{}
	source := tossTokenSource{token: fake}
	if got, err := source.AccessToken(context.Background()); err != nil || got != "cached-token" {
		t.Fatalf("AccessToken() = %q, %v", got, err)
	}
	source.TokenRejected("cached-token")
	if fake.rejected != "cached-token" {
		t.Fatalf("rejected token=%q", fake.rejected)
	}
}

type fakeRejectedToken struct{ rejected string }

func (f *fakeRejectedToken) Token(context.Context) (string, error) { return "cached-token", nil }
func (f *fakeRejectedToken) TokenRejected(token string)            { f.rejected = token }

func TestNaverResearchAndIntradayClientsShareHostGate(t *testing.T) {
	research := naverresearch.NewHTTPClient()
	flags, err := krtradingflags.NewHTTPClient()
	if err != nil {
		t.Fatal(err)
	}
	if research.Gate != naverbudget.Default() || flags.Gate != naverbudget.Default() || research.Gate != flags.Gate {
		t.Fatal("stock.naver.com clients do not share the process gate")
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

func TestNaverResearchEnabledRequiresSchedulerDatabase(t *testing.T) {
	t.Setenv("FILLWIRE_EVENT_SCHEDULER_DSN", "")
	cfg, err := eventscheduler.ParseConfig([]byte("[sources.naver_research]\nenabled=true\n"))
	if err != nil {
		t.Fatal(err)
	}
	scheduler, cleanup, code := buildScheduler(context.Background(), cfg, nil, io.Discard)
	if code != exitConfiguration || scheduler != nil || cleanup != nil {
		t.Fatalf("code=%d scheduler=%v", code, scheduler)
	}
}

func TestNaverResearchDefaultOffDoesNotOpenWriterOrSchedulerDB(t *testing.T) {
	t.Setenv("AT_MARKETDATA_WRITER_DSN", "postgres://poison@127.0.0.1:1/never?sslmode=disable")
	t.Setenv("FILLWIRE_EVENT_SCHEDULER_DSN", "postgres://poison@127.0.0.1:1/never?sslmode=disable")
	cfg, err := eventscheduler.ParseConfig(nil)
	if err != nil {
		t.Fatal(err)
	}
	scheduler, cleanup, code := buildScheduler(context.Background(), cfg, nil, io.Discard)
	if code != exitOK || scheduler == nil || scheduler.NaverResearch != nil {
		t.Fatalf("code=%d source=%v", code, scheduler)
	}
	cleanup()
}

func TestFnGuideConsensusDefaultOffBuildsNoProviderOrDatabaseWriter(t *testing.T) {
	t.Setenv("AT_MARKETDATA_WRITER_DSN", "postgres://poison@127.0.0.1:1/never?sslmode=disable")
	t.Setenv("FILLWIRE_EVENT_SCHEDULER_DSN", "postgres://poison@127.0.0.1:1/never?sslmode=disable")
	cfg, err := eventscheduler.ParseConfig(nil)
	if err != nil {
		t.Fatal(err)
	}
	scheduler, cleanup, code := buildScheduler(context.Background(), cfg, nil, io.Discard)
	if code != exitOK || scheduler == nil || scheduler.FnGuideConsensus != nil {
		t.Fatalf("code=%d source=%v", code, scheduler)
	}
	cleanup()
}

func TestKRInvestorFlowDefaultOffBuildsNoProviderOrDatabaseWriter(t *testing.T) {
	t.Setenv("AT_MARKETDATA_WRITER_DSN", "postgres://poison@127.0.0.1:1/never?sslmode=disable")
	t.Setenv("FILLWIRE_EVENT_SCHEDULER_DSN", "postgres://poison@127.0.0.1:1/never?sslmode=disable")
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

func TestTossSymbolMasterDefaultOffDoesNotOpenWriterOrProvider(t *testing.T) {
	t.Setenv("AT_MARKETDATA_WRITER_DSN", "postgres://poison@127.0.0.1:1/never?sslmode=disable")
	t.Setenv("FILLWIRE_EVENT_SCHEDULER_DSN", "postgres://poison@127.0.0.1:1/never?sslmode=disable")
	cfg, err := eventscheduler.ParseConfig(nil)
	if err != nil {
		t.Fatal(err)
	}
	scheduler, cleanup, code := buildScheduler(context.Background(), cfg, nil, io.Discard)
	if code != exitOK || scheduler == nil || scheduler.TossSymbolMaster != nil {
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

func TestCompareResearchCommandReportsFixtureParity(t *testing.T) {
	at := time.Date(2026, 11, 27, 1, 0, 0, 0, time.UTC)
	report := naverresearch.Report{DedupKey: "naver_research:market:7", SourceReportID: "7", Source: "naver_research", Category: "market", Title: "fixture"}
	from, to := at.Add(-time.Hour), at.Add(time.Hour)
	baseline := from
	categories := map[string]bool{}
	for _, category := range naverresearch.Categories {
		categories[category] = true
	}
	observations := []naverresearch.Observation{}
	for slot := from; slot.Before(to); slot = slot.Add(30 * time.Minute) {
		observations = append(observations, naverresearch.Observation{At: slot, Categories: categories})
	}
	capture := naverresearch.Capture{Rows: []naverresearch.CapturedRow{{ReceivedAt: at, Report: report}}, BaselineBefore: &baseline, Observations: observations}
	data, err := json.Marshal(capture)
	if err != nil {
		t.Fatal(err)
	}
	refPath := filepath.Join(t.TempDir(), "at.json")
	candidatePath := filepath.Join(t.TempDir(), "fillwire.json")
	if err := os.WriteFile(refPath, data, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(candidatePath, data, 0o600); err != nil {
		t.Fatal(err)
	}
	args := []string{"-from", at.Add(-time.Hour).Format(time.RFC3339), "-to", at.Add(time.Hour).Format(time.RFC3339), "-reference-file", refPath, "-candidate-file", candidatePath}
	var stdout, stderr bytes.Buffer
	if code := runCompareResearch(context.Background(), args, &stdout, &stderr); code != exitOK {
		t.Fatalf("code=%d out=%s err=%s", code, stdout.String(), stderr.String())
	}
	if !strings.Contains(stdout.String(), `"parity":true`) || !strings.Contains(stdout.String(), `"reference_rows":1`) {
		t.Fatalf("output=%s", stdout.String())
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

func TestResearchCaptureAtomicWriteAndRejectsCorruptExistingFile(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "capture.json")
	old := []byte("{corrupt")
	if err := os.WriteFile(path, old, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := readResearchCaptureIfExists(path); err == nil {
		t.Fatal("corrupt capture accepted")
	}
	got, err := os.ReadFile(path)
	if err != nil || string(got) != string(old) {
		t.Fatalf("corrupt capture changed: %q err=%v", got, err)
	}
	if err := atomicWriteResearchCapture(path, []byte("{\"rows\":[]}\n")); err != nil {
		t.Fatal(err)
	}
	got, err = os.ReadFile(path)
	if err != nil || string(got) != "{\"rows\":[]}\n" {
		t.Fatalf("capture=%q err=%v", got, err)
	}
	entries, err := os.ReadDir(dir)
	if err != nil || len(entries) != 1 || entries[0].Name() != "capture.json" {
		t.Fatalf("entries=%v err=%v", entries, err)
	}
}

func TestFnGuideConsensusDryRunExitCodesMatchCollectorAttentionContract(t *testing.T) {
	if fnGuideConsensusDryRunExit(fnguide.Summary{}, nil) != exitOK {
		t.Fatal("clean dry run was not exit 0")
	}
	if fnGuideConsensusDryRunExit(fnguide.Summary{FailureCount: 1}, nil) != exitDifference {
		t.Fatal("isolated page failure was not exit 3")
	}
	if fnGuideConsensusDryRunExit(fnguide.Summary{}, errors.New("write failed")) != exitFailed {
		t.Fatal("collection failure was not exit 1")
	}
}

func TestNaverDisclosureCompareRequiresRoleAndFixedProvider(t *testing.T) {
	args := []string{"compare-naver-disclosures", "-from", "2026-12-21T00:00:00+09:00", "-to", "2026-12-22T00:00:00+09:00", "-python-dsn-env", "TEST_PY_DSN", "-go-dsn-env", "TEST_GO_DSN"}
	for _, suffix := range [][]string{nil, {"-role", "read_only", "-sources", "dart"}} {
		if code := run(t.Context(), append(args, suffix...), io.Discard, io.Discard); code != exitUsage {
			t.Fatalf("compare with args %v: exit %d", suffix, code)
		}
	}
}
