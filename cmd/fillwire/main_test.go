package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/mgh3326/fillwire/internal/decode"
	"github.com/mgh3326/fillwire/internal/gokis/kis/ws"
	fillreader "github.com/mgh3326/fillwire/internal/reader"
	"github.com/mgh3326/fillwire/internal/sink"
	"github.com/mgh3326/fillwire/internal/stream"
	"github.com/mgh3326/fillwire/internal/testutil"
	"github.com/redis/go-redis/v9"
)

func TestT20ShutdownDrainsReceivedEventToStream(t *testing.T) {
	_, client := testutil.Redis(t)
	counters := decode.NewCounters()
	queue, err := stream.New(client, stream.Config{
		Key: "fills:kis", MaxLen: 100, Group: "fillwire-ingest", Consumer: "consumer",
		BatchSize: 1, Block: time.Millisecond, ClaimMinIdle: 0, Counters: counters,
	})
	if err != nil {
		t.Fatal(err)
	}
	decoder := decode.New(decode.Config{AccountMode: "live", Venue: "krx", DupTrackMax: 10, Counters: counters})
	events := make(chan ws.Event, 1)
	events <- shutdownFixtureEvent()
	close(events)
	records := make(chan decode.Record, 1)

	shutdownCtx, stopShutdown := context.WithCancel(context.Background())
	stopShutdown() // Model SIGTERM after the socket has already received a fill.
	pipeline := newIngressPipeline(shutdownCtx, events, records, decoder, queue)
	drainCtx, cancelDrain := context.WithTimeout(context.Background(), time.Second)
	defer cancelDrain()
	pipeline.beginDrain(drainCtx)
	done := pipeline.start()
	if err := <-done; err != nil {
		t.Fatalf("shutdown drain = %v, want nil", err)
	}
	length, err := client.XLen(context.Background(), "fills:kis").Result()
	if err != nil {
		t.Fatal(err)
	}
	if length != 1 {
		t.Fatalf("stream length after shutdown drain = %d, want 1", length)
	}
	if got := counters.Snapshot().XAdded; got != 1 {
		t.Fatalf("XADD counter after shutdown drain = %d, want 1", got)
	}
}

func TestT22TransportURLValidation(t *testing.T) {
	tests := []struct {
		name      string
		ingestURL string
		redisURL  string
		wantErr   bool
	}{
		{
			name:      "remote HTTP ingest is rejected",
			ingestURL: "http://auto-trader.example.invalid/trading/api/execution-ledger/fills/ingest",
			redisURL:  "rediss://redis.example.invalid:6380/0",
			wantErr:   true,
		},
		{
			name:      "loopback HTTP ingest is allowed",
			ingestURL: "http://127.0.0.1:8080/trading/api/execution-ledger/fills/ingest",
			redisURL:  "rediss://redis.example.invalid:6380/0",
			wantErr:   false,
		},
		{
			name:      "remote plaintext Redis is rejected",
			ingestURL: "https://auto-trader.example.invalid/trading/api/execution-ledger/fills/ingest",
			redisURL:  "redis://redis.example.invalid:6379/0",
			wantErr:   true,
		},
		{
			name:      "TLS Redis is allowed",
			ingestURL: "https://auto-trader.example.invalid/trading/api/execution-ledger/fills/ingest",
			redisURL:  "rediss://redis.example.invalid:6380/0",
			wantErr:   false,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			cfg := validStaticConfig()
			cfg.Ingest.URL = test.ingestURL
			cfg.Redis.URL = test.redisURL
			err := cfg.validateStatic()
			if (err != nil) != test.wantErr {
				t.Fatalf("validateStatic() error = %v, wantErr %t", err, test.wantErr)
			}
		})
	}
}

func TestApprovalModeValidation(t *testing.T) {
	tests := []struct {
		name string
		mode string
		want bool
	}{
		{name: "omitted preserves default", mode: "", want: true},
		{name: "cache only", mode: "cache-only", want: true},
		{name: "gatewayd", mode: "gatewayd", want: true},
		{name: "typo", mode: "cache_only", want: false},
		{name: "unsupported", mode: "rest-only", want: false},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			cfg := validStaticConfig()
			cfg.KIS.ApprovalMode = test.mode
			cfg.KIS.Gatewayd.URL = "http://127.0.0.1:8791"
			cfg.Redis.URL = "redis://127.0.0.1:6379/0"
			cfg.Ingest.URL = "http://127.0.0.1:8080/ingest"
			err := cfg.validateStatic()
			if (err == nil) != test.want {
				t.Fatalf("validateStatic() error = %v, want valid=%t", err, test.want)
			}
			if test.want && test.mode == "" && cfg.KIS.ApprovalMode != "" {
				t.Fatalf("omitted approval mode = %q, want empty default", cfg.KIS.ApprovalMode)
			}
		})
	}
}

type runApprovalFallback struct {
	approvalCalls atomic.Int32
	reissueCalls  atomic.Int32
}

func (p *runApprovalFallback) ApprovalKey(context.Context) (string, error) {
	p.approvalCalls.Add(1)
	return "synthetic-rest-key", nil
}

func (p *runApprovalFallback) Reissue(context.Context) (string, error) {
	p.reissueCalls.Add(1)
	return "synthetic-rest-reissue", nil
}

type countingDialer struct{ calls atomic.Int32 }

func (d *countingDialer) Dial(context.Context, string) (ws.Transport, error) {
	d.calls.Add(1)
	return nil, errors.New("unexpected KIS dial in cache-only test")
}

type redisWriteHook struct{ writes atomic.Int32 }

func (h *redisWriteHook) DialHook(next redis.DialHook) redis.DialHook { return next }

func (h *redisWriteHook) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		if isRedisWriteCommand(cmd.Name()) {
			h.writes.Add(1)
		}
		return next(ctx, cmd)
	}
}

func (h *redisWriteHook) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return func(ctx context.Context, cmds []redis.Cmder) error {
		for _, cmd := range cmds {
			if isRedisWriteCommand(cmd.Name()) {
				h.writes.Add(1)
			}
		}
		return next(ctx, cmds)
	}
}

func isRedisWriteCommand(name string) bool {
	switch strings.ToUpper(name) {
	case "APPEND", "DEL", "DECR", "DECRBY", "EXPIRE", "EXPIREAT", "HDEL", "HINCRBY", "HINCRBYFLOAT", "HMSET", "HSET", "INCR", "INCRBY", "INCRBYFLOAT", "MSET", "MSETNX", "PERSIST", "PEXPIRE", "PEXPIREAT", "PSETEX", "RENAME", "RENAMENX", "SET", "SETEX", "SETNX", "SADD", "SREM", "XADD":
		return true
	default:
		return false
	}
}

func TestCacheOnlyRunFailsClosedForCacheFailures(t *testing.T) {
	tests := []struct {
		name  string
		setup func(*miniredis.Miniredis)
	}{
		{name: "miss", setup: func(*miniredis.Miniredis) {}},
		{name: "empty", setup: func(mini *miniredis.Miniredis) { mini.Set("kis:websocket:approval_key", "") }},
		{name: "redis error", setup: func(mini *miniredis.Miniredis) { mini.SetError("ERR synthetic redis failure") }},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			mainRedis := miniredis.RunT(t)
			approvalRedis := miniredis.RunT(t)
			test.setup(approvalRedis)
			approvalClient := redis.NewClient(&redis.Options{Addr: approvalRedis.Addr()})
			t.Cleanup(func() { _ = approvalClient.Close() })
			writeHook := &redisWriteHook{}
			approvalClient.AddHook(writeHook)
			ingest := httptest.NewServer(http.NotFoundHandler())
			t.Cleanup(ingest.Close)

			cfg := cacheOnlyRuntimeConfig(mainRedis.Addr(), ingest.URL)
			fallback := &runApprovalFallback{}
			dialer := &countingDialer{}
			started := time.Now()
			err := runWithDependencies(context.Background(), cfg, slog.New(slog.NewTextHandler(io.Discard, nil)), runDependencies{
				approvalRedis:    approvalClient,
				approvalFallback: fallback,
				dialer:           dialer,
			})
			if elapsed := time.Since(started); elapsed > time.Second {
				t.Fatalf("cache-only %s completed in %s, want under 1s", test.name, elapsed)
			}
			wantErr := fillreader.ErrCacheOnlyApprovalUnavailable
			wantExit := fillreader.ExitCodeCacheOnlyApprovalUnavailable
			if test.name == "redis error" {
				wantErr = fillreader.ErrApprovalUnavailable
				wantExit = 1
			}
			if !errors.Is(err, wantErr) {
				t.Fatalf("run error = %v, want %v", err, wantErr)
			}
			if got := fillreader.ProcessExitCode(err); got != wantExit {
				t.Fatalf("process exit code = %d, want %d", got, wantExit)
			}
			if got := fallback.approvalCalls.Load(); got != 0 {
				t.Fatalf("REST approval calls = %d, want 0", got)
			}
			if got := fallback.reissueCalls.Load(); got != 0 {
				t.Fatalf("REST reissue calls = %d, want 0", got)
			}
			if got := dialer.calls.Load(); got != 0 {
				t.Fatalf("KIS dial calls = %d, want 0", got)
			}
			if got := writeHook.writes.Load(); got != 0 {
				t.Fatalf("approval Redis writes = %d, want 0", got)
			}
			if test.name != "redis error" && approvalRedis.Exists("kis:websocket:approval_key") && test.name == "miss" {
				t.Fatal("cache miss created an approval key")
			}
		})
	}
}

// TestCacheOnlyRunWithoutKISCredentials proves cache-only never constructs
// the KIS issuing client: with empty credentials the run reaches the
// shared-cache check and reports the cache miss, not a client build failure.
func TestCacheOnlyRunWithoutKISCredentials(t *testing.T) {
	mainRedis := miniredis.RunT(t)
	approvalRedis := miniredis.RunT(t)
	approvalClient := redis.NewClient(&redis.Options{Addr: approvalRedis.Addr()})
	t.Cleanup(func() { _ = approvalClient.Close() })
	ingest := httptest.NewServer(http.NotFoundHandler())
	t.Cleanup(ingest.Close)

	cfg := cacheOnlyRuntimeConfig(mainRedis.Addr(), ingest.URL)
	cfg.appKey = ""
	cfg.appSecret = ""
	err := runWithDependencies(context.Background(), cfg, slog.New(slog.NewTextHandler(io.Discard, nil)), runDependencies{
		approvalRedis: approvalClient,
		dialer:        &countingDialer{},
	})
	if !errors.Is(err, fillreader.ErrCacheOnlyApprovalUnavailable) {
		t.Fatalf("run error = %v, want %v", err, fillreader.ErrCacheOnlyApprovalUnavailable)
	}
}

// TestSelfModeBuildsIssuingClient proves approval_mode "" still constructs
// the KIS issuing client: empty credentials fail at client construction
// before the approval provider exists.
func TestSelfModeBuildsIssuingClient(t *testing.T) {
	mainRedis := miniredis.RunT(t)
	approvalRedis := miniredis.RunT(t)
	approvalClient := redis.NewClient(&redis.Options{Addr: approvalRedis.Addr()})
	t.Cleanup(func() { _ = approvalClient.Close() })
	ingest := httptest.NewServer(http.NotFoundHandler())
	t.Cleanup(ingest.Close)

	cfg := cacheOnlyRuntimeConfig(mainRedis.Addr(), ingest.URL)
	cfg.KIS.ApprovalMode = ""
	cfg.appKey = ""
	cfg.appSecret = ""
	err := runWithDependencies(context.Background(), cfg, slog.New(slog.NewTextHandler(io.Discard, nil)), runDependencies{
		approvalRedis: approvalClient,
		dialer:        &countingDialer{},
	})
	if !errors.Is(err, fillreader.ErrApprovalConfig) || !strings.Contains(err.Error(), "KIS REST client") {
		t.Fatalf("run error = %v, want KIS REST client approval config", err)
	}
}

func TestCacheOnlyMissMainProcessExit78(t *testing.T) {
	if os.Getenv("FILLWIRE_CACHE_ONLY_EXIT_CHILD") == "1" {
		flag.CommandLine = flag.NewFlagSet("fillwire", flag.ExitOnError)
		os.Args = []string{"fillwire", "-config", os.Getenv("FILLWIRE_CACHE_ONLY_CONFIG")}
		main()
		return
	}

	mini := miniredis.RunT(t)
	ingest := httptest.NewServer(http.NotFoundHandler())
	t.Cleanup(ingest.Close)
	config := fmt.Sprintf(`[kis]
broker = "kis"
endpoint = "mock"
account_mode = "mock"
approval_mode = "cache-only"
venue = "krx"
hts_id = "EXAMPLE_HTS_ID"
app_key_env = "FILLWIRE_TEST_APP_KEY"
app_secret_env = "FILLWIRE_TEST_APP_SECRET"
event_buffer = 1
dup_track_max = 1

[redis]
url = "redis://%s/0"

[stream]
key = "fills:test"
max_len = 10
consumer_group = "fillwire-test"
consumer_name = "consumer"
claim_min_idle = "0s"
read_block = "1ms"

[ingest]
url = "%s"
token_env = "FILLWIRE_TEST_INGEST_TOKEN"
batch_size = 1
timeout = "100ms"

[channel]
buffer = 1
drain_timeout = "100ms"

[retry]
min = "1ms"
max = "5ms"
factor = 2
`, mini.Addr(), ingest.URL)
	configPath := t.TempDir() + "/fillwire.toml"
	if err := os.WriteFile(configPath, []byte(config), 0600); err != nil {
		t.Fatal(err)
	}
	const childTimeout = 10 * time.Second
	childCtx, cancelChild := context.WithTimeout(context.Background(), childTimeout)
	defer cancelChild()
	command := exec.CommandContext(childCtx, os.Args[0], "-test.run=^TestCacheOnlyMissMainProcessExit78$", "-test.v")
	command.Env = append(os.Environ(),
		"FILLWIRE_CACHE_ONLY_EXIT_CHILD=1",
		"FILLWIRE_CACHE_ONLY_CONFIG="+configPath,
		"FILLWIRE_TEST_APP_KEY=synthetic-app-key",
		"FILLWIRE_TEST_APP_SECRET=synthetic-app-secret",
		"FILLWIRE_TEST_INGEST_TOKEN=synthetic-ingest-token",
	)
	output, err := command.CombinedOutput()
	if errors.Is(childCtx.Err(), context.DeadlineExceeded) {
		t.Fatalf("child process timed out after %s; output = %s", childTimeout, output)
	}
	var exitErr *exec.ExitError
	if !errors.As(err, &exitErr) {
		t.Fatalf("child error = %v, output = %s", err, output)
	}
	if got := exitErr.ExitCode(); got != fillreader.ExitCodeCacheOnlyApprovalUnavailable {
		t.Fatalf("child exit code = %d, want %d; output = %s", got, fillreader.ExitCodeCacheOnlyApprovalUnavailable, output)
	}
	if mini.Exists("kis:websocket:approval_key") {
		t.Fatal("child cache-only miss created an approval key")
	}
	if strings.Contains(string(output), "synthetic-app-secret") || strings.Contains(string(output), "synthetic-ingest-token") {
		t.Fatalf("child output leaked a credential value: %s", output)
	}
}

func cacheOnlyRuntimeConfig(redisAddr, ingestURL string) runtimeConfig {
	var cfg runtimeConfig
	cfg.KIS.Broker = "kis"
	cfg.KIS.Endpoint = "mock"
	cfg.KIS.AccountMode = "mock"
	cfg.KIS.ApprovalMode = "cache-only"
	cfg.KIS.Venue = "krx"
	cfg.KIS.HTSID = "EXAMPLE_HTS_ID"
	cfg.KIS.EventBuffer = 1
	cfg.KIS.DupTrackMax = 1
	cfg.Redis.URL = "redis://" + redisAddr + "/0"
	cfg.Stream.Key = "fills:test"
	cfg.Stream.MaxLen = 10
	cfg.Stream.Group = "fillwire-test"
	cfg.Stream.Consumer = "consumer"
	cfg.Ingest.URL = ingestURL
	cfg.Ingest.TokenHeader = sink.DefaultIngestTokenHeader
	cfg.Ingest.Batch = 1
	cfg.Channel.Buffer = 1
	cfg.Retry.Factor = 2
	cfg.claimMinIdle = 0
	cfg.readBlock = time.Millisecond
	cfg.timeout = 100 * time.Millisecond
	cfg.retryMin = time.Millisecond
	cfg.retryMax = 5 * time.Millisecond
	cfg.drainTimeout = 100 * time.Millisecond
	cfg.appKey = "synthetic-app-key"
	cfg.appSecret = "synthetic-app-secret"
	cfg.ingestToken = "synthetic-ingest-token"
	return cfg
}

func validStaticConfig() runtimeConfig {
	var cfg runtimeConfig
	cfg.KIS.Broker = "kis"
	cfg.KIS.Endpoint = "live"
	cfg.KIS.AccountMode = "live"
	cfg.KIS.Venue = "krx"
	cfg.KIS.HTSID = "EXAMPLE_HTS_ID"
	cfg.KIS.AppKeyEnv = "KIS_APP_KEY"
	cfg.KIS.AppSecretEnv = "KIS_APP_SECRET"
	cfg.KIS.EventBuffer = 1
	cfg.KIS.DupTrackMax = 1
	cfg.Stream.Key = "fills:kis"
	cfg.Stream.MaxLen = 1
	cfg.Stream.Group = "fillwire-ingest"
	cfg.Stream.Consumer = "consumer"
	cfg.Ingest.TokenEnv = "EXECUTION_LEDGER_INGEST_TOKEN"
	cfg.Ingest.TokenHeader = sink.DefaultIngestTokenHeader
	cfg.Ingest.Batch = 1
	cfg.Channel.Buffer = 1
	return cfg
}

func shutdownFixtureEvent() ws.Event {
	fields := []string{"HTS_EXAMPLE", "00000000", "A123456789", "0000000000", "02", "0", "00", "0", "005930", "3", "71200", "093015", "0", "2", "2", "00000", "5", "", "0", "1", "Y", "", "10", "", "EXAMPLE", "71500"}
	return ws.Event{
		TR:         ws.TRExecutionLive,
		Fields:     fields,
		ReceivedAt: time.Date(2026, time.September, 7, 9, 30, 20, 0, time.FixedZone("KST", 9*60*60)),
		Execution: &ws.Execution{
			OrderNo:  "A123456789",
			Symbol:   "005930",
			Side:     ws.SideBuy,
			Qty:      "3",
			Price:    "71200",
			FilledAt: "093015",
			Filled:   "2",
		},
	}
}

type failingAlerter struct{ classes []string }

func (a *failingAlerter) Alert(_ context.Context, class, _ string) {
	a.classes = append(a.classes, class) /* failed delivery is swallowed by Alerter */
}
func TestExitCodeWithAlertClassificationAndDeliveryFailure(t *testing.T) {
	for _, tc := range []struct {
		name      string
		err       error
		wantCode  int
		wantClass string
	}{
		{"configuration", fillreader.ErrApprovalConfig, 78, "configuration"},
		{"transient", fillreader.ErrApprovalUnavailable, 1, "transient"},
		{"session occupied", ws.ErrSessionOccupied, 42, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a := &failingAlerter{}
			code := exitCodeWithAlert(tc.err, a)
			if code != tc.wantCode {
				t.Fatalf("exit code after alert delivery failure = %d, want %d", code, tc.wantCode)
			}
			if tc.wantClass == "" && len(a.classes) != 0 || tc.wantClass != "" && (len(a.classes) != 1 || a.classes[0] != tc.wantClass) {
				t.Fatalf("alert classes = %v, want %q", a.classes, tc.wantClass)
			}
		})
	}
}
func TestMissingCredentialMainExit78(t *testing.T) {
	if os.Getenv("FILLWIRE_CONFIG_EXIT_CHILD") == "1" {
		flag.CommandLine = flag.NewFlagSet("fillwire", flag.ExitOnError)
		os.Args = []string{"fillwire", "-config", os.Getenv("FILLWIRE_CONFIG_EXIT_PATH")}
		main()
		return
	}
	path := t.TempDir() + "/fillwire.toml"
	if err := os.WriteFile(path, []byte("[kis]\nbroker = \"kis\"\n"), 0600); err != nil {
		t.Fatal(err)
	}
	child := exec.Command(os.Args[0], "-test.run=^TestMissingCredentialMainExit78$")
	child.Env = append(os.Environ(), "FILLWIRE_CONFIG_EXIT_CHILD=1", "FILLWIRE_CONFIG_EXIT_PATH="+path, "FILLWIRE_ALERT_TELEGRAM_BOT_TOKEN=", "FILLWIRE_ALERT_TELEGRAM_CHAT_ID=")
	output, err := child.CombinedOutput()
	var exitErr *exec.ExitError
	if !errors.As(err, &exitErr) {
		t.Fatalf("child error = %v, output = %s", err, output)
	}
	if code := exitErr.ExitCode(); code != 78 {
		t.Fatalf("configuration exit code = %d, want 78; output = %s", code, output)
	}
	if strings.Count(string(output), "Telegram alerting disabled") != 1 {
		t.Fatalf("disabled-alert startup log count = %d, want 1", strings.Count(string(output), "Telegram alerting disabled"))
	}
}

func TestIngestTokenHeaderConfig(t *testing.T) {
	t.Setenv("KIS_APP_KEY", "fixture-app")
	t.Setenv("KIS_APP_SECRET", "fixture-secret")
	t.Setenv("EXECUTION_LEDGER_INGEST_TOKEN", "fixture-ingest")
	raw, err := os.ReadFile("../../fillwire.toml")
	if err != nil {
		t.Fatalf("ReadFile fillwire.toml = %v", err)
	}
	// fillwire.toml must ship the contract header name so the example cannot
	// drift from auto_trader's EXECUTION_LEDGER_INGEST_TOKEN_HEADER default.
	shipLine := "token_header = \"X-Execution-Ledger-Ingest-Token\""
	if !strings.Contains(string(raw), shipLine) {
		t.Fatalf("fillwire.toml lacks %s", shipLine)
	}
	replace := func(line string) string {
		mutated := strings.Replace(string(raw), shipLine, line, 1)
		if mutated == string(raw) {
			t.Fatalf("static mutation did not change fixture: %s", line)
		}
		return mutated
	}
	load := func(t *testing.T, text string) (runtimeConfig, error) {
		t.Helper()
		path := filepath.Join(t.TempDir(), "fillwire.toml")
		if err := os.WriteFile(path, []byte(text), 0o600); err != nil {
			t.Fatal(err)
		}
		return loadConfig(path)
	}

	// The shipped example already carries the contract default.
	cfg, err := load(t, string(raw))
	if err != nil {
		t.Fatalf("loadConfig shipped fillwire.toml = %v", err)
	}
	if cfg.Ingest.TokenHeader != sink.DefaultIngestTokenHeader {
		t.Fatalf("shipped token_header = %q, want %q", cfg.Ingest.TokenHeader, sink.DefaultIngestTokenHeader)
	}

	// A pre-upgrade deployed file has no token_header key and must still work:
	// the default is applied when the key is absent.
	cfg, err = load(t, replace(""))
	if err != nil {
		t.Fatalf("loadConfig without token_header = %v", err)
	}
	if cfg.Ingest.TokenHeader != sink.DefaultIngestTokenHeader {
		t.Fatalf("absent token_header = %q, want default %q", cfg.Ingest.TokenHeader, sink.DefaultIngestTokenHeader)
	}

	// An operator override is honored verbatim.
	cfg, err = load(t, replace("token_header = \"X-Desk-Ingest\""))
	if err != nil {
		t.Fatalf("loadConfig override = %v", err)
	}
	if cfg.Ingest.TokenHeader != "X-Desk-Ingest" {
		t.Fatalf("override token_header = %q, want %q", cfg.Ingest.TokenHeader, "X-Desk-Ingest")
	}

	// Invalid header names are rejected at config load, before any request can
	// carry them; the error must never echo the token value.
	for _, line := range []string{
		"token_header = \" \"",
		"token_header = \"Bad Header\"",
		"token_header = \"X/Bad\"",
		"token_header = \"X-Bad:Name\"",
		"token_header = \"Authorization Bearer\"",
	} {
		_, err := load(t, replace(line))
		if err == nil {
			t.Fatalf("loadConfig accepted %s", line)
		}
		if strings.Contains(err.Error(), "fixture-ingest") {
			t.Fatalf("config error leaked token: %v", err)
		}
	}
}

func TestBooksSettingsFailAtConfigLoad(t *testing.T) {
	for _, tc := range []struct {
		name     string
		books    bookSettings
		wantFail bool
	}{
		{"disabled ignores fields", bookSettings{}, false},
		{"enabled and complete", bookSettings{Enabled: true, Symbol: "005930", AccessTokenEnv: "KIS_ACCESS_TOKEN"}, false},
		{"missing symbol", bookSettings{Enabled: true, AccessTokenEnv: "KIS_ACCESS_TOKEN"}, true},
		{"invalid symbol", bookSettings{Enabled: true, Symbol: "../x", AccessTokenEnv: "KIS_ACCESS_TOKEN"}, true},
		{"missing token env name", bookSettings{Enabled: true, Symbol: "005930"}, true},
		{"redis source only", bookSettings{Enabled: true, Symbol: "005930", AccessTokenSource: "redis"}, false},
		{"explicit env source", bookSettings{Enabled: true, Symbol: "005930", AccessTokenEnv: "KIS_ACCESS_TOKEN", AccessTokenSource: "env"}, false},
		{"both sources", bookSettings{Enabled: true, Symbol: "005930", AccessTokenEnv: "KIS_ACCESS_TOKEN", AccessTokenSource: "redis"}, true},
		{"env source without env", bookSettings{Enabled: true, Symbol: "005930", AccessTokenSource: "env"}, true},
		{"invalid source", bookSettings{Enabled: true, Symbol: "005930", AccessTokenEnv: "KIS_ACCESS_TOKEN", AccessTokenSource: "file"}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := validStaticConfig()
			cfg.Redis.URL = "rediss://redis.example.invalid:6380/0"
			cfg.Ingest.URL = "https://auto-trader.example.invalid/trading/api/execution-ledger/fills/ingest"
			cfg.Books = tc.books
			if err := cfg.validateStatic(); (err != nil) != tc.wantFail {
				t.Fatalf("validateStatic() error = %v, wantFail %t", err, tc.wantFail)
			}
		})
	}
}

// requireUnsetEnv removes name for the rest of the test and restores its
// prior state on cleanup, so a case can model an environment that never
// defined the variable.
func requireUnsetEnv(t *testing.T, name string) {
	t.Helper()
	old, present := os.LookupEnv(name)
	if err := os.Unsetenv(name); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if present {
			_ = os.Setenv(name, old)
		} else {
			_ = os.Unsetenv(name)
		}
	})
}

type credPresence int

const (
	credAbsent credPresence = iota
	credEmpty
	credSet
)

// TestKISAppCredentialEnvRequirement maps approval_mode x books to the KIS
// app credential contract: the names and values are required exactly when an
// enabled lane uses them ("" self-issue, or books), and never read otherwise.
func TestKISAppCredentialEnvRequirement(t *testing.T) {
	const (
		appKeyEnv      = "FILLWIRE_CRED_APP_KEY"
		appSecretEnv   = "FILLWIRE_CRED_APP_SECRET"
		appKeyValue    = "synthetic-cred-app-key"
		appSecretValue = "synthetic-cred-app-secret"
		ingestEnv      = "FILLWIRE_CRED_INGEST_TOKEN"
		booksEnv       = "FILLWIRE_CRED_BOOKS_TOKEN"
	)
	t.Setenv(ingestEnv, "fixture-ingest")
	booksTable := "[books]\nenabled = true\nsymbol = \"005930\"\naccess_token_env = \"" + booksEnv + "\"\n"
	configFor := func(mode string, keyName, secretName, books bool) string {
		var text strings.Builder
		text.WriteString("[kis]\nbroker = \"kis\"\nendpoint = \"mock\"\naccount_mode = \"mock\"\n")
		if mode != "" {
			fmt.Fprintf(&text, "approval_mode = %q\n", mode)
		}
		text.WriteString("venue = \"krx\"\nhts_id = \"EXAMPLE_HTS_ID\"\nevent_buffer = 1\ndup_track_max = 1\n")
		if keyName {
			fmt.Fprintf(&text, "app_key_env = %q\n", appKeyEnv)
		}
		if secretName {
			fmt.Fprintf(&text, "app_secret_env = %q\n", appSecretEnv)
		}
		if mode == "gatewayd" {
			text.WriteString("[kis.gatewayd]\nurl = \"http://127.0.0.1:8791\"\n")
		}
		text.WriteString("[redis]\nurl = \"redis://127.0.0.1:6379/0\"\n\n" +
			"[stream]\nkey = \"fills:test\"\nmax_len = 10\nconsumer_group = \"fillwire-test\"\nconsumer_name = \"consumer\"\nclaim_min_idle = \"0s\"\nread_block = \"1ms\"\n\n" +
			"[ingest]\nurl = \"http://127.0.0.1:8080/ingest\"\ntoken_env = \"" + ingestEnv + "\"\nbatch_size = 1\ntimeout = \"100ms\"\n\n" +
			"[channel]\nbuffer = 1\n\n" +
			"[retry]\nmin = \"1ms\"\nmax = \"5ms\"\nfactor = 2\n")
		if books {
			text.WriteString("\n" + booksTable)
		}
		return text.String()
	}
	setCred := func(t *testing.T, name string, state credPresence) {
		t.Helper()
		switch state {
		case credSet:
			t.Setenv(name, map[string]string{appKeyEnv: appKeyValue, appSecretEnv: appSecretValue}[name])
		case credEmpty:
			t.Setenv(name, "")
		case credAbsent:
			requireUnsetEnv(t, name)
		}
	}
	for _, tc := range []struct {
		name                string
		mode                string
		books               bool
		keyName, secretName bool
		key, secret         credPresence
		wantErr             string
		wantRead            bool
	}{
		{"self books off missing key", "", false, true, true, credAbsent, credAbsent, appKeyEnv, false},
		{"self books off missing secret", "", false, true, true, credSet, credAbsent, appSecretEnv, false},
		{"self books off empty secret", "", false, true, true, credSet, credEmpty, appSecretEnv, false},
		{"self books off no names", "", false, false, false, credAbsent, credAbsent, "app_key_env", false},
		{"self books off key name only", "", false, true, false, credSet, credAbsent, "app_secret_env", false},
		{"self books off loads", "", false, true, true, credSet, credSet, "", true},
		{"self books on missing creds", "", true, true, true, credAbsent, credAbsent, appKeyEnv, false},
		{"self books on loads", "", true, true, true, credSet, credSet, "", true},
		{"cache-only books off no names", "cache-only", false, false, false, credAbsent, credAbsent, "", false},
		{"cache-only books off names no values", "cache-only", false, true, true, credAbsent, credAbsent, "", false},
		{"cache-only books off values unread", "cache-only", false, true, true, credSet, credSet, "", false},
		{"cache-only books on missing creds", "cache-only", true, true, true, credAbsent, credAbsent, appKeyEnv, false},
		{"cache-only books on loads", "cache-only", true, true, true, credSet, credSet, "", true},
		{"gatewayd books off no names", "gatewayd", false, false, false, credAbsent, credAbsent, "", false},
		{"gatewayd books off values unread", "gatewayd", false, true, true, credSet, credSet, "", false},
		{"gatewayd books on missing creds", "gatewayd", true, true, true, credAbsent, credAbsent, appKeyEnv, false},
		{"gatewayd books on loads", "gatewayd", true, true, true, credSet, credSet, "", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			setCred(t, appKeyEnv, tc.key)
			setCred(t, appSecretEnv, tc.secret)
			cfg, err := loadConfig(writeTemp(t, "fillwire.toml", configFor(tc.mode, tc.keyName, tc.secretName, tc.books)))
			if tc.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("loadConfig error = %v, want one naming %q", err, tc.wantErr)
				}
				for _, secret := range []string{appKeyValue, appSecretValue} {
					if strings.Contains(err.Error(), secret) {
						t.Fatalf("config error leaked a credential value: %v", err)
					}
				}
				return
			}
			if err != nil {
				t.Fatalf("loadConfig = %v", err)
			}
			wantKey, wantSecret := "", ""
			if tc.wantRead {
				wantKey, wantSecret = appKeyValue, appSecretValue
			}
			if cfg.appKey != wantKey || cfg.appSecret != wantSecret {
				t.Fatalf("appKey/appSecret set = %t/%t, wantRead = %t", cfg.appKey != "", cfg.appSecret != "", tc.wantRead)
			}
		})
	}
}

func TestApprovalAndAlertSettingDefaultsAndValidation(t *testing.T) {
	t.Setenv("KIS_APP_KEY", "fixture-app")
	t.Setenv("KIS_APP_SECRET", "fixture-secret")
	t.Setenv("EXECUTION_LEDGER_INGEST_TOKEN", "fixture-ingest")
	raw, err := os.ReadFile("../../fillwire.toml")
	if err != nil {
		t.Fatal(err)
	}
	path := t.TempDir() + "/fillwire.toml"
	if err := os.WriteFile(path, raw, 0600); err != nil {
		t.Fatal(err)
	}
	cfg, err := loadConfig(path)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.refreshMargin != time.Hour || cfg.alertRateLimit != 10*time.Minute {
		t.Fatalf("setting defaults = %s, %s; want 1h, 10m", cfg.refreshMargin, cfg.alertRateLimit)
	}
	boundary := strings.Replace(string(raw), "approval_refresh_margin = \"1h\"", "approval_refresh_margin = \"2h\"", 1)
	if err := os.WriteFile(path, []byte(boundary), 0600); err != nil {
		t.Fatal(err)
	}
	boundaryCfg, err := loadConfig(path)
	if err != nil || boundaryCfg.refreshMargin != 2*time.Hour {
		t.Fatalf("2h refresh margin = %s, %v, want accepted", boundaryCfg.refreshMargin, err)
	}
	for _, tc := range []struct{ name, old, new string }{
		{"margin above 2h", "approval_refresh_margin = \"1h\"", "approval_refresh_margin = \"2h1ns\""},
		{"zero margin", "approval_refresh_margin = \"1h\"", "approval_refresh_margin = \"0s\""},
		{"invalid alert rate", "rate_limit = \"10m\"", "rate_limit = \"0s\""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mutated := strings.Replace(string(raw), tc.old, tc.new, 1)
			if mutated == string(raw) {
				t.Fatal("fixture replacement failed")
			}
			if err := os.WriteFile(path, []byte(mutated), 0600); err != nil {
				t.Fatal(err)
			}
			if _, err := loadConfig(path); err == nil {
				t.Fatal("invalid setting accepted")
			}
			if tc.name == "margin above 2h" {
				a := &failingAlerter{}
				if code := exitCodeWithAlert(fillreader.ErrApprovalConfig, a); code != 78 || len(a.classes) != 1 || a.classes[0] != "configuration" {
					t.Fatalf("out-of-range margin exit=%d alerts=%v, want 78 and configuration", code, a.classes)
				}
			}
		})
	}
}

type fakeHTTPApprovalFallback struct {
	url    string
	client *http.Client
	calls  atomic.Int32
}

func (p *fakeHTTPApprovalFallback) ApprovalKey(ctx context.Context) (string, error) {
	return p.Reissue(ctx)
}
func (p *fakeHTTPApprovalFallback) Reissue(ctx context.Context) (string, error) {
	p.calls.Add(1)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, p.url+"/oauth2/Approval", nil)
	if err != nil {
		return "", err
	}
	response, err := p.client.Do(req)
	if err != nil {
		return "", err
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return "", fillreader.ErrApprovalUnavailable
	}
	return "synthetic", nil
}

type atomicAlerter struct{ calls atomic.Int32 }

func (a *atomicAlerter) Alert(context.Context, string, string) { a.calls.Add(1) }
func TestShutdownDuringApprovalWaitHasNoExitOrAlert(t *testing.T) {
	for _, tc := range []string{"contender lock wait", "fake approval HTTP in flight"} {
		t.Run(tc, func(t *testing.T) {
			mainRedis := miniredis.RunT(t)
			approvalRedis := miniredis.RunT(t)
			if tc == "contender lock wait" {
				approvalRedis.Set("kis_mock:websocket:approval_key:lock", "other-owner")
				approvalRedis.SetTTL("kis_mock:websocket:approval_key:lock", 15*time.Second)
			}
			client := redis.NewClient(&redis.Options{Addr: approvalRedis.Addr()})
			defer client.Close()
			requestStarted := make(chan struct{}, 1)
			var httpStarted atomic.Bool
			approvalServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				httpStarted.Store(true)
				select {
				case requestStarted <- struct{}{}:
				default:
				}
				select {
				case <-r.Context().Done():
				case <-time.After(time.Second):
				}
			}))
			defer approvalServer.Close()
			fallback := &fakeHTTPApprovalFallback{url: approvalServer.URL, client: approvalServer.Client()}
			ingest := httptest.NewServer(http.NotFoundHandler())
			defer ingest.Close()
			cfg := cacheOnlyRuntimeConfig(mainRedis.Addr(), ingest.URL)
			cfg.KIS.ApprovalMode = ""
			alerts := &atomicAlerter{}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			if tc == "contender lock wait" {
				time.AfterFunc(100*time.Millisecond, cancel)
			} else {
				go func() {
					select {
					case <-requestStarted:
						cancel()
					case <-time.After(2 * time.Second):
						cancel()
					}
				}()
			}
			started := time.Now()
			err := runWithDependencies(ctx, cfg, slog.New(slog.NewTextHandler(io.Discard, nil)), runDependencies{approvalRedis: client, approvalFallback: fallback, dialer: &countingDialer{}, alerter: alerts})
			code := 0
			if err != nil && !errors.Is(err, context.Canceled) {
				code = exitCodeWithAlert(err, alerts)
			}
			if code != 0 || alerts.calls.Load() != 0 {
				t.Fatalf("shutdown exit=%d alerts=%d err=%v, want clean shutdown", code, alerts.calls.Load(), err)
			}
			if time.Since(started) > 3*time.Second {
				t.Fatalf("shutdown took %s, want bounded", time.Since(started))
			}
			if tc == "contender lock wait" && fallback.calls.Load() != 0 {
				t.Fatalf("contender made %d fake REST calls, want 0", fallback.calls.Load())
			}
			if tc == "fake approval HTTP in flight" && (fallback.calls.Load() == 0 || !httpStarted.Load()) {
				t.Fatal("fake HTTP request did not start")
			}
		})
	}
}

func TestRunWiresRecoverableRefreshAlertAndUsesLiveKey(t *testing.T) {
	mainRedis := miniredis.RunT(t)
	approvalRedis := miniredis.RunT(t)
	approvalRedis.Set("kis_mock:websocket:approval_key", "still-live")
	approvalRedis.SetTTL("kis_mock:websocket:approval_key", 30*time.Minute)
	client := redis.NewClient(&redis.Options{Addr: approvalRedis.Addr()})
	defer client.Close()
	approvalServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(503) }))
	defer approvalServer.Close()
	ingest := httptest.NewServer(http.NotFoundHandler())
	defer ingest.Close()
	cfg := cacheOnlyRuntimeConfig(mainRedis.Addr(), ingest.URL)
	cfg.KIS.ApprovalMode = ""
	fallback := &fakeHTTPApprovalFallback{url: approvalServer.URL, client: approvalServer.Client()}
	dialer := &countingDialer{}
	alerts := &atomicAlerter{}
	_ = runWithDependencies(context.Background(), cfg, slog.New(slog.NewTextHandler(io.Discard, nil)), runDependencies{approvalRedis: client, approvalFallback: fallback, dialer: dialer, alerter: alerts})
	if dialer.calls.Load() != 1 || fallback.calls.Load() == 0 || alerts.calls.Load() == 0 {
		t.Fatalf("recoverable refresh: dials=%d fake REST=%d alerts=%d, want live-key dial and alert", dialer.calls.Load(), fallback.calls.Load(), alerts.calls.Load())
	}
	if value, _ := approvalRedis.Get("kis_mock:websocket:approval_key"); value != "still-live" {
		t.Fatalf("failed refresh replaced live key with %q", value)
	}
}
