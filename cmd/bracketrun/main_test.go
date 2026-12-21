package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mgh3326/fillwire/internal/bracketexec"
	"github.com/mgh3326/fillwire/internal/bracketplan"
	"github.com/mgh3326/fillwire/internal/gokis/kis/ws"
)

func fixtureTime() time.Time {
	return time.Date(2026, 12, 21, 1, 0, 0, 0, time.UTC)
}

func writeConfig(t *testing.T, fields string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "fillwire.toml")
	if err := os.WriteFile(path, []byte("[bracket]\n"+fields), 0600); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestDryRunFixtureDoesNotContactBroker(t *testing.T) {
	var brokerCalls atomic.Int32
	broker := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		brokerCalls.Add(1)
	}))
	defer broker.Close()
	config := writeConfig(t, fmt.Sprintf(`account = "kis_mock"
enabled = true
factortrail_url = %q
token_file = %q
`, broker.URL, filepath.Join(t.TempDir(), "missing")))
	var output, stderr bytes.Buffer
	code := run(t.Context(), []string{"-dry-run", "-plans", "testdata/plans.json", "-config", config},
		&output, &stderr, fixtureTime)
	if code != 0 || stderr.Len() != 0 {
		t.Fatalf("exit %d: %s", code, &stderr)
	}
	lines := strings.Split(strings.TrimSpace(output.String()), "\n")
	if len(lines) != 5 || !strings.HasPrefix(lines[0], "armed ") {
		t.Fatalf("unexpected plan output: %s", &output)
	}
	for i, reason := range []string{"승인", "kis_mock이어야", "가격", "만료"} {
		if !strings.HasPrefix(lines[i+1], "refused ") || !strings.Contains(lines[i+1], reason) {
			t.Errorf("missing refusal reason %q: %s", reason, lines[i+1])
		}
	}
	if calls := brokerCalls.Load(); calls != 0 {
		t.Fatalf("broker received %d requests", calls)
	}
}

func TestDryRunFactortrailConfig(t *testing.T) {
	body, err := os.ReadFile("testdata/plans.json")
	if err != nil {
		t.Fatal(err)
	}
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		if r.Header.Get(bracketplan.TokenHeader) != "stub-token" || r.Method != http.MethodGet {
			t.Error("unexpected Factortrail request")
		}
		w.Write(body)
	}))
	defer server.Close()
	t.Setenv("BRACKET_TEST_TOKEN", "stub-token")
	common := fmt.Sprintf("factortrail_url = %q\ntoken_env = \"BRACKET_TEST_TOKEN\"\n", server.URL)
	for _, tc := range []struct {
		name, fields string
		code         int
	}{
		{"disabled by default", "account = \"kis_mock\"\n", 1},
		{"live config", "account = \"kis_live\"\nenabled = true\n", 1},
		{"enabled", "account = \"kis_mock\"\nenabled = true\n", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			config := writeConfig(t, common+tc.fields)
			var output, stderr bytes.Buffer
			got := run(t.Context(), []string{"-dry-run", "-config", config}, &output, &stderr, fixtureTime)
			if got != tc.code {
				t.Fatalf("exit %d, want %d: %s", got, tc.code, &stderr)
			}
			if tc.code == 0 && !strings.Contains(output.String(), "armed ") {
				t.Fatalf("missing dry-run output: %s", &output)
			}
		})
	}
	if got := requests.Load(); got != 1 {
		t.Fatalf("Factortrail received %d requests, want 1", got)
	}
}

func TestDryRunIsTheDefault(t *testing.T) {
	var output, stderr bytes.Buffer
	code := run(t.Context(), []string{"-plans", "testdata/plans.json"}, &output, &stderr, fixtureTime)
	if code != 0 || !strings.HasPrefix(output.String(), "armed ") {
		t.Fatalf("exit %d: %s%s", code, &output, &stderr)
	}
}

func TestSendRefusesBeforeAnyConnection(t *testing.T) {
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { requests.Add(1) }))
	defer server.Close()
	for _, name := range []string{"KIS_MOCK_APP_KEY", "KIS_MOCK_APP_SECRET", "KIS_MOCK_ACCOUNT_NO", "REDIS_URL"} {
		t.Setenv(name, "")
	}
	t.Setenv("BRACKET_TEST_TOKEN", "stub-token")
	calendar := filepath.Join(t.TempDir(), "calendar.json")
	if err := os.WriteFile(calendar, []byte(`{"kr_closed":[]}`), 0600); err != nil {
		t.Fatal(err)
	}
	common := fmt.Sprintf("account = \"kis_mock\"\nfactortrail_url = %q\ntoken_env = \"BRACKET_TEST_TOKEN\"\n", server.URL)
	full := common + fmt.Sprintf("calendar_file = %q\nhts_id = \"fixture\"\njournal_dsn_env = \"BRACKET_TEST_DSN\"\nbook_session = \"live\"\n", calendar)
	for _, tc := range []struct {
		name, fields, message string
		args                  []string
		code                  int
	}{
		{"disabled falls back to a dry run", full, "dry run으로 실행", nil, 1},
		{"with dry run", full, "함께 쓸 수 없습니다", []string{"-dry-run"}, 2},
		{"with a local plan file", full, "함께 쓸 수 없습니다", []string{"-plans", "testdata/plans.json"}, 2},
		{"incomplete settings", common + "enabled = true\n", "calendar_file", nil, 1},
		{"no book session", strings.Replace(full, `"live"`, `""`, 1) + "enabled = true\n", "book_session", nil, 1},
		{"no mock credentials", full + "enabled = true\n", "configuration_missing", nil, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var output, stderr bytes.Buffer
			args := append([]string{"-send", "-config", writeConfig(t, tc.fields)}, tc.args...)
			code := run(t.Context(), args, &output, &stderr, fixtureTime)
			if code != tc.code || !strings.Contains(stderr.String(), tc.message) {
				t.Fatalf("exit %d: %s", code, &stderr)
			}
		})
	}
	if got := requests.Load(); got != 0 {
		t.Fatalf("a refused send made %d requests", got)
	}
}

func TestResolveRefusesBadArguments(t *testing.T) {
	claim := "6f8656e0-9960-4541-a719-d3696f5994bf"
	for _, args := range [][]string{
		{"-resolve", claim}, {"-order", "123"}, {"-resolve", "x", "-order", "123"}, {"-resolve", claim, "-order", "12a"},
		{"-resolve", claim, "-order", "000"}, {"-send", "-resolve", claim, "-order", "123"},
	} {
		var output, stderr bytes.Buffer
		if code := run(t.Context(), args, &output, &stderr, fixtureTime); code != 2 {
			t.Errorf("%v: exit %d: %s", args, code, &stderr)
		}
	}
}

func TestAccountDigestIgnoresOnlyTheNotation(t *testing.T) {
	if accountDigest("12345678") != accountDigest("12345678-01") || accountDigest("12345678-01") != accountDigest("1234567801") {
		t.Fatal("one account has several digests")
	}
	if accountDigest("12345678-01") == accountDigest("12345679-01") || accountDigest("12345678-01") == accountDigest("12345678-02") {
		t.Fatal("two accounts share a digest")
	}
}

type unavailableKey struct{}

func (unavailableKey) ApprovalKey(context.Context) (string, error) {
	return "", errors.New("fixture outage")
}
func (unavailableKey) Reissue(context.Context) (string, error) {
	return "", errors.New("fixture outage")
}

func TestEveryFillSessionHasItsOwnApprovalProvider(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	providers := 0
	fillFeed{htsID: "fixture", retry: time.Millisecond, relink: time.Millisecond,
		dialer: ws.DialerFunc(func(context.Context, string) (ws.Transport, error) { return nil, errors.New("not reached") }),
		runner: bracketexec.NewRunner(bracketexec.Config{}), logger: slog.New(slog.DiscardHandler),
		approval: func() (ws.ApprovalKeyProvider, error) {
			if providers++; providers == 3 {
				cancel()
			}
			return unavailableKey{}, nil
		}}.run(ctx)
	if providers != 3 {
		t.Fatalf("%d providers for 3 sessions", providers)
	}
}

func TestSplitAccount(t *testing.T) {
	for raw, want := range map[string][2]string{"12345678": {"12345678", "01"}, "12345678-22": {"12345678", "22"}, "1234567801": {"12345678", "01"}} {
		if account, product, ok := splitAccount(raw); !ok || account != want[0] || product != want[1] {
			t.Errorf("%s = %s/%s, %t", raw, account, product, ok)
		}
	}
	if _, _, ok := splitAccount("1234"); ok {
		t.Error("short account accepted")
	}
}
