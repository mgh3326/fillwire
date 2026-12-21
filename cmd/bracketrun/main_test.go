package main

import (
	"bytes"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/mgh3326/fillwire/internal/bracketjournal"
	"github.com/mgh3326/fillwire/internal/bracketplan"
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
calendar_file = "/not/read/by/local/fixtures.json"
`, broker.URL, filepath.Join(t.TempDir(), "missing")))
	var output, stderr bytes.Buffer
	code := run(t.Context(), []string{"-dry-run", "-plans", "testdata/plans.json", "-config", config},
		&output, &stderr, fixtureTime)
	if code != 0 || stderr.Len() != 0 {
		t.Fatalf("exit %d: %s", code, &stderr)
	}
	lines := strings.Split(strings.TrimSpace(output.String()), "\n")
	if len(lines) != 5 || !strings.HasPrefix(lines[0], "wait ") {
		t.Fatalf("unexpected plan output: %s", &output)
	}
	for _, part := range []string{"전송하지 않음", "reason=calendar_unavailable", "sha256="} {
		if !strings.Contains(lines[0], part) {
			t.Errorf("missing %q: %s", part, lines[0])
		}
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
			if tc.code == 0 && !strings.Contains(output.String(), "wait ") {
				t.Fatalf("missing dry-run output: %s", &output)
			}
		})
	}
	if got := requests.Load(); got != 1 {
		t.Fatalf("Factortrail received %d requests, want 1", got)
	}
}

func TestRequiresDryRunBeforeReadingPlans(t *testing.T) {
	var stderr bytes.Buffer
	code := run(t.Context(), []string{"-plans", "missing.json"}, &bytes.Buffer{}, &stderr, fixtureTime)
	if code != 2 || !strings.Contains(stderr.String(), "-dry-run") {
		t.Fatalf("exit %d: %s", code, &stderr)
	}
}

func TestSendRequiresExplicitMockGateAndRejectsFixtures(t *testing.T) {
	t.Setenv("BRACKET_TEST_TOKEN", "stub-token")
	config := writeConfig(t, "account = \"kis_mock\"\nenabled = true\nfactortrail_url = \"https://factortrail.example\"\ntoken_env = \"BRACKET_TEST_TOKEN\"\n")
	for _, tc := range []struct {
		args []string
		code int
		want string
	}{
		{[]string{"-send", "-config", config}, 1, "send_enabled"},
		{[]string{"-send", "-plans", "missing.json"}, 2, "-plans"},
		{[]string{"-send", "-dry-run"}, 2, "중 하나"},
		{[]string{"-send", "-loop"}, 2, "-loop"},
	} {
		var stderr bytes.Buffer
		if code := run(t.Context(), tc.args, &bytes.Buffer{}, &stderr, fixtureTime); code != tc.code || !strings.Contains(stderr.String(), tc.want) {
			t.Fatalf("%v exit %d: %s", tc.args, code, &stderr)
		}
	}
}

func TestSendRevalidatesApprovalBeforeClaim(t *testing.T) {
	now := fixtureTime()
	raw, err := os.ReadFile("testdata/plans.json")
	if err != nil {
		t.Fatal(err)
	}
	fixture, err := bracketplan.Decode(raw)
	if err != nil {
		t.Fatal(err)
	}
	p := fixture.Plans[0]
	key := bracketjournal.PlanKey{ID: uuid.MustParse(p.ID), Version: p.Version}
	sha, err := p.SHA256()
	if err != nil {
		t.Fatal(err)
	}
	newer := p
	newer.Version++
	changed := p
	changed.AutoStop = new(true)
	for _, tc := range []struct {
		name   string
		plans  []bracketplan.Plan
		readAt string
		want   bool
	}{
		{"unchanged", []bracketplan.Plan{p}, now.Format(time.RFC3339), true},
		{"absent", nil, now.Format(time.RFC3339), false},
		{"superseded", []bracketplan.Plan{p, newer}, now.Format(time.RFC3339), false},
		{"changed", []bracketplan.Plan{changed}, now.Format(time.RFC3339), false},
		{"clock disagrees", []bracketplan.Plan{p}, now.Add(-time.Hour).Format(time.RFC3339), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			response := bracketplan.Response{Plans: tc.plans, PageReadAts: []string{tc.readAt}}
			if got := stillApproved(response, key, sha, now); got != tc.want {
				t.Fatalf("stillApproved = %t, want %t", got, tc.want)
			}
		})
	}
}

func TestReconcileModeUsesMockGateWithoutPlanCredentials(t *testing.T) {
	cfg := writeConfig(t, "account = \"kis_mock\"\nenabled = true\n")
	claim := "6f8656e0-9960-4541-a719-d3696f5994bf"
	for _, tc := range []struct {
		options []string
		code    int
		want    string
	}{
		{[]string{"-reconcile", claim, "-order-number", "123"}, 1, "send_enabled"},
		{[]string{"-reconcile", claim, "-order-number", "abc"}, 2, "숫자 -order-number"},
		{[]string{"-reconcile", claim, "-order-number", "123", "-send"}, 2, "-reconcile CLAIM"},
		{[]string{"-order-number", "123"}, 2, "-reconcile CLAIM"},
		{[]string{"-reconcile", "", "-send"}, 2, "-reconcile CLAIM"},
	} {
		var stderr bytes.Buffer
		args := append([]string{"-config", cfg}, tc.options...)
		if got := run(t.Context(), args, &bytes.Buffer{}, &stderr, fixtureTime); got != tc.code || !strings.Contains(stderr.String(), tc.want) {
			t.Fatalf("args %v: exit %d, want %d: %s", tc.options, got, tc.code, &stderr)
		}
	}
}
