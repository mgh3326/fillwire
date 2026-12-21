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

	"github.com/mgh3326/fillwire/internal/eventscheduler"
	"github.com/mgh3326/fillwire/internal/krmovers"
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
	t.Setenv("TEST_UNSET_PYTHON_DSN", "")
	t.Setenv("TEST_UNSET_GO_DSN", "")
	if code := run(context.Background(), []string{"compare", "-from", "2026-12-21T00:00:00Z", "-to", "2026-12-22T00:00:00Z",
		"-python-dsn-env", "TEST_UNSET_PYTHON_DSN", "-go-dsn-env", "TEST_UNSET_GO_DSN"}, &stdout, &stderr); code != exitConfiguration {
		t.Fatalf("missing dsn code %d stderr %s", code, stderr.String())
	}
}
