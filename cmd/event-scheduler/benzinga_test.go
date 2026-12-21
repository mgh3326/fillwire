package main

import (
	"bytes"
	"context"
	"strings"
	"testing"

	"github.com/mgh3326/fillwire/internal/eventscheduler"
	"github.com/mgh3326/fillwire/internal/marketevents"
)

func TestBenzingaDefaultOff(t *testing.T) {
	for _, flag := range []string{"", "false", "TRUE", " true "} {
		t.Run("flag_"+flag, func(t *testing.T) {
			read := func(name string) string {
				if name != benzingaEnabledEnv {
					t.Fatalf("disabled source touched %s", name)
				}
				return flag
			}
			open := func(context.Context, string, string) (marketevents.BenzingaStore, func(), error) {
				t.Fatal("disabled source opened a database")
				return nil, nil, nil
			}
			specs, close, err := buildBenzingaSpecs(context.Background(), eventscheduler.RuntimeConfig{}, read, open)
			if err != nil || len(specs) != 0 {
				t.Fatalf("disabled source registered a provider poll: specs=%d err=%v", len(specs), err)
			}
			close()
		})
	}
	t.Setenv(benzingaEnabledEnv, "")
	t.Setenv(benzingaWriteEnv, "true")
	var out, stderr bytes.Buffer
	code := run(context.Background(), []string{"benzinga-calendars", "-slot", "2026-12-21T12:30:00Z"}, &out, &stderr)
	if code != exitUsage || out.Len() != 0 || !strings.Contains(stderr.String(), benzingaEnabledEnv) {
		t.Fatalf("disabled CLI code=%d stderr=%s", code, &stderr)
	}
}

func TestBenzingaWritesRequireSeparateOptIn(t *testing.T) {
	read := func(name string) string {
		switch name {
		case benzingaEnabledEnv:
			return "true"
		case benzingaKeyEnv:
			return "fixture-credential"
		case benzingaWriteEnv:
			return ""
		default:
			t.Fatalf("read-only setup read %s", name)
			return ""
		}
	}
	specs, close, err := buildBenzingaSpecs(context.Background(), eventscheduler.RuntimeConfig{}, read, nil)
	if err != nil || len(specs) != 1 || specs[0].Source.(*marketevents.BenzingaSource).Writer != nil {
		t.Fatalf("expected one read-only collector, got %d specs and %v", len(specs), err)
	}
	close()
}
