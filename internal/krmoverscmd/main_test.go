package krmoverscmd

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/mgh3326/fillwire/internal/krmovers"
)

func TestCollectOutsideSessionWritesNothingAndPrintsATShape(t *testing.T) {
	dir := t.TempDir()
	calendar := filepath.Join(dir, "calendar.json")
	if err := os.WriteFile(calendar, []byte(`{"kr_closed":[]}`), 0600); err != nil {
		t.Fatal(err)
	}
	var stdout, stderr bytes.Buffer
	code := runCollectCLI(context.Background(), []string{
		"-mode", "shadow", "-calendar", calendar, "-shadow-dir", filepath.Join(dir, "shadow"),
		"-now", "2026-11-24T06:45:00Z",
	}, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("exit=%d stderr=%s", code, stderr.String())
	}
	var report publicReport
	if err := json.Unmarshal(stdout.Bytes(), &report); err != nil {
		t.Fatalf("stdout %q: %v", stdout.String(), err)
	}
	if report.Status != "outside_session" || len(report.Surfaces) != 0 || report.RunID == "" {
		t.Fatalf("report=%+v", report)
	}
	if strings.Contains(stdout.String(), `"rows"`) {
		t.Fatalf("public report leaks provider rows: %s", stdout.String())
	}
}

func TestCollectConfigurationValidation(t *testing.T) {
	dir := t.TempDir()
	calendar := filepath.Join(dir, "calendar.json")
	_ = os.WriteFile(calendar, []byte(`{"kr_closed":[]}`), 0600)
	cases := []struct {
		name string
		args []string
		want string
	}{
		{"calendar required", []string{"-mode", "dry"}, "-calendar is required"},
		{"shadow dir required", []string{"-mode", "shadow", "-calendar", calendar}, "shadow mode needs -shadow-dir"},
		{"bad mode", []string{"-mode", "off", "-calendar", calendar}, "-mode must be dry, shadow or write"},
	}
	for _, tc := range cases {
		var stdout, stderr bytes.Buffer
		if code := runCollectCLI(context.Background(), tc.args, &stdout, &stderr); code != ExitConfiguration || !strings.Contains(stderr.String(), tc.want) {
			t.Errorf("%s: code=%d stderr=%q", tc.name, code, stderr.String())
		}
	}
}

func TestWriteModeMissingDSNIsConfigurationErrorWithoutPrintingIt(t *testing.T) {
	dir := t.TempDir()
	calendar := filepath.Join(dir, "calendar.json")
	_ = os.WriteFile(calendar, []byte(`{"kr_closed":[]}`), 0600)
	t.Setenv("KRMOVERS_TEST_EMPTY_DSN", "")
	var stdout, stderr bytes.Buffer
	code := runCollectCLI(context.Background(), []string{
		"-mode", "write", "-calendar", calendar, "-dsn-env", "KRMOVERS_TEST_EMPTY_DSN",
	}, &stdout, &stderr)
	if code != ExitConfiguration || !strings.Contains(stderr.String(), "KRMOVERS_TEST_EMPTY_DSN") || strings.Contains(stderr.String(), "postgres://") {
		t.Fatalf("code=%d stderr=%q", code, stderr.String())
	}
}

type flakyWriter struct{ calls []string }

func (w *flakyWriter) WriteSurface(_ context.Context, _ uuid.UUID, _ time.Time, _ string, surface krmovers.SurfaceReport) (int, bool, error) {
	w.calls = append(w.calls, surface.OrderType)
	if surface.OrderType == "down" {
		return 0, false, errors.New("secret database detail")
	}
	if surface.OrderType == "up" {
		return 0, true, nil
	}
	return len(surface.Rows), false, nil
}

func TestWriteReportFailureIsolationAndAlreadyRecorded(t *testing.T) {
	report := &krmovers.RunReport{RunID: uuid.New(), SnapshotAt: time.Now().UTC(), TradingDate: "2026-11-24"}
	for _, orderType := range []string{"up", "down", "priceTop"} {
		report.Surfaces = append(report.Surfaces, krmovers.SurfaceReport{Surface: "stock:KRX:ALL:" + orderType, OrderType: orderType, Status: krmovers.StatusOK, Rows: make([]krmovers.Row, 1)})
	}
	writer := &flakyWriter{}
	writeReport(context.Background(), report, writer)
	if len(writer.calls) != 3 {
		t.Fatalf("calls=%v", writer.calls)
	}
	if !report.Surfaces[0].AlreadyRecorded || report.Surfaces[0].Written || !report.Surfaces[1].DBError || !report.Surfaces[2].Written || report.Surfaces[2].InsertedRows != 1 {
		t.Fatalf("surfaces=%+v", report.Surfaces)
	}
	encoded, _ := json.Marshal(report)
	if strings.Contains(string(encoded), "secret database detail") {
		t.Fatalf("report leaked database error text: %s", encoded)
	}
}
