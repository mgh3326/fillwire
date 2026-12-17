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

type commandFakeNaver struct{ payloads map[string]any }

func (f commandFakeNaver) FetchDomesticStockDefault(_ context.Context, request krmovers.NaverRequest) (any, error) {
	return f.payloads[request.OrderType], nil
}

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
	if report.Status != "outside_session" || len(report.Surfaces) != 0 || report.RunID == "" || report.Failed {
		t.Fatalf("report=%+v", report)
	}
	if !strings.Contains(stdout.String(), `"surfaces":[]`) || !strings.Contains(stdout.String(), `"failed":false`) {
		t.Fatalf("public report shape is not AT's: %s", stdout.String())
	}
	if strings.Contains(stdout.String(), `"rows"`) {
		t.Fatalf("public report leaks provider rows: %s", stdout.String())
	}
}

func TestCollectShadowWritesExactlyTheOfferedRowsWithoutADB(t *testing.T) {
	dir := t.TempDir()
	calendar := filepath.Join(dir, "calendar.json")
	if err := os.WriteFile(calendar, []byte(`{"kr_closed":[]}`), 0600); err != nil {
		t.Fatal(err)
	}
	fetcher := commandFakeNaver{payloads: map[string]any{
		"up":       []any{map[string]any{"itemcode": "005930", "itemname": "삼성전자", "nowPrice": "78500"}},
		"down":     []any{},
		"priceTop": []any{map[string]any{"itemcode": "000660", "itemname": "SK하이닉스", "nowPrice": "120000"}},
	}}
	day := time.Now().UTC()
	for day.Weekday() == time.Saturday || day.Weekday() == time.Sunday {
		day = day.AddDate(0, 0, -1)
	}
	now := time.Date(day.Year(), day.Month(), day.Day(), 1, 0, 0, 123456789, time.UTC) // 10:00 KST
	var stdout, stderr bytes.Buffer
	code := runCollectWithDeps(context.Background(), []string{
		"-mode", "shadow", "-calendar", calendar, "-shadow-dir", filepath.Join(dir, "shadow"),
		"-now", now.Format(time.RFC3339Nano),
	}, &stdout, &stderr, collectDeps{naver: fetcher})
	if code != 0 {
		t.Fatalf("exit=%d stderr=%s stdout=%s", code, stderr.String(), stdout.String())
	}
	var report publicReport
	if err := json.Unmarshal(stdout.Bytes(), &report); err != nil {
		t.Fatal(err)
	}
	if report.Status != "dry_run" || report.SnapshotAt.Format(time.RFC3339) != now.Truncate(time.Second).Format(time.RFC3339) || len(report.Surfaces) != 3 {
		t.Fatalf("report=%+v", report)
	}
	records, err := krmovers.ReadShadow(filepath.Join(dir, "shadow", krmovers.ShadowStream, now.Format("2006-01-02"), "surfaces.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	if len(records) != 3 {
		t.Fatalf("shadow records=%d", len(records))
	}
	if records[0].Surface != "stock:KRX:ALL:up" || len(records[0].Rows) != 1 || records[0].Rows[0].Surface != "domestic_market_stock_default" ||
		records[0].Rows[0].SnapshotAt.Format(time.RFC3339) != now.Truncate(time.Second).Format(time.RFC3339) || records[0].Rows[0].FirstReceivedAt == nil {
		t.Fatalf("first shadow record=%+v", records[0])
	}
	if records[1].Status != krmovers.StatusEmpty || len(records[1].Rows) != 0 || records[2].Rows[0].Symbol != "000660" {
		t.Fatalf("shadow records=%+v", records)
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

type closingShadow struct {
	appended bool
	closeErr error
}

func (s *closingShadow) AppendRun(krmovers.RunReport) error { s.appended = true; return nil }
func (s *closingShadow) Close() error                       { return s.closeErr }

func TestCollectShadowCloseFailureReturnsNonzero(t *testing.T) {
	dir := t.TempDir()
	calendar := filepath.Join(dir, "calendar.json")
	if err := os.WriteFile(calendar, []byte(`{"kr_closed":[]}`), 0600); err != nil {
		t.Fatal(err)
	}
	fetcher := commandFakeNaver{payloads: map[string]any{
		"up":       []any{map[string]any{"itemcode": "005930", "nowPrice": "78500"}},
		"down":     []any{},
		"priceTop": []any{},
	}}
	closer := &closingShadow{closeErr: errors.New("close failed")}
	var stdout, stderr bytes.Buffer
	code := runCollectWithDeps(context.Background(), []string{
		"-mode", "shadow", "-calendar", calendar, "-shadow-dir", filepath.Join(dir, "shadow"),
		"-now", "2026-11-24T01:00:00Z",
	}, &stdout, &stderr, collectDeps{
		naver: fetcher,
		newShadow: func(string, time.Duration, int64) (shadowRunWriter, error) {
			return closer, nil
		},
	})
	if code == 0 || !closer.appended || !strings.Contains(stderr.String(), "shadow close failed") {
		t.Fatalf("code=%d appended=%v stderr=%q", code, closer.appended, stderr.String())
	}
	var report publicReport
	if err := json.Unmarshal(stdout.Bytes(), &report); err != nil || !report.Failed {
		t.Fatalf("report=%+v err=%v", report, err)
	}
}

func TestConfiguredKISRejectsSuppliedButMissingCredentials(t *testing.T) {
	cases := []struct {
		name string
		env  func(*testing.T)
		want string
	}{
		{"gatewayd credential", func(t *testing.T) {
			t.Setenv("KRMOVERS_TEST_TOKEN", "")
			t.Setenv("KRMOVERS_TEST_APP_KEY", "fixture-key")
			t.Setenv("KRMOVERS_TEST_APP_SECRET", "fixture-secret")
		}, "KRMOVERS_TEST_TOKEN"},
		{"app key", func(t *testing.T) {
			t.Setenv("KRMOVERS_TEST_TOKEN", "fixture-token")
			t.Setenv("KRMOVERS_TEST_APP_KEY", "")
			t.Setenv("KRMOVERS_TEST_APP_SECRET", "fixture-secret")
		}, "KRMOVERS_TEST_APP_KEY"},
		{"app secret", func(t *testing.T) {
			t.Setenv("KRMOVERS_TEST_TOKEN", "fixture-token")
			t.Setenv("KRMOVERS_TEST_APP_KEY", "fixture-key")
			t.Setenv("KRMOVERS_TEST_APP_SECRET", "")
		}, "KRMOVERS_TEST_APP_SECRET"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tc.env(t)
			_, err := configuredKIS(options{
				gatewaydURL: "https://gatewayd.example", gatewaydTokenEnv: "KRMOVERS_TEST_TOKEN",
				appKeyEnv: "KRMOVERS_TEST_APP_KEY", appSecretEnv: "KRMOVERS_TEST_APP_SECRET",
				gatewaydProvider: "kis-live",
			})
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("err = %v, want %s unset", err, tc.want)
			}
		})
	}
}

func TestCompareFlagsPairWindowDefaultsAndValidation(t *testing.T) {
	shadow, _, _, window, err := compareFlags([]string{"-shadow", "s.jsonl"}, &bytes.Buffer{})
	if err != nil || shadow != "s.jsonl" || window != defaultPairWindow || defaultPairWindow != 150*time.Second {
		t.Fatalf("defaults: shadow=%q window=%v err=%v", shadow, window, err)
	}
	_, _, _, window, err = compareFlags([]string{"-shadow", "s.jsonl", "-pair-window", "0"}, &bytes.Buffer{})
	if err != nil || window != 0 {
		t.Fatalf("exact-time window 0: window=%v err=%v", window, err)
	}
	if _, _, _, _, err = compareFlags([]string{"-shadow", "s.jsonl", "-pair-window", "-1s"}, &bytes.Buffer{}); err == nil || !strings.Contains(err.Error(), "-pair-window") {
		t.Fatalf("negative window err = %v", err)
	}
}
