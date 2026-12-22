package markettapcmd

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/jackc/pgx/v5"

	"github.com/mgh3326/fillwire/internal/kisread"
	"github.com/mgh3326/fillwire/internal/krcandles"
	"github.com/mgh3326/fillwire/internal/marketminute"
	"github.com/mgh3326/fillwire/internal/minutepg"
)

// grantDB answers the privilege check: the "table column privilege" triples it
// lacks.
type grantDB struct {
	lacks []string
	err   error

	positions []int32
}

func (g *grantDB) QueryRow(_ context.Context, _ string, args ...any) pgx.Row {
	tables, columns, privileges := args[0].([]string), args[1].([]string), args[2].([]string)
	g.positions = nil
	for i := range tables {
		if slices.Contains(g.lacks, tables[i]+" "+columns[i]+" "+privileges[i]) {
			g.positions = append(g.positions, int32(i+1))
		}
	}
	return g
}

func (g *grantDB) Scan(dest ...any) error {
	if g.err == nil {
		*dest[0].(*[]int32) = g.positions
	}
	return g.err
}

// countDB takes every insert, standing for a table the writer keeps trying.
type countDB struct{ inserts int }

func (d *countDB) Begin(context.Context) (krcandles.Tx, error) { return d, nil }
func (d *countDB) Exec(context.Context, string, ...any) (int64, error) {
	d.inserts++
	return 1, nil
}
func (d *countDB) Commit(context.Context) error   { return nil }
func (d *countDB) Rollback(context.Context) error { return nil }

// Missing column UPDATE: one ERROR line, the field in the poll report, the
// writer carries on, and the field goes once a later check passes.
func TestKRMissingPrivilegeIsReportedUntilGranted(t *testing.T) {
	var logs bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logs, nil))
	calendar, err := marketminute.LoadCalendar([]byte(`{}`))
	if err != nil {
		t.Fatal(err)
	}
	table := &countDB{}
	pg, err := krcandles.NewPGWriter(table, calendar, nil)
	if err != nil {
		t.Fatal(err)
	}
	grants := &grantDB{err: errors.New("connection reset")}
	writer := &krWriter{mode: krcandles.ModeWrite, sink: krcandles.NewPollerSink(pg),
		privileges: &minutepg.Monitor{Logger: logger, Check: func(ctx context.Context) ([]string, error) {
			return minutepg.Missing(ctx, grants, krcandles.WriteNeeds())
		}}}
	ctx := context.Background()
	poll := func(minute int) krReport {
		t.Helper()
		missing := writer.privileges.Poll(ctx)
		writer.sink.StartBatch(time.Now())
		at := time.Date(2026, 11, 30, 1, minute, 0, 0, time.UTC)
		err := writer.sink.WriteRead(ctx, marketminute.Target{Market: "kr", Symbol: "005930", Venue: krcandles.VenueKRX}, at.Add(time.Minute), []marketminute.Bar{{
			TimeUTC: at, SessionDate: time.Date(2026, 11, 30, 0, 0, 0, 0, time.UTC), Symbol: "005930", Venue: krcandles.VenueKRX,
			SessionSegment: marketminute.SegmentKRXRegular, Source: krcandles.SourceKIS, Open: "1", High: "1", Low: "1", Close: "1", Volume: "1"}})
		if err != nil {
			t.Fatal(err)
		}
		return writer.logReport(logger, nil, missing)
	}

	if report := poll(0); report.MissingPrivileges != nil || strings.Contains(logs.String(), "level=ERROR") ||
		!strings.Contains(logs.String(), "privilege_check_failed") || strings.Contains(logs.String(), "missing_privileges") {
		t.Fatalf("a failed check is not missing: %+v\n%s", report, &logs)
	}
	logs.Reset()
	grants.err, grants.lacks = nil, []string{"public.kr_candles_1m session_date_kst UPDATE"}
	want := []string{"public.kr_candles_1m UPDATE(session_date_kst)"}
	for minute := 1; minute <= 2; minute++ {
		if report := poll(minute); !slices.Equal(report.MissingPrivileges, want) || report.Result.Inserted != 1 {
			t.Fatalf("report %+v", report)
		}
	}
	if got := logs.String(); strings.Count(got, "level=ERROR") != 1 || !strings.Contains(got, want[0]) ||
		!strings.Contains(got, `\"missing_privileges\":[\"`+want[0]) {
		t.Fatalf("log %s", got)
	}
	logs.Reset()
	grants.lacks = nil
	if report := poll(3); report.MissingPrivileges != nil || strings.Contains(logs.String(), "missing_privileges") {
		t.Fatalf("after the grant: %+v\n%s", report, &logs)
	}
	if table.inserts != 4 {
		t.Fatalf("writes attempted %d, want one a poll", table.inserts)
	}
}

// A one-shot US run that refused a bar must not exit 0; the other bars are
// written and the refusal is in the report.
func TestUSOnceFailsOnARefusedBar(t *testing.T) {
	label := time.Now().Add(-5 * time.Minute).In(marketminute.Eastern)
	kis := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		// The second row is older than the table's first bar start.
		fmt.Fprintf(writer, `{"rt_cd":"0","output2":[{"xymd":%q,"xhms":%q,"open":"1","high":"1","low":"1","last":"1","evol":"1","eamt":"1"},{"xymd":"19990104","xhms":"100000","open":"1","high":"1","low":"1","last":"1","evol":"1","eamt":"1"}]}`,
			label.Format("20060102"), label.Format("150405"))
	}))
	t.Cleanup(kis.Close)
	mini := miniredis.RunT(t)
	if err := mini.Set(kisread.AccessTokenLiveKey,
		fmt.Sprintf(`{"access_token":"fixture-token","expires_at":%d}`, time.Now().Add(time.Hour).Unix())); err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	calendar, targets := filepath.Join(dir, "calendar.json"), filepath.Join(dir, "targets.json")
	writeFile(t, calendar, `{}`)
	writeFile(t, targets, `{"targets":[{"market":"us","symbol":"NVDA","venue":"NASD"}]}`)
	t.Setenv("FILLWIRE_TEST_APP_KEY", "k")
	t.Setenv("FILLWIRE_TEST_APP_SECRET", "s")
	var stdout, stderr bytes.Buffer
	code := Run([]string{
		"-enabled", "-once", "-calendar", calendar, "-targets", targets, "-db-writer", "dry",
		"-host", kis.URL, "-token-redis", "redis://" + mini.Addr(),
		"-app-key-env", "FILLWIRE_TEST_APP_KEY", "-app-secret-env", "FILLWIRE_TEST_APP_SECRET",
	}, &stdout, &stderr)
	log := stderr.String()
	if code != 1 || !strings.Contains(log, "분봉 1건이 거부되어 public.us_candles_1m") ||
		!strings.Contains(log, `\"would_write\":1`) || !strings.Contains(log, `\"refused\":1`) || !strings.Contains(log, `\"class\":\"guard\"`) {
		t.Fatalf("exit %d stderr %q", code, log)
	}
}
