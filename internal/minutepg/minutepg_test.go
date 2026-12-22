package minutepg

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"slices"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// answer is a Querier that says which of the asked triples are missing.
type answer struct {
	missing []int32
	err     error
	args    []any
}

func (a *answer) QueryRow(_ context.Context, _ string, args ...any) pgx.Row {
	a.args = args
	return a
}

func (a *answer) Scan(dest ...any) error {
	if a.err == nil {
		*dest[0].(*[]int32) = a.missing
	}
	return a.err
}

func TestMissingNamesTableAndColumns(t *testing.T) {
	needs := []Need{
		{Table: "public.a", Privilege: "INSERT"},
		{Table: "public.a", Privilege: "UPDATE", Columns: []string{"x", "y", "z"}},
		{Table: "public.b", Privilege: "SELECT", Columns: []string{"k"}},
	}
	db := &answer{missing: []int32{2, 3, 5}}
	got, err := Missing(context.Background(), db, needs)
	if err != nil {
		t.Fatal(err)
	}
	if want := []string{"public.a INSERT", "public.a UPDATE(x, z)"}; !slices.Equal(got, want) {
		t.Fatalf("missing %q, want %q", got, want)
	}
	columns := db.args[1].([]string)
	if want := []string{"", "", "x", "y", "z", "k"}; !slices.Equal(columns, want) {
		t.Fatalf("asked %q", columns)
	}
	// One schema USAGE question for both tables, asked first and named as such.
	tables, privileges := db.args[0].([]string), db.args[2].([]string)
	if tables[0] != "public" || privileges[0] != "USAGE" || slices.Index(privileges[1:], "USAGE") >= 0 {
		t.Fatalf("asked %q %q", tables, privileges)
	}
	db.missing = []int32{1}
	if got, err := Missing(context.Background(), db, needs); err != nil || !slices.Equal(got, []string{"schema public USAGE"}) {
		t.Fatalf("missing %q %v", got, err)
	}
	db.missing = []int32{}
	if got, err := Missing(context.Background(), db, needs); err != nil || len(got) != 0 {
		t.Fatalf("nothing missing: %q %v", got, err)
	}
}

func TestMonitorLogsOnceAndClears(t *testing.T) {
	var out bytes.Buffer
	var missing []string
	var checkErr error
	checks := 0
	monitor := &Monitor{Logger: slog.New(slog.NewTextHandler(&out, nil)), Check: func(context.Context) ([]string, error) {
		checks++
		return missing, checkErr
	}}
	ctx := context.Background()

	// A failed check is not a missing privilege.
	checkErr = errors.New("dsn=postgres://secret@host")
	if got := monitor.Poll(ctx); got != nil {
		t.Fatalf("failed check reported %q", got)
	}
	if log := out.String(); !strings.Contains(log, "level=WARN") || !strings.Contains(log, "privilege_check_failed") ||
		strings.Contains(log, "level=ERROR") || strings.Contains(log, "secret") {
		t.Fatalf("log %q", log)
	}

	out.Reset()
	checkErr, missing = nil, []string{"public.t UPDATE(c)", "public.u INSERT"}
	for range 2 {
		if got := monitor.Poll(ctx); !slices.Equal(got, missing) {
			t.Fatalf("missing %q", got)
		}
	}
	if log := out.String(); strings.Count(log, "level=ERROR") != 1 || !strings.Contains(log, "public.t UPDATE(c); public.u INSERT") {
		t.Fatalf("want one ERROR line: %q", log)
	}

	// A later failed check keeps what is known.
	checkErr = &pgconn.PgError{Code: "57014"}
	if got := monitor.Poll(ctx); !slices.Equal(got, missing) {
		t.Fatalf("after a failed check: %q", got)
	}

	checkErr, missing = nil, nil
	if got := monitor.Poll(ctx); got != nil {
		t.Fatalf("after the grant: %q", got)
	}
	// Nothing left to learn: no further checks.
	before := checks
	if got := monitor.Poll(ctx); got != nil || checks != before {
		t.Fatalf("checked again (%d) %q", checks, got)
	}
	if got := (*Monitor)(nil).Poll(ctx); got != nil {
		t.Fatalf("nil monitor %q", got)
	}
}
