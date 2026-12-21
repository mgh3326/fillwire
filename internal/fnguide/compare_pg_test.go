package fnguide

import (
	"context"
	"fmt"
	"net/url"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/mgh3326/fillwire/internal/krmovers"
)

func fnguideScratchDSN(t *testing.T, adminDSN, database string, runtimeParams map[string]string) string {
	t.Helper()
	u, err := url.Parse(adminDSN)
	if err != nil || (u.Scheme != "postgres" && u.Scheme != "postgresql") {
		t.Fatal("FNGUIDE_CI_ADMIN_DSN must be a postgres:// URL")
	}
	query := u.Query()
	query.Del("dbname")
	query.Del("database")
	for key, value := range runtimeParams {
		query.Set(key, value)
	}
	u.RawQuery = query.Encode()
	u.Path = "/" + database
	return u.String()
}

// seedCompareDatabase creates a scratch database holding the compare-column
// projection of the FnGuide tables and one complete day of observations.
func seedCompareDatabase(t *testing.T, ctx context.Context, admin *pgx.Conn, adminDSN, symbol, date string) (string, func()) {
	t.Helper()
	database := fmt.Sprintf("fnguide_compare_ci_%d", time.Now().UnixNano())
	if _, err := admin.Exec(ctx, "CREATE DATABASE "+pgx.Identifier{database}.Sanitize()); err != nil {
		t.Fatal(err)
	}
	cleanup := func() {
		_, _ = admin.Exec(context.Background(), "DROP DATABASE IF EXISTS "+pgx.Identifier{database}.Sanitize()+" WITH (FORCE)")
	}
	conn, err := pgx.Connect(ctx, fnguideScratchDSN(t, adminDSN, database, nil))
	if err != nil {
		cleanup()
		t.Fatal(err)
	}
	defer conn.Close(ctx)
	schema, err := os.ReadFile("testdata/compare_schema.sql")
	if err != nil {
		cleanup()
		t.Fatal(err)
	}
	if _, err := conn.Exec(ctx, string(schema)); err != nil {
		cleanup()
		t.Fatal(err)
	}
	for _, page := range Pages {
		if _, err := conn.Exec(ctx, `INSERT INTO public.collection_observations
(source,dataset,page,symbol,observed_date,status,reason,row_count,company_name,source_url,backfilled)
VALUES ('fnguide',$1,$2,$3,$4::text::date,'ok','',1,'테스트종목','https://example.invalid/'||$2,false)`,
			DatasetOf(page), page, symbol, date); err != nil {
			cleanup()
			t.Fatal(err)
		}
	}
	return database, cleanup
}

// TestPostgresFnGuideCompareIgnoresSessionDateStyle runs CompareDBs on two
// connections whose DateStyle starts as "SQL, DMY" (observed_date::text would
// render 21/12/2026). Complete, identical captures must still report
// coverage=complete and parity=true. It runs only when FNGUIDE_CI_ADMIN_DSN
// points at the CI PostgreSQL service.
func TestPostgresFnGuideCompareIgnoresSessionDateStyle(t *testing.T) {
	adminDSN := os.Getenv("FNGUIDE_CI_ADMIN_DSN")
	if adminDSN == "" {
		t.Skip("FNGUIDE_CI_ADMIN_DSN is set only for the CI PostgreSQL fixture")
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	admin, err := pgx.Connect(ctx, adminDSN)
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close(context.Background())

	const symbol, date = "005930", "2026-12-21"
	referenceDB, cleanupReference := seedCompareDatabase(t, ctx, admin, adminDSN, symbol, date)
	defer cleanupReference()
	candidateDB, cleanupCandidate := seedCompareDatabase(t, ctx, admin, adminDSN, symbol, date)
	defer cleanupCandidate()

	dmy := map[string]string{"DateStyle": "SQL, DMY"}
	reference, err := krmovers.OpenPG(ctx, fnguideScratchDSN(t, adminDSN, referenceDB, dmy), krmovers.DefaultRole)
	if err != nil {
		t.Fatal(err)
	}
	defer reference.Close()
	candidate, err := krmovers.OpenPG(ctx, fnguideScratchDSN(t, adminDSN, candidateDB, dmy), krmovers.DefaultRole)
	if err != nil {
		t.Fatal(err)
	}
	defer candidate.Close()

	// Precondition: the pools really render dates in the hostile style.
	var rendered string
	if err := reference.QueryRow(ctx, `SELECT observed_date::text FROM public.collection_observations LIMIT 1`).Scan(&rendered); err != nil {
		t.Fatal(err)
	}
	if rendered != "21/12/2026" {
		t.Fatalf("session DateStyle precondition not met: observed_date::text = %q", rendered)
	}

	window := CompareWindow{FromDate: date, ToDate: "2026-12-22", ExpectedSymbols: map[string][]string{date: {symbol}}}
	report, err := CompareDBs(ctx, reference, candidate, window)
	if err != nil {
		t.Fatal(err)
	}
	if report.Coverage != "complete" || report.Inconclusive || !report.Parity {
		t.Fatalf("compare under DateStyle SQL, DMY: %+v", report)
	}
	if rows := report.Tables["collection_observations"]; rows.ReferenceRows != len(Pages) || rows.CandidateRows != len(Pages) {
		t.Fatalf("observation rows %+v", rows)
	}
}
