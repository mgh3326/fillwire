package tosssymbolmaster

import (
	"errors"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
)

func TestWriterCheckCoversExcludedValuationSelectColumns(t *testing.T) {
	for _, check := range writerChecks() {
		if check.table != "public.market_valuation_snapshots" {
			continue
		}
		for _, column := range []string{"market_cap", "raw_payload"} {
			if !strings.Contains(","+check.selectCols+",", ","+column+",") {
				t.Errorf("writer check SELECT columns %q omit %s referenced through EXCLUDED", check.selectCols, column)
			}
		}
		return
	}
	t.Fatal("market_valuation_snapshots writer check missing")
}

func TestGrantCheckClassifiesSchemaLagSeparatelyFromConnectionFailure(t *testing.T) {
	schemaErr := grantCheckError("public.kr_symbol_universe", &pgconn.PgError{Code: "42703"})
	if !errors.Is(schemaErr, ErrWriterGrant) || errors.Is(schemaErr, ErrWriterConnection) {
		t.Fatalf("schema error classification=%v", schemaErr)
	}
	connectionErr := grantCheckError("public.kr_symbol_universe", errors.New("connection reset"))
	if !errors.Is(connectionErr, ErrWriterConnection) || errors.Is(connectionErr, ErrWriterGrant) {
		t.Fatalf("connection error classification=%v", connectionErr)
	}
	serverTransientErr := grantCheckError("public.kr_symbol_universe", &pgconn.PgError{Code: "57014"})
	if !errors.Is(serverTransientErr, ErrWriterConnection) {
		t.Fatalf("transient server error classification=%v", serverTransientErr)
	}
}

func TestConfiguredWriterRoleIsComparedExactly(t *testing.T) {
	if !writerRoleMatches("custom_marketdata_writer", "custom_marketdata_writer") {
		t.Fatal("configured role was rejected")
	}
	if writerRoleMatches("custom_marketdata_writer", "at_marketdata_writer") {
		t.Fatal("configured role was ignored")
	}
}
