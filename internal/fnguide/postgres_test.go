package fnguide

import (
	"errors"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/mgh3326/fillwire/internal/decimaltext"
)

func testFact(value, reason string) StatementFact {
	var valuePtr *string
	if value != "" {
		valuePtr = &value
	}
	var reasonPtr *string
	if reason != "" {
		reasonPtr = &reason
	}
	return StatementFact{
		Category: "income", AccountCode: "A1", AccountName: "매출액", AccountGroup: "", Qualifier: "",
		PeriodEnd: CivilDate(2025, 12, 31), PeriodScope: "annual", PeriodLabel: "2025/12", Value: valuePtr, ValueReason: reasonPtr,
	}
}

func TestStatementWritePlanFirstAndUnchangedAndChanged(t *testing.T) {
	fact := testFact("100.00", "")
	observed := CivilDate(2026, 1, 2)
	plans := planStatementWrites([]StatementFact{fact}, nil, observed)
	if len(plans) != 1 || !plans[0].NewRevision || plans[0].RevisionSeq != 1 {
		t.Fatalf("first plan %#v", plans)
	}

	history := map[FactKey][]confirmedRevision{
		fact.Key(): {{
			ObservedDate: CivilDate(2026, 1, 1), RevisionSeq: 1, ValueID: 42, Value: fact.Value, ConfirmationID: 7,
		}},
	}
	plans = planStatementWrites([]StatementFact{fact}, history, observed)
	if len(plans) != 1 || plans[0].NewRevision || plans[0].ValueID != 42 {
		t.Fatalf("unchanged plan %#v", plans)
	}

	changed := testFact("101", "")
	plans = planStatementWrites([]StatementFact{changed}, history, observed)
	if len(plans) != 1 || !plans[0].NewRevision || plans[0].RevisionSeq != 2 {
		t.Fatalf("changed plan %#v", plans)
	}
}

func TestStatementWritePlanUsesConfirmationDateNotLatestRevision(t *testing.T) {
	fact := testFact("100", "")
	day1 := CivilDate(2026, 1, 1)
	day2 := CivilDate(2026, 1, 2)
	day3 := CivilDate(2026, 1, 3)
	oldValue := "100"
	otherValue := "200"
	history := map[FactKey][]confirmedRevision{
		fact.Key(): {
			{ObservedDate: day2, RevisionSeq: 2, ValueID: 22, Value: &otherValue, ConfirmationID: 22},
			{ObservedDate: day1, RevisionSeq: 1, ValueID: 11, Value: &oldValue, ConfirmationID: 11},
			{ObservedDate: day3, RevisionSeq: 2, ValueID: 22, Value: &otherValue, ConfirmationID: 33},
		},
	}
	plans := planStatementWrites([]StatementFact{fact}, history, day2)
	if len(plans) != 1 || !plans[0].NewRevision || plans[0].RevisionSeq != 3 {
		t.Fatalf("backfill-aware plan %#v", plans)
	}

	unchangedAtDay1 := planStatementWrites([]StatementFact{fact}, history, day1)
	if len(unchangedAtDay1) != 1 || unchangedAtDay1[0].NewRevision || unchangedAtDay1[0].ValueID != 11 {
		t.Fatalf("day-one confirmation plan %#v", unchangedAtDay1)
	}
}

func TestStatementStateEqualityUsesExactDecimalSemantics(t *testing.T) {
	one := "1.0"
	onePointZeroZero := "1.00"
	if !decimaltext.EqualPtr(&one, &onePointZeroZero) {
		t.Fatal("decimal scale must not create a revision")
	}
	missing := "missing"
	if !statementStateEqual(nil, &missing, nil, &missing) {
		t.Fatal("same missing reason must be unchanged")
	}
	unparsable := "unparsable"
	if statementStateEqual(nil, &missing, nil, &unparsable) {
		t.Fatal("different null reasons must revise")
	}
}

func TestNumericArgPreservesDecimalValue(t *testing.T) {
	text := "-1234.50"
	value, ok := numericArg(&text).(pgtype.Numeric)
	if !ok || !value.Valid {
		t.Fatalf("numeric %#v", numericArg(&text))
	}
	if value.Int == nil || value.Int.String() != "-123450" || value.Exp != -2 {
		t.Fatalf("numeric int=%v exp=%d", value.Int, value.Exp)
	}
	if numericArg(nil) != nil {
		t.Fatal("NULL numeric must remain nil")
	}
}

func TestWriterPrivilegeContractIsInsertAndSelectOnly(t *testing.T) {
	privileges := RequiredWriterPrivileges()
	for table, entries := range privileges {
		if len(entries) == 0 {
			t.Fatalf("%s has no entries", table)
		}
		for _, entry := range entries {
			kind, columns, found := strings.Cut(entry, ":")
			if !found || columns == "" {
				t.Fatalf("%s malformed entry %q", table, entry)
			}
			if kind != "INSERT" && kind != "SELECT" {
				t.Fatalf("%s requires forbidden privilege %s", table, kind)
			}
		}
	}
	if len(RequiredSequences()) != 5 || len(RequiredUniverseColumns()) != 4 {
		t.Fatalf("grant contract sequences=%v universe=%v", RequiredSequences(), RequiredUniverseColumns())
	}
}

func TestTransientWriteErrorClassification(t *testing.T) {
	for _, code := range []string{"40001", "40P01"} {
		if !IsTransientWriteError(&pgconn.PgError{Code: code}) {
			t.Fatalf("%s not transient", code)
		}
	}
	if IsTransientWriteError(&pgconn.PgError{Code: "23505"}) {
		t.Fatal("unique violation must not be transient")
	}
	if !IsTransientWriteError(io.ErrUnexpectedEOF) {
		t.Fatal("connection EOF must be transient")
	}
	if IsTransientWriteError(errors.New("constraint failed")) {
		t.Fatal("ordinary error must not be transient")
	}
}

func TestPlanHandlesNullMissingCells(t *testing.T) {
	fact := testFact("", "missing")
	plans := planStatementWrites([]StatementFact{fact}, nil, time.Now())
	if len(plans) != 1 || !plans[0].NewRevision {
		t.Fatalf("missing-cell plan %#v", plans)
	}
}

func TestInsertRowsAffectedCountsOnlyInsertedRows(t *testing.T) {
	if got := insertRowsAffected(pgconn.NewCommandTag("INSERT 0 1")); got != 1 {
		t.Fatalf("inserted count=%d", got)
	}
	if got := insertRowsAffected(pgconn.NewCommandTag("INSERT 0 0")); got != 0 {
		t.Fatalf("conflict count=%d", got)
	}
}

func TestWriterPreflightIncludesNamedConflictColumns(t *testing.T) {
	for table, want := range map[string][]string{
		"collection_observations": {"id", "source", "dataset", "page", "symbol", "observed_date"},
		"consensus_estimates":     {"source", "symbol", "metric", "lookback", "observed_date", "revision_seq"},
		"analyst_reports":         {"source", "symbol", "report_hash"},
	} {
		selected := map[string]bool{}
		for _, entry := range RequiredWriterPrivileges()[table] {
			if columns, ok := strings.CutPrefix(entry, "SELECT:"); ok {
				for _, column := range strings.Split(columns, ",") {
					selected[column] = true
				}
			}
		}
		for _, column := range want {
			if !selected[column] {
				t.Errorf("%s.%s is missing SELECT in preflight", table, column)
			}
		}
	}
}
