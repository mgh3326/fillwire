package fnguide

import (
	"strings"
	"testing"
	"time"
)

func TestCanonicalRowsAreStableAcrossScalarTypes(t *testing.T) {
	at := time.Date(2026, 11, 25, 7, 0, 0, 123456789, time.UTC)
	values := []any{"fnguide", nil, true, int16(2), int32(3), int64(4), []byte("text"), at}
	key := rowKey(values, []int{0, 1, 2})
	payload := rowPayload(values)
	if key != `["fnguide",null,true]` {
		t.Fatalf("key %s", key)
	}
	wantPayload := `["fnguide",null,true,2,3,4,"text","2026-11-25T07:00:00.123456789Z"]`
	if payload != wantPayload {
		t.Fatalf("payload %s", payload)
	}
	if rowKey([]any{nil}, []int{0}) == rowKey([]any{"null"}, []int{0}) || rowKey([]any{true}, []int{0}) == rowKey([]any{"true"}, []int{0}) || rowKey([]any{int64(1)}, []int{0}) == rowKey([]any{"1"}, []int{0}) {
		t.Fatal("canonical keys collapse distinct scalar types")
	}
}

func TestCompareRowMapsSeparatesMissingUnexpectedAndChanged(t *testing.T) {
	reference := map[string]string{"same": "1", "missing": "1", "changed": "1"}
	candidate := map[string]string{"same": "1", "unexpected": "1", "changed": "2"}
	result := compareRowMaps(reference, candidate, 2)
	if result.ReferenceRows != 3 || result.CandidateRows != 3 || result.Missing != 1 || result.Unexpected != 1 || result.Changed != 1 {
		t.Fatalf("result %#v", result)
	}
	if len(result.MissingKeys) != 1 || len(result.UnexpectedKeys) != 1 || len(result.ChangedKeys) != 1 {
		t.Fatalf("samples %#v", result)
	}
}

func TestCompareRejectsInvalidWindowBeforeTouchingDatabases(t *testing.T) {
	if _, err := CompareDBs(t.Context(), nil, nil, CompareWindow{FromDate: "2026-11-25", ToDate: "2026-11-25"}); err == nil {
		t.Fatal("accepted an empty date window")
	}
}

func TestCompareTableSpecsTargetOnlyFnGuideRows(t *testing.T) {
	for _, spec := range compareTables {
		if spec.name == "" || spec.query == "" || len(spec.keyIndexes) == 0 {
			t.Fatalf("incomplete spec %#v", spec)
		}
		if spec.name != "collection_observations" && spec.name != "financial_statement_confirmations" && !containsFold(spec.query, "WHERE source='fnguide'") {
			t.Errorf("%s does not filter source rows", spec.name)
		}
	}
}

func containsFold(text, needle string) bool { return strings.Contains(text, needle) }

func compareSpec(t *testing.T, name string) compareTableSpec {
	t.Helper()
	for _, spec := range compareTables {
		if spec.name == name {
			return spec
		}
	}
	t.Fatalf("missing compare spec %s", name)
	return compareTableSpec{}
}

func TestConfirmationCompareIncludesReferencedRevisionPayload(t *testing.T) {
	spec := compareSpec(t, "financial_statement_confirmations")
	for _, projection := range []string{
		"v.period_label", "v.value::text", "v.value_reason", "v.unit", "v.digit",
		"v.line_level", "v.parent_account_code", "v.line_seq", "v.observed_date::text", "v.backfilled",
	} {
		if !strings.Contains(spec.query, projection) {
			t.Errorf("confirmation compare omits %s", projection)
		}
	}
}
