package fnguide

import "testing"

func TestCompareCanonicalizesNumericScaleExactly(t *testing.T) {
	for input, want := range map[string]string{
		"100.0": "100", "100.00": "100", "-37.50": "-37.5", "00012.3400": "12.34",
		"0.000": "0", "-0.00": "0", "1e3": "1000", "1.2300e-2": "0.0123",
	} {
		if got := canonicalNumericText(input); got != want {
			t.Errorf("%s canonicalized to %q, want %q", input, got, want)
		}
	}
	spec := compareSpec(t, "financial_statement_confirmations")
	values := make([]any, 26)
	values[17] = "100.00"
	canonicalizeCompareRow(spec, values)
	if values[17] != "100" {
		t.Fatalf("confirmation numeric payload was not canonicalized: %#v", values[17])
	}
	statement := compareSpec(t, "financial_statement_values")
	statementValues := make([]any, 21)
	statementValues[12] = "100.00"
	canonicalizeCompareRow(statement, statementValues)
	if statementValues[12] != "100" {
		t.Fatalf("statement numeric payload was not canonicalized: %#v", statementValues[12])
	}
	estimate := compareSpec(t, "consensus_estimates")
	estimateValues := make([]any, 13)
	estimateValues[8] = "100.00"
	canonicalizeCompareRow(estimate, estimateValues)
	if estimateValues[8] != "100" {
		t.Fatalf("estimate numeric payload was not canonicalized: %#v", estimateValues[8])
	}
}
