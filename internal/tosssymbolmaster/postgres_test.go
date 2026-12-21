package tosssymbolmaster

import (
	"strings"
	"testing"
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
