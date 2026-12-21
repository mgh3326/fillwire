package fnguide

import (
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"
)

var testObserved = CivilDate(2026, 11, 25)
var testFetched = time.Date(2026, 11, 25, 7, 0, 0, 0, time.UTC)

func loadFixture(t *testing.T, name string) string {
	t.Helper()
	body, err := os.ReadFile(filepath.Join("testdata", name))
	if err != nil {
		t.Fatal(err)
	}
	return string(body)
}

func parseFixture(t *testing.T, name, symbol, page string) ParsedPage {
	t.Helper()
	parsed, err := ParsePage(loadFixture(t, name), symbol, page, testObserved, testFetched, "https://wcomp.fnguide.com/CompanyInfo/"+page+"?cmp_cd="+symbol)
	if err != nil {
		t.Fatal(err)
	}
	return parsed
}

func valuesFor(parsed ParsedPage, section, item, qualifier string) map[string]ValueRow {
	out := map[string]ValueRow{}
	for _, value := range parsed.Values {
		if value.Section == section && value.ItemName == item && value.ItemQualifier == qualifier {
			out[value.ColumnKey] = value
		}
	}
	return out
}

func text(value *string) string {
	if value == nil {
		return ""
	}
	return *value
}

func TestConsensusFixtureParity(t *testing.T) {
	for _, fixture := range []struct {
		name   string
		symbol string
	}{
		{"005930_consensus.html", "724900"},
		{"000660_consensus.html", "724901"},
	} {
		t.Run(fixture.name, func(t *testing.T) {
			parsed := parseFixture(t, fixture.name, fixture.symbol, "Consensus")
			if parsed.Status != "parsed" || parsed.Reason != nil {
				t.Fatalf("status/reason %q %v", parsed.Status, parsed.Reason)
			}
			if text(parsed.CompanyName) != "테스트종목A" {
				t.Fatalf("company %q", text(parsed.CompanyName))
			}
			if len(parsed.Values) != 15 || len(parsed.Estimates) != 15 || len(parsed.Statements) != 0 || len(parsed.Reports) != 1 {
				t.Fatalf("counts values=%d estimates=%d statements=%d reports=%d", len(parsed.Values), len(parsed.Estimates), len(parsed.Statements), len(parsed.Reports))
			}
			target := valuesFor(parsed, "consensus", "목표주가", "")
			got := map[string]string{}
			for key, value := range target {
				got[key] = text(value.ValueText)
			}
			want := map[string]string{"VAL1": "12345.67", "VAL2": "12000.00", "VAL3": "11800.50", "VAL4": "11000.00", "VAL5": "9800.25"}
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("target values %#v", got)
			}
			if text(target["VAL2"].ColumnLabel) != "1개월전" || text(target["VAL5"].ColumnLabel) != "1년전" || text(target["VAL1"].ColumnLabel) != "당기순이익" {
				t.Fatalf("column labels: %#v", target)
			}
			opinion := valuesFor(parsed, "consensus", "투자의견(점수)", "")
			if text(opinion["VAL1"].ValueText) != "3.75" || text(opinion["VAL3"].ValueText) != "3.80" {
				t.Fatalf("opinion values %#v", opinion)
			}
			eps := valuesFor(parsed, "consensus", "EPS", "")
			if eps["VAL2"].ValueText != nil || text(eps["VAL2"].ValueReason) != "missing" {
				t.Fatalf("missing EPS cell %#v", eps["VAL2"])
			}
			report := parsed.Reports[0]
			if text(report.Broker) != "가상증권" || text(report.Analyst) != "홍길동" || text(report.Title) != "테스트종목 전망 점검" || text(report.SourceReportID) != "700001" {
				t.Fatalf("report %#v", report)
			}
			if report.ReportDate == nil || !report.ReportDate.Equal(CivilDate(2026, 11, 24)) {
				t.Fatalf("report date %v", report.ReportDate)
			}
			if report.ReportHash != "b921e9cbb40bf8069a5442010817f6c8dee3f718dda356f9340103d0245fbc1b" {
				t.Fatalf("report hash %s", report.ReportHash)
			}
		})
	}
}

func TestAllNullConsensusFixtureHasClosedReason(t *testing.T) {
	parsed := parseFixture(t, "028300_consensus.html", "724902", "Consensus")
	if parsed.Status != "no_values" || text(parsed.Reason) != "all_consensus_values_null" {
		t.Fatalf("status/reason %q %q", parsed.Status, text(parsed.Reason))
	}
	if len(parsed.Estimates) != 0 || len(parsed.Statements) != 0 || len(parsed.Reports) != 0 {
		t.Fatalf("unexpected facts: %#v", parsed)
	}
	if parsed.SkippedItems != 1 || !reflect.DeepEqual(parsed.UnmappedSections, map[string]int{"perforTrend": 1}) {
		t.Fatalf("coverage skipped=%d unmapped=%v", parsed.SkippedItems, parsed.UnmappedSections)
	}
	for _, value := range parsed.Values {
		if value.Section == "consensus" || value.ItemName == "목표주가" {
			t.Fatalf("fabricated consensus row %#v", value)
		}
	}
}

func TestInvestFixtureParity(t *testing.T) {
	parsed := parseFixture(t, "005930_invest.html", "724900", "Invest")
	if parsed.Status != "parsed" || parsed.Reason != nil {
		t.Fatalf("status/reason %q %v", parsed.Status, parsed.Reason)
	}
	if len(parsed.Values) != 4 || len(parsed.Statements) != 4 || len(parsed.Estimates) != 0 {
		t.Fatalf("counts values=%d statements=%d estimates=%d", len(parsed.Values), len(parsed.Statements), len(parsed.Estimates))
	}
	eps := valuesFor(parsed, "invValueIndex", "EPS", "GRP_CD=3")["VAL1"]
	if text(eps.ValueText) != "1234" || text(eps.ColumnLabel) != "2024/12" || text(eps.Unit) != "(원)" {
		t.Fatalf("EPS cell %#v", eps)
	}
	dps := valuesFor(parsed, "invDividend", "DPS", "")["VAL1"]
	if text(dps.ValueText) != "1250" || text(dps.ColumnLabel) != "2024/12" {
		t.Fatalf("DPS cell %#v", dps)
	}
	categories := map[string]bool{}
	accounts := map[string]bool{}
	for _, fact := range parsed.Statements {
		categories[fact.Category] = true
		accounts[fact.AccountName] = true
		if !fact.PeriodEnd.Equal(CivilDate(2024, 12, 31)) || fact.PeriodScope != "annual" {
			t.Fatalf("period %#v", fact)
		}
	}
	for _, category := range []string{"valuation_index", "dividend", "price_range"} {
		if !categories[category] {
			t.Fatalf("missing category %s in %v", category, categories)
		}
	}
	if !accounts["EPS"] || !accounts["DPS"] || !accounts["이익유보율"] {
		t.Fatalf("accounts %v", accounts)
	}
}

func TestExactDecimalClosedResults(t *testing.T) {
	cases := []struct {
		raw      any
		value    string
		reason   string
		hasValue bool
	}{
		{"1,234.50", "1234.50", "", true},
		{"12345.67", "12345.67", "", true},
		{"-37.5", "-37.5", "", true},
		{nil, "", "missing", false},
		{"", "", "missing", false},
		{"-", "", "missing", false},
		{"abc", "", "unparsable", false},
		{"1e5", "", "unparsable", false},
		{"12%", "", "unparsable", false},
		{true, "", "unparsable", false},
		{12.5, "", "unparsable", false},
		{"１２３", "", "unparsable", false},
		{"٣٤", "", "unparsable", false},
	}
	for _, tc := range cases {
		value, reason := ToExactDecimal(tc.raw)
		if (value != nil) != tc.hasValue || (value != nil && *value != tc.value) || text(reason) != tc.reason {
			t.Errorf("%v => value=%v reason=%v", tc.raw, value, reason)
		}
	}
}

func TestPageRejectionKinds(t *testing.T) {
	_, err := ParsePage(loadFixture(t, "005930_consensus.html"), "724901", "Consensus", testObserved, testFetched, "https://wcomp.fnguide.com/x")
	var rejected *PageRejected
	if !errors.As(err, &rejected) || rejected.Kind != "code_mismatch" {
		t.Fatalf("code mismatch err=%v", err)
	}
	title, kind := ClassifyPage("<html><head><title>로그인 | FnGuide</title></head><body></body></html>", "724900")
	if text(title) != "로그인 | FnGuide" || kind != "login_or_missing" {
		t.Fatalf("login classification title=%v kind=%q", title, kind)
	}
}

func TestChartObjectExtractionMatchesReferenceRules(t *testing.T) {
	separated := `x: {"header":[{"ID":"VAL1","NM":"a"}], "other": 1, "data":[{"NAME":"n","VAL1":"1"}]}`
	charts, unparsed := ParseCharts(separated)
	if _, exists := charts["x"]; exists || unparsed != 0 {
		t.Fatalf("separated charts=%v unparsed=%d", charts, unparsed)
	}
	adjacent := `x: {"header":[{"ID":"VAL1","NM":"a"}],"data":[{"NAME":"n","VAL1":"1"}]}`
	charts, _ = ParseCharts(adjacent)
	if len(charts["x"].Data) != 1 {
		t.Fatalf("adjacent charts=%v", charts)
	}
	reversed := `y: {"data":[{"NAME":"m","VAL1":"2"}],"header":[{"CD":"VAL1","YYMM":"2020/12"}]}`
	charts, _ = ParseCharts(reversed)
	if len(charts["y"].Header) != 1 {
		t.Fatalf("reversed charts=%v", charts)
	}
	brackets := `z: {"header":[{"ID":"VAL1","NM":"a]b"}],"data":[{"NAME":"x[y]","VAL1":"5"}]}`
	charts, unparsed = ParseCharts(brackets)
	if unparsed != 0 || len(charts["z"].Data) != 1 {
		t.Fatalf("bracket charts=%v unparsed=%d", charts, unparsed)
	}
}

func TestNoMappedSectionIsNoValuesWithClosedReason(t *testing.T) {
	html := `<html><head><title>테스트(724900) | Invest</title></head><body><script>w: {"header":[{"ID":"VAL1","NM":"a"}],"data":[{"NAME":"n","VAL1":"1"}]}</script></body></html>`
	parsed, err := ParsePage(html, "724900", "Invest", testObserved, testFetched, "https://wcomp.fnguide.com/x")
	if err != nil {
		t.Fatal(err)
	}
	if parsed.Status != "no_values" || text(parsed.Reason) != NoMappedValues {
		t.Fatalf("status/reason %q %q", parsed.Status, text(parsed.Reason))
	}
	if parsed.ValueCount() != 0 || !reflect.DeepEqual(parsed.UnmappedSections, map[string]int{"w": 1}) {
		t.Fatalf("facts=%d unmapped=%v", parsed.ValueCount(), parsed.UnmappedSections)
	}
}
