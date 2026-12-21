package fnguide

import (
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"
)

var sectionCategory = map[string]string{
	"finIncome":     "income",
	"finBalance":    "balance",
	"finCashFlow":   "cashflow",
	"invValueIndex": "valuation_index",
	"invDividend":   "dividend",
	"invStockIndex": "price_range",
}

var finScope = map[string]string{
	"VAL1": "annual",
	"VAL2": "annual",
	"VAL3": "annual",
	"VAL4": "interim",
	"VAL5": "interim",
}

var invInterimColumns = map[string]map[string]bool{
	"invValueIndex": {"VAL5": true},
	"invStockIndex": {"VAL5": true},
}

var consensusColumns = map[string]struct {
	lookback string
	label    string
	anyLabel bool
}{
	"VAL1": {lookback: "current", anyLabel: true},
	"VAL2": {lookback: "1m_ago", label: "1개월전"},
	"VAL3": {lookback: "3m_ago", label: "3개월전"},
	"VAL4": {lookback: "6m_ago", label: "6개월전"},
	"VAL5": {lookback: "1y_ago", label: "1년전"},
}

var (
	periodPattern    = regexp.MustCompile(`^([0-9]{4})/(0[1-9]|1[0-2])(?: \((?:최근분기|전년동기)\))?$`)
	qualifierPattern = regexp.MustCompile(`^(GRP_CD|ETC|ROW|SEQ)=(.*)$`)
)

func PeriodEnd(label *string) *time.Time {
	if label == nil {
		return nil
	}
	match := periodPattern.FindStringSubmatch(*label)
	if match == nil {
		return nil
	}
	year, _ := strconv.Atoi(match[1])
	month, _ := strconv.Atoi(match[2])
	if year == 0 {
		return nil
	}
	end := CivilDate(year, time.Month(month), daysInMonth(year, time.Month(month)))
	return &end
}

func daysInMonth(year int, month time.Month) int {
	return time.Date(year, month+1, 0, 0, 0, 0, 0, time.UTC).Day()
}

func ScopeOf(section, columnKey string) string {
	if strings.HasPrefix(section, "fin") {
		return finScope[columnKey]
	}
	if invInterimColumns[section][columnKey] {
		return "interim"
	}
	return "annual"
}

func splitQualifier(raw string) (group string, qualifier string, seq *int) {
	if raw == "" {
		return "", "", nil
	}
	var rest []string
	for _, part := range strings.Split(raw, "|") {
		match := qualifierPattern.FindStringSubmatch(part)
		if match == nil {
			rest = append(rest, part)
			continue
		}
		switch match[1] {
		case "GRP_CD":
			group = match[2]
		case "SEQ":
			if allDigits(match[2]) {
				if n, err := strconv.Atoi(match[2]); err == nil {
					seq = &n
				}
			}
		default:
			rest = append(rest, part)
		}
	}
	return group, strings.Join(rest, "|"), seq
}

func CellsToFacts(cells []ValueRow) FactSet {
	result := FactSet{UnmappedSections: map[string]int{}}
	unmapped := map[string]int{}
	seenStatements := map[FactKey]bool{}
	seenEstimates := map[EstimateKey]bool{}
	for _, cell := range cells {
		if cell.Section == "consensus" {
			column, ok := consensusColumns[cell.ColumnKey]
			if !ok || (!column.anyLabel && (cell.ColumnLabel == nil || *cell.ColumnLabel != column.label)) {
				result.UnplacedSkipped++
				continue
			}
			estimate := EstimateFact{
				Metric:      cell.ItemName,
				Lookback:    column.lookback,
				SourceLabel: cell.ColumnLabel,
				Value:       cell.ValueText,
				ValueReason: cell.ValueReason,
				Unit:        cell.Unit,
				Digit:       cell.Digit,
			}
			if seenEstimates[estimate.Key()] {
				result.DuplicateKeys++
				continue
			}
			seenEstimates[estimate.Key()] = true
			result.Estimates = append(result.Estimates, estimate)
			continue
		}
		category, mapped := sectionCategory[cell.Section]
		if !mapped {
			unmapped[cell.Section]++
			continue
		}
		scope := ScopeOf(cell.Section, cell.ColumnKey)
		end := PeriodEnd(cell.ColumnLabel)
		if scope == "" || end == nil {
			if cell.ColumnLabel != nil && strings.Contains(*cell.ColumnLabel, "%") {
				result.DerivedSkipped++
			} else {
				result.UnplacedSkipped++
			}
			continue
		}
		group, qualifier, seq := splitQualifier(cell.ItemQualifier)
		periodLabel := ""
		if cell.ColumnLabel != nil {
			periodLabel = *cell.ColumnLabel
		}
		fact := StatementFact{
			Category:          category,
			AccountCode:       cell.ItemCode,
			AccountName:       cell.ItemName,
			AccountGroup:      group,
			Qualifier:         qualifier,
			PeriodEnd:         *end,
			PeriodScope:       scope,
			PeriodLabel:       periodLabel,
			Value:             cell.ValueText,
			ValueReason:       cell.ValueReason,
			Unit:              cell.Unit,
			Digit:             cell.Digit,
			LineLevel:         cell.LineLevel,
			ParentAccountCode: cell.ParentAccountCode,
			LineSeq:           seq,
		}
		if seenStatements[fact.Key()] {
			result.DuplicateKeys++
			continue
		}
		seenStatements[fact.Key()] = true
		result.Statements = append(result.Statements, fact)
	}
	keys := make([]string, 0, len(unmapped))
	for key := range unmapped {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	for _, key := range keys {
		result.UnmappedSections[key] = unmapped[key]
	}
	return result
}
