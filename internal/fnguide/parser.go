package fnguide

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"regexp"
	"sort"
	"strings"
	"time"
)

var (
	titlePattern       = regexp.MustCompile(`(?is)<title>(.*?)</title>`)
	namePattern        = regexp.MustCompile(`(.+?)\(([0-9]{6})\)`)
	identifierPattern  = regexp.MustCompile(`[A-Za-z_][A-Za-z0-9_]*`)
	headerSuffix       = regexp.MustCompile(`^\s*:\s*\{\s*"header"\s*:\s*\[`)
	dataSuffix         = regexp.MustCompile(`^\s*:\s*\{\s*"data"\s*:\s*\[`)
	flatObjectPat      = regexp.MustCompile(`\{(?:[^{}"]|"(?:[^"\\]|\\.)*")*\}`)
	betweenMembersPat  = regexp.MustCompile(`^\s*,\s*$`)
	decimalPattern     = regexp.MustCompile(`^-?[0-9]+(?:\.[0-9]+)?$`)
	integerPattern     = regexp.MustCompile(`^-?[0-9]+$`)
	reportDatePattern  = regexp.MustCompile(`^([0-9]{4})/([0-9]{2})/([0-9]{2})$`)
	valueColumnPattern = regexp.MustCompile(`^VAL([0-9]+)$`)
)

var missingTokens = map[string]bool{"": true, "-": true, "--": true, "N/A": true, "n/a": true, "NA": true}

var itemKeys = []string{"NAME", "NM", "ACC_NM", "YYMM", "FS_YEAR", "TRD_DT", "DIVD_DT"}
var qualifierKeys = []string{"GRP_CD", "ETC", "ROW", "SEQ"}

var metaKeys = map[string]bool{
	"NAME": true, "NM": true, "ACC_NM": true, "YYMM": true, "FS_YEAR": true, "TRD_DT": true, "DIVD_DT": true,
	"GRP_CD": true, "ETC": true, "ROW": true, "SEQ": true,
	"AC_CODE": true, "P_AC_CODE": true, "FORMULA": true, "LVL": true, "UNIT": true, "UNT": true, "DIGIT": true, "EP_CHK": true, "CMP_CD": true,
}

var loginOrMissingMarkers = []string{"로그인", "페이지 없음"}

type PageRejected struct{ Kind string }

func (e *PageRejected) Error() string { return e.Kind }

func ToExactDecimal(raw any) (*string, *string) {
	if raw == nil {
		return nil, reasonPtr("missing")
	}
	text, ok := raw.(string)
	if !ok {
		return nil, reasonPtr("unparsable")
	}
	text = strings.ReplaceAll(strings.TrimSpace(text), ",", "")
	if missingTokens[text] {
		return nil, reasonPtr("missing")
	}
	if decimalPattern.MatchString(text) {
		return &text, nil
	}
	return nil, reasonPtr("unparsable")
}

func reasonPtr(reason string) *string { return &reason }

func unitOf(raw any) *string {
	text, ok := raw.(string)
	if !ok || strings.TrimSpace(text) == "" {
		return nil
	}
	trimmed := strings.TrimSpace(text)
	return &trimmed
}

func digitOf(raw any) *int {
	text, ok := raw.(string)
	if !ok || !integerPattern.MatchString(strings.TrimSpace(text)) {
		return nil
	}
	var value int
	if _, err := fmt.Sscanf(strings.TrimSpace(text), "%d", &value); err != nil {
		return nil
	}
	return &value
}

func columnSortKey(key string) (int, string) {
	if match := valueColumnPattern.FindStringSubmatch(key); match != nil {
		n, _ := parseInt(match[1])
		return n, key
	}
	return 1_000_000, key
}

func sortColumnKeys(keys []string) {
	sort.Slice(keys, func(i, j int) bool {
		ni, ki := columnSortKey(keys[i])
		nj, kj := columnSortKey(keys[j])
		if ni == nj {
			return ki < kj
		}
		return ni < nj
	})
}

func parseInt(text string) (int, bool) {
	var value int
	_, err := fmt.Sscanf(text, "%d", &value)
	return value, err == nil
}

func allDigits(text string) bool {
	if text == "" {
		return false
	}
	for _, r := range text {
		if r < '0' || r > '9' {
			return false
		}
	}
	return true
}

func balancedArray(text string, start int) (string, int) {
	if start < 0 || start >= len(text) || text[start] != '[' {
		return "", len(text)
	}
	depth := 0
	inString := false
	escaped := false
	for index := start; index < len(text); index++ {
		char := text[index]
		if inString {
			if escaped {
				escaped = false
			} else if char == '\\' {
				escaped = true
			} else if char == '"' {
				inString = false
			}
		} else if char == '"' {
			inString = true
		} else if char == '[' {
			depth++
		} else if char == ']' {
			depth--
			if depth == 0 {
				return text[start : index+1], index + 1
			}
		}
	}
	return "", len(text)
}

func decodeJSON(fragment string) (any, error) {
	decoder := json.NewDecoder(bytes.NewReader([]byte(fragment)))
	decoder.UseNumber()
	var value any
	if err := decoder.Decode(&value); err != nil {
		return nil, err
	}
	return normalizeJSONNumbers(value), nil
}

func normalizeJSONNumbers(value any) any {
	switch typed := value.(type) {
	case json.Number:
		return typed.String()
	case []any:
		for index := range typed {
			typed[index] = normalizeJSONNumbers(typed[index])
		}
		return typed
	case map[string]any:
		for key := range typed {
			typed[key] = normalizeJSONNumbers(typed[key])
		}
		return typed
	default:
		return value
	}
}

type ChartBlock struct {
	Key    string
	Header []any
	Data   []any
}

type chartMatch struct {
	key        string
	arrayStart int
}

func findChartMarkers(text, member string) []chartMatch {
	suffix := headerSuffix
	if member == "data" {
		suffix = dataSuffix
	}
	locations := identifierPattern.FindAllStringIndex(text, -1)
	matches := make([]chartMatch, 0, len(locations))
	for _, location := range locations {
		start, end := location[0], location[1]
		if start > 0 && isIdentifierByte(text[start-1]) {
			continue
		}
		tail := text[end:]
		found := suffix.FindStringIndex(tail)
		if found == nil {
			continue
		}
		matches = append(matches, chartMatch{key: text[start:end], arrayStart: end + found[1] - 1})
	}
	return matches
}

func isIdentifierByte(char byte) bool {
	return char == '_' || (char >= 'A' && char <= 'Z') || (char >= 'a' && char <= 'z') || (char >= '0' && char <= '9')
}

func arrayStartAfter(text string, markerIndex int) int {
	return strings.Index(text[markerIndex:], "[") + markerIndex
}

func ParseCharts(text string) (map[string]ChartBlock, int) {
	charts, _, unparsed := parseChartsOrdered(text)
	return charts, unparsed
}

func parseChartsOrdered(text string) (map[string]ChartBlock, []string, int) {
	charts := map[string]ChartBlock{}
	var order []string
	unparsed := 0
	for _, match := range findChartMarkers(text, "header") {
		if _, exists := charts[match.key]; exists {
			continue
		}
		headerRaw, headerEnd := balancedArray(text, match.arrayStart)
		dataMarker := strings.Index(text[headerEnd:], `"data"`)
		if headerRaw == "" || dataMarker < 0 {
			unparsed++
			continue
		}
		dataMarker += headerEnd
		if !betweenMembersPat.MatchString(text[headerEnd:dataMarker]) {
			continue
		}
		arrayStart := arrayStartAfter(text, dataMarker)
		if arrayStart < dataMarker || arrayStart >= len(text) {
			unparsed++
			continue
		}
		dataRaw, _ := balancedArray(text, arrayStart)
		if dataRaw == "" {
			unparsed++
			continue
		}
		header, headerErr := decodeJSON(headerRaw)
		data, dataErr := decodeJSON(dataRaw)
		headerList, headerOK := header.([]any)
		dataList, dataOK := data.([]any)
		if headerErr != nil || dataErr != nil || !headerOK || !dataOK {
			unparsed++
			continue
		}
		charts[match.key] = ChartBlock{Key: match.key, Header: headerList, Data: dataList}
		order = append(order, match.key)
	}
	for _, match := range findChartMarkers(text, "data") {
		if _, exists := charts[match.key]; exists {
			continue
		}
		dataRaw, dataEnd := balancedArray(text, match.arrayStart)
		headerMarker := strings.Index(text[dataEnd:], `"header"`)
		if dataRaw == "" || headerMarker < 0 {
			unparsed++
			continue
		}
		headerMarker += dataEnd
		if !betweenMembersPat.MatchString(text[dataEnd:headerMarker]) {
			continue
		}
		arrayStart := arrayStartAfter(text, headerMarker)
		if arrayStart < headerMarker || arrayStart >= len(text) {
			unparsed++
			continue
		}
		headerRaw, _ := balancedArray(text, arrayStart)
		if headerRaw == "" {
			unparsed++
			continue
		}
		header, headerErr := decodeJSON(headerRaw)
		data, dataErr := decodeJSON(dataRaw)
		headerList, headerOK := header.([]any)
		dataList, dataOK := data.([]any)
		if headerErr != nil || dataErr != nil || !headerOK || !dataOK {
			unparsed++
			continue
		}
		charts[match.key] = ChartBlock{Key: match.key, Header: headerList, Data: dataList}
		order = append(order, match.key)
	}
	return charts, order, unparsed
}

func headerLabels(header []any) map[string]string {
	labels := map[string]string{}
	for _, entry := range header {
		object, ok := entry.(map[string]any)
		if !ok {
			continue
		}
		key := firstString(object, "CD", "ID")
		if key == "" {
			continue
		}
		label := firstString(object, "YYMM", "NM")
		if label != "" {
			labels[key] = label
		}
	}
	return labels
}

func headerIDs(header []any) map[string]bool {
	ids := map[string]bool{}
	for _, entry := range header {
		object, ok := entry.(map[string]any)
		if !ok {
			continue
		}
		if key := firstString(object, "CD", "ID"); key != "" {
			ids[key] = true
		}
	}
	return ids
}

func firstString(object map[string]any, keys ...string) string {
	for _, key := range keys {
		if raw, ok := object[key]; ok {
			if text, ok := raw.(string); ok && strings.TrimSpace(text) != "" {
				return strings.TrimSpace(text)
			}
		}
	}
	return ""
}

func qualifierText(raw any) string {
	if text, ok := raw.(string); ok {
		return strings.TrimSpace(text)
	}
	return ""
}

func itemName(row map[string]any) string {
	return firstString(row, itemKeys...)
}

func reportHash(reportDate, broker, analyst, title string) string {
	sum := sha256.Sum256([]byte(strings.Join([]string{reportDate, broker, analyst, title}, "\x1f")))
	return hex.EncodeToString(sum[:])
}

func flatObjectsWithKey(text, key string) []string {
	var objects []string
	for _, fragment := range flatObjectPat.FindAllString(text, -1) {
		if strings.Contains(fragment, key) {
			objects = append(objects, fragment)
		}
	}
	return objects
}

func parseReports(text string) ([]ReportRow, error) {
	seen := map[string]bool{}
	var reports []ReportRow
	for _, fragment := range flatObjectsWithKey(text, `"RPT_TITLE"`) {
		decoded, err := decodeJSON(fragment)
		if err != nil {
			continue
		}
		object, ok := decoded.(map[string]any)
		if !ok {
			continue
		}
		if _, exists := object["RPT_TITLE"]; !exists {
			continue
		}
		rawDate := stringValue(object["DT"])
		broker := stringValue(object["BRK_NM_KOR"])
		analyst := stringValue(object["ANL_NM_KOR"])
		title := stringValue(object["RPT_TITLE"])
		var reportDate *time.Time
		if match := reportDatePattern.FindStringSubmatch(strings.TrimSpace(rawDate)); match != nil {
			year, _ := parseInt(match[1])
			month, _ := parseInt(match[2])
			day, _ := parseInt(match[3])
			if year < 1 || month < 1 || month > 12 || day < 1 || day > daysInMonth(year, time.Month(month)) {
				return nil, fmt.Errorf("fnguide: invalid report calendar date")
			}
			parsed := CivilDate(year, time.Month(month), day)
			reportDate = &parsed
		}
		digest := reportHash(rawDate, broker, analyst, title)
		if seen[digest] {
			continue
		}
		seen[digest] = true
		var reportID *string
		if raw, exists := object["RPT_ID"]; exists && raw != nil {
			text := fmt.Sprint(raw)
			reportID = &text
		}
		reports = append(reports, ReportRow{
			ReportHash:     digest,
			ReportDate:     reportDate,
			Broker:         stringPtr(broker),
			Analyst:        stringPtr(analyst),
			Title:          stringPtr(title),
			SourceReportID: reportID,
		})
	}
	return reports, nil
}

func stringValue(raw any) string {
	if text, ok := raw.(string); ok {
		return text
	}
	return ""
}

func ClassifyPage(text, symbol string) (*string, string) {
	title := ""
	if match := titlePattern.FindStringSubmatch(text); match != nil {
		title = strings.TrimSpace(match[1])
	}
	for _, marker := range loginOrMissingMarkers {
		if strings.Contains(title, marker) {
			return stringPtr(title), "login_or_missing"
		}
	}
	match := namePattern.FindStringSubmatch(title)
	if match == nil {
		return stringPtr(title), "unexpected_page"
	}
	if match[2] != symbol {
		return stringPtr(title), "code_mismatch"
	}
	return stringPtr(title), ""
}

func companyName(title *string) *string {
	if title == nil {
		return nil
	}
	match := namePattern.FindStringSubmatch(*title)
	if match == nil {
		return nil
	}
	return stringPtr(strings.TrimSpace(match[1]))
}

func validPage(page string) bool {
	for _, candidate := range Pages {
		if page == candidate {
			return true
		}
	}
	return false
}

func ParsePage(text string, symbol, page string, observedDate, fetchedAt time.Time, sourceURL string) (ParsedPage, error) {
	if !validPage(page) {
		return ParsedPage{}, fmt.Errorf("unsupported page: %s", page)
	}
	title, rejection := ClassifyPage(text, symbol)
	if rejection != "" {
		return ParsedPage{}, &PageRejected{Kind: rejection}
	}
	charts, chartOrder, unparsed := parseChartsOrdered(text)
	skipped := 0
	duplicates := 0
	var values []ValueRow
	seen := map[[5]string]bool{}
	add := func(row ValueRow) {
		key := [5]string{row.Section, row.ItemName, row.ItemCode, row.ItemQualifier, row.ColumnKey}
		if seen[key] {
			duplicates++
			return
		}
		seen[key] = true
		values = append(values, row)
	}

	consensusRows := map[string]map[string]any{}
	var consensusOrder []string
	for _, fragment := range flatObjectsWithKey(text, `"ACC_NM"`) {
		decoded, err := decodeJSON(fragment)
		if err != nil {
			unparsed++
			continue
		}
		object, ok := decoded.(map[string]any)
		if !ok {
			continue
		}
		item, ok := object["ACC_NM"].(string)
		if !ok || item == "" {
			continue
		}
		if _, exists := consensusRows[item]; !exists {
			consensusRows[item] = object
			consensusOrder = append(consensusOrder, item)
		}
	}

	consensusLabels := map[string]string{}
	consensusChartKeys := map[string]bool{}
	keys := append([]string(nil), chartOrder...)
	for _, key := range keys {
		chart := charts[key]
		consensus := false
		for _, row := range chart.Data {
			if object, ok := row.(map[string]any); ok {
				if _, exists := object["ACC_NM"]; exists {
					consensus = true
					break
				}
			}
		}
		if consensus {
			consensusChartKeys[key] = true
			if len(consensusLabels) == 0 {
				consensusLabels = headerLabels(chart.Header)
			}
		}
	}

	skippedConsensus := 0
	for _, item := range consensusOrder {
		object := consensusRows[item]
		var cells []string
		for key := range object {
			if valueColumnPattern.MatchString(key) {
				cells = append(cells, key)
			}
		}
		sortColumnKeys(cells)
		allNull := true
		for _, column := range cells {
			value, _ := ToExactDecimal(object[column])
			if value != nil {
				allNull = false
				break
			}
		}
		if len(cells) == 0 || allNull {
			if len(cells) > 0 {
				skippedConsensus++
			}
			continue
		}
		unit := unitOf(object["UNIT"])
		digit := digitOf(object["DIGIT"])
		for _, column := range cells {
			value, reason := ToExactDecimal(object[column])
			var label *string
			if text, ok := consensusLabels[column]; ok {
				label = &text
			}
			add(ValueRow{Section: "consensus", ItemName: item, ItemCode: "", ItemQualifier: "", ColumnKey: column, ColumnLabel: label, ValueText: value, ValueReason: reason, Unit: unit, Digit: digit})
		}
	}
	skipped += skippedConsensus

	for _, key := range keys {
		chart := charts[key]
		if consensusChartKeys[key] {
			continue
		}
		labels := headerLabels(chart.Header)
		ids := headerIDs(chart.Header)
		for _, rawRow := range chart.Data {
			row, ok := rawRow.(map[string]any)
			if !ok {
				skipped++
				continue
			}
			item := itemName(row)
			if item == "" {
				skipped++
				continue
			}
			var valueKeys []string
			for column := range row {
				if metaKeys[column] {
					continue
				}
				if valueColumnPattern.MatchString(column) || ids[column] {
					valueKeys = append(valueKeys, column)
				}
			}
			sortColumnKeys(valueKeys)
			allNull := true
			for _, column := range valueKeys {
				value, _ := ToExactDecimal(row[column])
				if value != nil {
					allNull = false
					break
				}
			}
			if len(valueKeys) == 0 || allNull {
				skipped++
				continue
			}
			itemCode := qualifierText(row["AC_CODE"])
			var qualifierParts []string
			for _, qualifierKey := range qualifierKeys {
				if raw, ok := row[qualifierKey].(string); ok && strings.TrimSpace(raw) != "" {
					qualifierParts = append(qualifierParts, qualifierKey+"="+strings.TrimSpace(raw))
				}
			}
			unit := unitOf(row["UNIT"])
			if unit == nil {
				unit = unitOf(row["UNT"])
			}
			digit := digitOf(row["DIGIT"])
			lineLevel := digitOf(row["LVL"])
			var parentCode *string
			if text := qualifierText(row["P_AC_CODE"]); text != "" {
				parentCode = &text
			}
			for _, column := range valueKeys {
				value, reason := ToExactDecimal(row[column])
				var label *string
				if text, ok := labels[column]; ok {
					label = &text
				}
				add(ValueRow{Section: key, ItemName: item, ItemCode: itemCode, ItemQualifier: strings.Join(qualifierParts, "|"), ColumnKey: column, ColumnLabel: label, ValueText: value, ValueReason: reason, Unit: unit, Digit: digit, LineLevel: lineLevel, ParentAccountCode: parentCode})
			}
		}
	}

	var reports []ReportRow
	if page == "Consensus" {
		var err error
		reports, err = parseReports(text)
		if err != nil {
			return ParsedPage{}, err
		}
	}
	factSet := CellsToFacts(values)
	duplicates += factSet.DuplicateKeys
	var coverage *string
	if page == "Consensus" {
		hasConsensusValues := false
		for _, value := range values {
			if value.Section == "consensus" {
				hasConsensusValues = true
				break
			}
		}
		if !hasConsensusValues {
			if len(consensusRows) > 0 && skippedConsensus == len(consensusRows) {
				coverage = reasonPtr("all_consensus_values_null")
			} else {
				coverage = reasonPtr("no_consensus_rows")
			}
		}
	}
	status := "no_values"
	var reason *string
	if len(factSet.Statements) > 0 || len(factSet.Estimates) > 0 {
		status = "parsed"
		reason = coverage
	} else if coverage != nil {
		reason = coverage
	} else if len(values) > 0 {
		reason = reasonPtr(NoMappedValues)
	} else if len(charts) == 0 && len(consensusRows) == 0 {
		reason = reasonPtr("no_embedded_blocks")
	} else {
		reason = reasonPtr("no_values_present")
	}
	return ParsedPage{
		Symbol:           symbol,
		Page:             page,
		ObservedDate:     dateOnly(observedDate),
		FetchedAt:        fetchedAt,
		SourceURL:        sourceURL,
		PageTitle:        title,
		CompanyName:      companyName(title),
		Status:           status,
		Reason:           reason,
		Values:           values,
		Reports:          reports,
		Statements:       factSet.Statements,
		Estimates:        factSet.Estimates,
		SkippedItems:     skipped,
		UnparsedBlocks:   unparsed,
		DuplicateKeys:    duplicates,
		DerivedSkipped:   factSet.DerivedSkipped,
		UnplacedSkipped:  factSet.UnplacedSkipped,
		UnmappedSections: factSet.UnmappedSections,
	}, nil
}
