package krnews

import (
	"sort"
	"strings"
)

type textSpan struct{ start, end int }

type UniverseMatch struct{ Symbol, Name, MatchedTerm string }

func matchUniverseSymbols(text string, universe []UniverseSymbol) []string {
	matches := matchUniverse(text, universe)
	out := make([]string, 0, len(matches))
	for _, match := range matches {
		out = append(out, match.Symbol)
	}
	return out
}

func matchUniverse(text string, universe []UniverseSymbol) []UniverseMatch {
	if text == "" {
		return nil
	}
	lower := strings.ToLower(text)
	ordered := append([]UniverseSymbol(nil), universe...)
	sort.Slice(ordered, func(i, j int) bool {
		left, right := strings.TrimSpace(ordered[i].Name), strings.TrimSpace(ordered[j].Name)
		leftLen, rightLen := len([]rune(left)), len([]rune(right))
		if leftLen != rightLen {
			return leftLen > rightLen
		}
		leftLower, rightLower := strings.ToLower(left), strings.ToLower(right)
		if leftLower != rightLower {
			return leftLower < rightLower
		}
		return ordered[i].Symbol < ordered[j].Symbol
	})
	claimed := []textSpan{}
	matches := map[string]UniverseMatch{}
	for _, entry := range ordered {
		if entry.Symbol == "" || strings.TrimSpace(entry.Name) == "" {
			continue
		}
		if _, exists := matches[entry.Symbol]; exists {
			continue
		}
		needle := strings.ToLower(strings.TrimSpace(entry.Name))
		for offset := 0; offset < len(lower); {
			at := strings.Index(lower[offset:], needle)
			if at < 0 {
				break
			}
			start := offset + at
			end := start + len(needle)
			if (!isASCII(needle) || (beforeBoundary(lower, start) && afterBoundary(lower, end))) && !overlaps(claimed, start, end) {
				claimed = append(claimed, textSpan{start, end})
				matches[entry.Symbol] = UniverseMatch{Symbol: entry.Symbol, Name: entry.Name, MatchedTerm: entry.Name}
				break
			}
			offset = start + 1
		}
	}
	out := make([]UniverseMatch, 0, len(matches))
	for _, match := range matches {
		out = append(out, match)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Symbol < out[j].Symbol })
	return out
}
func beforeBoundary(s string, index int) bool { return index == 0 || !wordByte(s[index-1]) }
func afterBoundary(s string, index int) bool  { return index == len(s) || !wordByte(s[index]) }
func overlaps(spans []textSpan, start, end int) bool {
	for _, span := range spans {
		if start < span.end && end > span.start {
			return true
		}
	}
	return false
}

var symbolAliases = map[string][]string{
	"005930": {"삼성전자", "삼전", "삼전닉스", "Samsung Electronics"}, "000660": {"SK하이닉스", "하이닉스", "닉스", "삼전닉스", "SK Hynix"}, "035420": {"네이버", "NAVER"}, "035720": {"카카오"}, "323410": {"카카오뱅크"}, "377300": {"카카오페이"}, "207940": {"삼성바이오", "삼성바이오로직스"}, "005380": {"현대차", "현대자동차", "Hyundai Motor"}, "005490": {"POSCO", "포스코"}, "373220": {"LG에너지솔루션", "LG엔솔"}, "000270": {"기아", "기아차", "Kia"}, "006400": {"삼성SDI", "삼성에스디아이"}, "068270": {"셀트리온"}, "066570": {"LG전자", "엘지전자", "LG Electronics"}, "105560": {"KB금융", "KB금융지주"},
}
var krInvestTerms = []string{"반도체", "메모리", "디램", "낸드", "파운드리", "hbm", "ai 반도체", "배터리", "이차전지", "전고체", "양극재", "음극재", "전기차", "수소차", "조선", "방산", "원전", "smr", "바이오", "제약", "신약", "임상", "건설", "부동산", "리츠", "상업용 부동산", "통신", "5g", "6g", "철강", "석유화학", "정유", "유통", "면세", "엔터", "콘텐츠", "ott", "게임", "플랫폼", "이커머스", "물류", "해운", "항공", "핀테크", "인터넷은행", "빅테크", "관세", "수출규제", "지원금", "보조금", "감세", "증세", "법인세", "금융위", "금감원", "공정위", "세제개편", "예산", "재정", "한미 정상회담", "한일 정상회담", "투자", "스타트업"}
var krMarketTerms = []string{"코스피", "코스닥", "kospi", "kosdaq", "코스피200", "kospi200", "코스닥150", "krx", "유가증권", "지수", "선물", "옵션", "etf", "etn", "리츠", "공모주", "ipo", "상장", "상폐", "유상증자", "무상증자", "배당", "배당락", "기준금리", "한국은행", "한은", "금융통화위원회", "금통위", "환율", "원달러", "원/달러", "달러원", "위안화", "엔화", "유가", "wti", "원유", "금값", "구리", "철광석", "리튬", "대출금리", "물가", "소비자물가", "cpi", "ppi", "gdp", "수출", "수입", "무역수지", "경상수지", "증시", "주식시장", "양도세", "금융시장"}

func relevanceHints(symbol, title string, summary *string) map[string][]string {
	text := title
	if summary != nil {
		text += " " + *summary
	}
	lower := strings.ToLower(text)
	hints := map[string][]string{}
	terms := append(append([]string{}, symbolAliases[symbol]...), symbol)
	if matched := matchedTerms(lower, terms); len(matched) > 0 {
		hints["alias_match"] = matched
	}
	if matched := matchedTerms(lower, krInvestTerms); len(matched) > 0 {
		hints["invest_keywords"] = matched
	}
	if matched := matchedTerms(lower, krMarketTerms); len(matched) > 0 {
		hints["market_terms"] = matched
	}
	if len(hints) == 0 {
		return nil
	}
	return hints
}
func matchedTerms(text string, terms []string) []string {
	out := []string{}
	for _, term := range terms {
		needle := strings.ToLower(term)
		if needle == "" {
			continue
		}
		if isASCII(needle) {
			if hasASCIIToken(text, needle) {
				out = append(out, term)
			}
		} else if strings.Contains(text, needle) {
			out = append(out, term)
		}
	}
	return out
}
func isASCII(s string) bool {
	for i := 0; i < len(s); i++ {
		if s[i] >= 128 {
			return false
		}
	}
	return true
}
func hasASCIIToken(text, needle string) bool {
	for i := 0; i < len(text); {
		j := strings.Index(text[i:], needle)
		if j < 0 {
			return false
		}
		start := i + j
		end := start + len(needle)
		before := start == 0 || !wordByte(text[start-1])
		after := end == len(text) || !wordByte(text[end])
		if before && after {
			return true
		}
		i = start + 1
	}
	return false
}
func wordByte(c byte) bool { return c >= 'a' && c <= 'z' || c >= '0' && c <= '9' }
