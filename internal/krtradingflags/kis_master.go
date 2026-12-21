package krtradingflags

import (
	"archive/zip"
	"bytes"
	"fmt"
	"io"
	"strings"
)

// KIS master file flag tail, mirrored from auto_trader
// app/services/kr_trading_flags/kis_master.py (hk 6503).
//
// Layout source: github.com/koreainvestment/open-trading-api
// stocks_info/kis_kospi_code_mst.py and kis_kosdaq_code_mst.py. The spec slices
// row[-228:] / row[-222:] from file lines that still end in "\n", so the data
// tail is the last 227 (KOSPI) / 221 (KOSDAQ) characters of a newline-stripped
// line: the sum of the spec's field widths. Using 228 / 222 pulls one head
// character into the tail and reads every flag one column early (PR #2584
// review finding).
//
// The file is cp949. Only the symbol head (first 9 columns) and the flag tail
// (ASCII Y/N, two-digit codes, digits, spaces) are read, so slicing the raw
// cp949 bytes from the end is exact: every tail byte is one ASCII character,
// and the head symbol is ASCII.
const (
	KOSPIExchange  = "KOSPI"
	KOSDAQExchange = "KOSDAQ"

	KOSPITailLength  = 227
	KOSDAQTailLength = 221

	KOSPIZipName  = "kospi_code.mst.zip"
	KOSDAQZipName = "kosdaq_code.mst.zip"

	maxKISMasterBytes = 32 << 20
)

type kisField struct {
	offset int
	width  int
}

// kisLayout holds tail offsets counted from the start of the tail, as the
// spec's read_fwf does.
var kisLayout = map[string]map[string]kisField{
	KOSPIExchange: {
		CategoryTradingHalt:    {offset: 60, width: 1}, // 거래정지
		CategoryDelistingTrade: {offset: 61, width: 1}, // 정리매매
		CategoryManagement:     {offset: 62, width: 1}, // 관리종목
		CategoryMarketAlert:    {offset: 63, width: 2}, // 시장경고
	},
	KOSDAQExchange: {
		CategoryTradingHalt:    {offset: 55, width: 1}, // 거래정지 여부
		CategoryDelistingTrade: {offset: 56, width: 1}, // 정리매매 여부
		CategoryManagement:     {offset: 57, width: 1}, // 관리 종목 여부
		CategoryMarketAlert:    {offset: 58, width: 2}, // 시장 경고 구분 코드
	},
}

func kisTailLength(exchange string) (int, bool) {
	switch exchange {
	case KOSPIExchange:
		return KOSPITailLength, true
	case KOSDAQExchange:
		return KOSDAQTailLength, true
	}
	return 0, false
}

// KISMasterZipName returns the zip file name for an exchange.
func KISMasterZipName(exchange string) (string, bool) {
	switch exchange {
	case KOSPIExchange:
		return KOSPIZipName, true
	case KOSDAQExchange:
		return KOSDAQZipName, true
	}
	return "", false
}

// ParseKISMasterLine returns the four flag observations of one newline-stripped
// master row. ok is false when the row is not a usable symbol row (too short
// or no valid 6-character short code); the caller counts it as skipped. An
// unknown exchange is an error.
func ParseKISMasterLine(line []byte, exchange string) (obs []Observation, ok bool, err error) {
	tailLength, known := kisTailLength(exchange)
	if !known {
		return nil, false, fmt.Errorf("kr_trading_flags: unknown KIS master exchange: %s", exchange)
	}
	if len(line) <= tailLength {
		return nil, false, nil
	}
	head := line[:len(line)-tailLength]
	tail := line[len(line)-tailLength:]

	symbol := strings.ToUpper(strings.TrimRight(string(head[:min(9, len(head))]), " \t\r\n\v\f"))
	if !validSymbol(symbol) {
		return nil, false, nil
	}
	layout := kisLayout[exchange]
	field := func(category string) string {
		spec := layout[category]
		return string(tail[spec.offset : spec.offset+spec.width])
	}

	state, raw := MapManagementFlagYN(field(CategoryManagement))
	obs = append(obs, Observation{Symbol: symbol, Category: CategoryManagement, State: state, Source: SourceKISMaster, RawCode: raw})
	state, raw = MapMarketAlertCode(field(CategoryMarketAlert))
	obs = append(obs, Observation{Symbol: symbol, Category: CategoryMarketAlert, State: state, Source: SourceKISMaster, RawCode: raw})
	state, raw = MapDelistingTradeYN(field(CategoryDelistingTrade))
	obs = append(obs, Observation{Symbol: symbol, Category: CategoryDelistingTrade, State: state, Source: SourceKISMaster, RawCode: raw})
	state, raw = MapTradingHaltYN(field(CategoryTradingHalt))
	obs = append(obs, Observation{Symbol: symbol, Category: CategoryTradingHalt, State: state, Source: SourceKISMaster, RawCode: raw})
	return obs, true, nil
}

// ParseKISMasterZip parses one downloaded master archive (for example
// kospi_code.mst.zip) for exchange. It mirrors auto_trader's downloader: the
// member named like the zip without ".zip" (or the single ".mst" member), the
// cp949 lines split and newline-stripped, blank lines ignored.
func ParseKISMasterZip(exchange, zipName string, archive []byte) ([]Observation, int, error) {
	if _, known := kisTailLength(exchange); !known {
		return nil, 0, fmt.Errorf("kr_trading_flags: unknown KIS master exchange: %s", exchange)
	}
	reader, err := zip.NewReader(bytes.NewReader(archive), int64(len(archive)))
	if err != nil {
		return nil, 0, contractError("bad_response", "KIS master archive is not a zip")
	}
	member := strings.TrimSuffix(zipName, ".zip")
	var entry *zip.File
	for _, candidate := range reader.File {
		if candidate.Name == member {
			entry = candidate
			break
		}
	}
	if entry == nil {
		var candidates []*zip.File
		for _, candidate := range reader.File {
			if strings.HasSuffix(strings.ToLower(candidate.Name), ".mst") {
				candidates = append(candidates, candidate)
			}
		}
		if len(candidates) != 1 {
			return nil, 0, contractError("bad_response", "KIS master archive lacks the .mst member")
		}
		entry = candidates[0]
	}
	handle, err := entry.Open()
	if err != nil {
		return nil, 0, contractError("bad_response", "KIS master archive member is unreadable")
	}
	defer handle.Close()
	data, err := io.ReadAll(io.LimitReader(handle, maxKISMasterBytes+1))
	if err != nil {
		return nil, 0, contractError("bad_response", "KIS master archive member is unreadable")
	}
	if len(data) > maxKISMasterBytes {
		return nil, 0, contractError("bad_response", "KIS master archive member is too large")
	}

	var observations []Observation
	skipped := 0
	for _, rawLine := range bytes.Split(data, []byte("\n")) {
		line := bytes.TrimSuffix(rawLine, []byte("\r"))
		if len(bytes.TrimSpace(line)) == 0 {
			continue
		}
		row, ok, err := ParseKISMasterLine(line, exchange)
		if err != nil {
			return nil, 0, err
		}
		if !ok {
			skipped++
			continue
		}
		observations = append(observations, row...)
	}
	return observations, skipped, nil
}
