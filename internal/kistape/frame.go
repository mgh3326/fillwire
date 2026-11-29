package kistape

import (
	"errors"
	"fmt"
	"strconv"
	"strings"
)

var (
	// ErrNotRealtime marks a JSON system frame (subscribe ACK, PINGPONG).
	ErrNotRealtime = errors.New("kistape: not a realtime data frame")
	// ErrUnsupportedTR marks a realtime frame for a transaction the recorder
	// does not follow.
	ErrUnsupportedTR = errors.New("kistape: unsupported transaction")
	// ErrEncrypted marks an encrypted frame; book and trade frames arrive in
	// plain text, so an encrypted one is recorded as evidence, not applied.
	ErrEncrypted = errors.New("kistape: encrypted frame")
	// ErrMalformed marks a frame whose records cannot be parsed.
	ErrMalformed = errors.New("kistape: malformed frame")
)

// Field positions in one HDFSASP0 record. The layout matches the column list
// the official KIS sample returns for 해외주식 실시간호가:
// https://github.com/koreainvestment/open-trading-api/blob/main/examples_user/overseas_stock/overseas_stock_functions_ws.py
// (function asking_price, columns list; checked 2026-11-29). Each record is
// the 11-field header plus ten levels of PBID/PASK/VBID/VASK/DBID/DASK.
const (
	ovBookRSYM = 0
	ovBookSYMB = 1
	ovBookXYMD = 3
	ovBookXHMS = 4
	ovBookKYMD = 5
	ovBookKHMS = 6
	ovBookMin  = 11 + 10*6
)

// Field positions in one HDFSCNT0 record, from the same file's delayed_ccnl
// columns list (해외주식 실시간지연체결가; US prints are free realtime).
const (
	ovTradeRSYM = 0
	ovTradeSYMB = 1
	ovTradeTYMD = 3
	ovTradeXYMD = 4
	ovTradeXHMS = 5
	ovTradeKYMD = 6
	ovTradeKHMS = 7
	ovTradeMin  = 26
)

// overseasRecord is one parsed overseas record: identity plus the provider
// time fields, kept verbatim as the sample delivers them.
type overseasRecord struct {
	RSYM  string // realtime symbol, e.g. DNASAAPL
	SYMB  string // symbol in KIS form, e.g. BRK/B
	TYMD  string // trade date (trade only)
	XYMD  string // exchange date
	XHMS  string // exchange time
	KYMD  string // Korea date
	KHMS  string // Korea time
	books bool   // HDFSASP0 record (else HDFSCNT0)
}

// parseOverseasFrame parses one HDFSASP0 or HDFSCNT0 realtime frame,
//
//	<encrypted flag>|<tr_id>|<record count>|<payload>
//
// whose payload holds count records of equal width separated by '^', the same
// envelope the domestic book and trade frames use.
func parseOverseasFrame(raw []byte) (tr string, records []overseasRecord, err error) {
	text := strings.TrimRight(string(raw), "\r\n")
	if strings.HasPrefix(strings.TrimLeft(text, " \t\r\n"), "{") {
		return "", nil, ErrNotRealtime
	}
	parts := strings.SplitN(text, "|", 4)
	if len(parts) < 4 || (parts[0] != "0" && parts[0] != "1") || parts[1] == "" {
		if len(parts) > 1 && (parts[1] == TRUSBook || parts[1] == TRUSTrade) {
			return parts[1], nil, fmt.Errorf("%w: header %q", ErrMalformed, text)
		}
		return "", nil, ErrNotRealtime
	}
	tr = parts[1]
	if tr != TRUSBook && tr != TRUSTrade {
		return tr, nil, ErrUnsupportedTR
	}
	if parts[0] == "1" {
		return tr, nil, ErrEncrypted
	}
	count, err := strconv.Atoi(parts[2])
	if err != nil || count <= 0 {
		return tr, nil, fmt.Errorf("%w: record count %q", ErrMalformed, parts[2])
	}
	fields := strings.Split(parts[3], "^")
	if len(fields)%count != 0 {
		return tr, nil, fmt.Errorf("%w: %d fields do not split into %d records", ErrMalformed, len(fields), count)
	}
	width := len(fields) / count
	minWidth := ovTradeMin
	if tr == TRUSBook {
		minWidth = ovBookMin
	}
	for i := 0; i < count; i++ {
		record := fields[i*width : (i+1)*width]
		if len(record) < minWidth {
			return tr, nil, fmt.Errorf("%w: record %d: %d fields, want at least %d", ErrMalformed, i, len(record), minWidth)
		}
		if record[ovBookSYMB] == "" {
			return tr, nil, fmt.Errorf("%w: record %d: empty symbol", ErrMalformed, i)
		}
		var r overseasRecord
		if tr == TRUSBook {
			// HDFSASP0: RSYM, SYMB, ZDIV, XYMD, XHMS, KYMD, KHMS, ...
			r = overseasRecord{
				RSYM: record[ovBookRSYM], SYMB: record[ovBookSYMB],
				XYMD: record[ovBookXYMD], XHMS: record[ovBookXHMS],
				KYMD: record[ovBookKYMD], KHMS: record[ovBookKHMS],
				books: true,
			}
		} else {
			// HDFSCNT0 carries TYMD first, shifting the time fields one
			// index right of the book layout.
			r = overseasRecord{
				RSYM: record[ovTradeRSYM], SYMB: record[ovTradeSYMB],
				TYMD: record[ovTradeTYMD],
				XYMD: record[ovTradeXYMD], XHMS: record[ovTradeXHMS],
				KYMD: record[ovTradeKYMD], KHMS: record[ovTradeKHMS],
			}
		}
		records = append(records, r)
	}
	return tr, records, nil
}

// providerTime returns the record's provider time fields, verbatim.
func (r overseasRecord) providerTime() map[string]string {
	out := map[string]string{
		"xymd": r.XYMD, "xhms": r.XHMS, "kymd": r.KYMD, "khms": r.KHMS,
	}
	if r.TYMD != "" {
		out["tymd"] = r.TYMD
	}
	return out
}
