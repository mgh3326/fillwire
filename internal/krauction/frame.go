package krauction

import (
	"errors"
	"fmt"
	"strconv"
	"strings"
)

// KIS realtime expected-execution transactions (국내주식 실시간예상체결). Only
// the two pairs auto_trader's table accepts are followed: H0STANC0 is KRX and
// H0NXANC0 is NXT. The integrated feed H0UNANC0 has no verified exchange and
// is never subscribed (hk 7543 CHECK).
const (
	TRKRX = "H0STANC0"
	TRNXT = "H0NXANC0"
)

// Venues stored in research.kr_auction_observations.venue.
const (
	VenueKRX = "KRX"
	VenueNXT = "NXT"
)

// VenueOf maps a followed transaction to its table venue.
func VenueOf(tr string) (string, bool) {
	switch tr {
	case TRKRX:
		return VenueKRX, true
	case TRNXT:
		return VenueNXT, true
	}
	return "", false
}

// Field positions in one record. The layout is the columns list of the
// official KIS sample at the commit the hk 7543 contract pins:
// https://github.com/koreainvestment/open-trading-api/blob/f098dc73cd418042d74f3c09c8dc6b80ee50f6a0/examples_user/domestic_stock/domestic_stock_functions_ws.py#L616-L892
// (exp_ccnl_krx for H0STANC0, exp_ccnl_nxt for H0NXANC0; file sha256
// 7fffe96a4b1597c0431b2b75682047067e7dc7adca60740b8cccd362da3116fa). Both
// lists share the first 45 names in the same order; the NXT list appends
// VI_STND_PRC. Only the fields the table stores are named here.
const (
	fieldSymbol    = 0  // MKSC_SHRN_ISCD 유가증권 단축 종목코드
	fieldHour      = 1  // STCK_CNTG_HOUR 주식 체결 시간 (HHMMSS)
	fieldPrice     = 2  // STCK_PRPR 주식 현재가 (expected price)
	fieldSign      = 3  // PRDY_VRSS_SIGN 전일 대비 부호
	fieldChangePct = 5  // PRDY_CTRT 전일 대비율
	fieldAsk1      = 10 // ASKP1 매도호가1
	fieldBid1      = 11 // BIDP1 매수호가1
	fieldCntgVol   = 12 // CNTG_VOL 체결 거래량 (expected quantity: unverified)
	fieldDate      = 33 // BSOP_DATE 영업 일자 (YYYYMMDD)
	fieldAskQty1   = 36 // ASKP_RSQN1 매도호가 잔량1
	fieldBidQty1   = 37 // BIDP_RSQN1 매수호가 잔량1
)

// Record widths of the sample's columns lists. A wider record is accepted
// (KIS appends fields at the end, which moves no position above); a narrower
// one is malformed.
const (
	widthKRX = 45
	widthNXT = 46
)

var (
	// ErrNotRealtime marks a JSON system frame (subscribe ACK, PINGPONG).
	ErrNotRealtime = errors.New("krauction: not a realtime data frame")
	// ErrUnsupportedTR marks a realtime frame of another transaction.
	ErrUnsupportedTR = errors.New("krauction: unsupported transaction")
	// ErrEncrypted marks an encrypted frame; quote frames arrive in plain text.
	ErrEncrypted = errors.New("krauction: encrypted frame")
	// ErrMalformed marks a frame whose records cannot be split.
	ErrMalformed = errors.New("krauction: malformed frame")
)

// Record is one record split out of a realtime frame. Raw is the record's
// own KIS bytes (its fields joined by '^'), without the transport header
// and without the separator to the next record: frame_sha256 hashes it.
type Record struct {
	TR     string
	Raw    string
	Fields []string
}

// ParseFrame splits one realtime frame,
//
//	<encrypted flag>|<tr_id>|<record count>|<payload>
//
// whose payload holds count records of equal width separated by '^' (the
// envelope every KIS domestic realtime quote uses).
func ParseFrame(raw []byte) (string, []Record, error) {
	text := strings.TrimRight(string(raw), "\r\n")
	if strings.HasPrefix(strings.TrimLeft(text, " \t\r\n"), "{") {
		return "", nil, ErrNotRealtime
	}
	parts := strings.SplitN(text, "|", 4)
	if len(parts) < 4 || (parts[0] != "0" && parts[0] != "1") || parts[1] == "" {
		if len(parts) > 1 {
			if _, ok := VenueOf(parts[1]); ok {
				return parts[1], nil, fmt.Errorf("%w: header", ErrMalformed)
			}
		}
		return "", nil, ErrNotRealtime
	}
	tr := parts[1]
	width := widthKRX
	switch tr {
	case TRKRX:
	case TRNXT:
		width = widthNXT
	default:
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
	each := len(fields) / count
	if each < width {
		return tr, nil, fmt.Errorf("%w: %d fields per record, want at least %d", ErrMalformed, each, width)
	}
	records := make([]Record, 0, count)
	for i := 0; i < count; i++ {
		own := fields[i*each : (i+1)*each]
		records = append(records, Record{TR: tr, Raw: strings.Join(own, "^"), Fields: own})
	}
	return tr, records, nil
}
