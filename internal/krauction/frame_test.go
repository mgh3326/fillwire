package krauction

import (
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

// krxColumns and nxtColumns are the columns lists of exp_ccnl_krx and
// exp_ccnl_nxt at the pinned commit (see frame.go), upper-cased; the KRX
// sample spells them in lower case.
var krxColumns = strings.Fields(`MKSC_SHRN_ISCD STCK_CNTG_HOUR STCK_PRPR PRDY_VRSS_SIGN PRDY_VRSS
PRDY_CTRT WGHN_AVRG_STCK_PRC STCK_OPRC STCK_HGPR STCK_LWPR ASKP1 BIDP1 CNTG_VOL ACML_VOL
ACML_TR_PBMN SELN_CNTG_CSNU SHNU_CNTG_CSNU NTBY_CNTG_CSNU CTTR SELN_CNTG_SMTN SHNU_CNTG_SMTN
CNTG_CLS_CODE SHNU_RATE PRDY_VOL_VRSS_ACML_VOL_RATE OPRC_HOUR OPRC_VRSS_PRPR_SIGN OPRC_VRSS_PRPR
HGPR_HOUR HGPR_VRSS_PRPR_SIGN HGPR_VRSS_PRPR LWPR_HOUR LWPR_VRSS_PRPR_SIGN LWPR_VRSS_PRPR
BSOP_DATE NEW_MKOP_CLS_CODE TRHT_YN ASKP_RSQN1 BIDP_RSQN1 TOTAL_ASKP_RSQN TOTAL_BIDP_RSQN
VOL_TNRT PRDY_SMNS_HOUR_ACML_VOL PRDY_SMNS_HOUR_ACML_VOL_RATE HOUR_CLS_CODE MRKT_TRTM_CLS_CODE`)

var nxtColumns = append(slices.Clone(krxColumns), "VI_STND_PRC")

func TestFieldPositionsMatchTheOfficialSample(t *testing.T) {
	if len(krxColumns) != widthKRX || len(nxtColumns) != widthNXT {
		t.Fatalf("widths %d/%d, want %d/%d", len(krxColumns), len(nxtColumns), widthKRX, widthNXT)
	}
	for name, at := range map[string]int{
		"MKSC_SHRN_ISCD": fieldSymbol, "STCK_CNTG_HOUR": fieldHour, "STCK_PRPR": fieldPrice,
		"PRDY_VRSS_SIGN": fieldSign, "PRDY_CTRT": fieldChangePct, "ASKP1": fieldAsk1, "BIDP1": fieldBid1,
		"CNTG_VOL": fieldCntgVol, "BSOP_DATE": fieldDate, "ASKP_RSQN1": fieldAskQty1, "BIDP_RSQN1": fieldBidQty1,
	} {
		if got := slices.Index(krxColumns, name); got != at {
			t.Errorf("%s at %d, sample has it at %d", name, at, got)
		}
		if got := slices.Index(nxtColumns, name); got != at {
			t.Errorf("NXT %s at %d, sample has it at %d", name, at, got)
		}
	}
}

func fixture(t *testing.T, name string) []byte {
	t.Helper()
	data, err := os.ReadFile(filepath.Join("testdata", name))
	if err != nil {
		t.Fatal(err)
	}
	return data
}

func TestParseFrameSplitsDocumentedRecords(t *testing.T) {
	tr, records, err := ParseFrame(fixture(t, "h0stanc0_two.txt"))
	if err != nil || tr != TRKRX || len(records) != 2 {
		t.Fatalf("tr %q records %d err %v", tr, len(records), err)
	}
	for i, symbol := range []string{"005930", "005935"} {
		rec := records[i]
		if rec.TR != TRKRX || rec.Fields[fieldSymbol] != symbol || len(rec.Fields) != widthKRX {
			t.Fatalf("record %d: %+v", i, rec)
		}
		// Raw is the record's own bytes: no header, no neighbour.
		if strings.Contains(rec.Raw, "|") || strings.Count(rec.Raw, "^") != widthKRX-1 || !strings.HasPrefix(rec.Raw, symbol+"^") {
			t.Fatalf("record %d raw %q", i, rec.Raw)
		}
	}
	whole := strings.TrimSpace(strings.SplitN(string(fixture(t, "h0stanc0_two.txt")), "|", 4)[3])
	if records[0].Raw+"^"+records[1].Raw != whole {
		t.Fatal("records do not rebuild the payload")
	}

	tr, records, err = ParseFrame(fixture(t, "h0nxanc0_one.txt"))
	if err != nil || tr != TRNXT || len(records) != 1 || len(records[0].Fields) != widthNXT {
		t.Fatalf("NXT: tr %q records %+v err %v", tr, records, err)
	}
}

func TestParseFrameRefusals(t *testing.T) {
	krx := strings.TrimSpace(string(fixture(t, "h0stanc0_one.txt")))
	payload := strings.SplitN(krx, "|", 4)[3]
	for _, tc := range []struct {
		raw  string
		want error
	}{
		{`{"header":{"tr_id":"H0STANC0"},"body":{"rt_cd":"0"}}`, ErrNotRealtime},
		{"0|H0STCNT0|001|" + payload, ErrUnsupportedTR},
		// The integrated feed is never parsed into rows.
		{"0|H0UNANC0|001|" + payload, ErrUnsupportedTR},
		{"1|H0STANC0|001|" + payload, ErrEncrypted},
		{"0|H0STANC0|abc|" + payload, ErrMalformed},
		{"0|H0STANC0|002|" + payload + "^x", ErrMalformed},
		// A KRX-width record under the NXT transaction is one field short.
		{"0|H0NXANC0|001|" + payload, ErrMalformed},
		{"0|H0STANC0|001", ErrMalformed},
	} {
		if _, _, err := ParseFrame([]byte(tc.raw)); !errors.Is(err, tc.want) {
			t.Errorf("%.40q: err %v, want %v", tc.raw, err, tc.want)
		}
	}
	// KIS appends fields at the end: a wider record keeps every position.
	tr, records, err := ParseFrame([]byte("0|H0STANC0|001|" + payload + "^EXTRA"))
	if err != nil || tr != TRKRX || records[0].Fields[fieldSymbol] != "005930" {
		t.Fatalf("wider record: %v", err)
	}
}
