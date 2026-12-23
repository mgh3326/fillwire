package krdisclosure

import (
	"bytes"
	"errors"
	"os"
	"testing"
)

// The fixture is the public DART filing 20261211900567 as the exchange
// delivered it: an HTML page in the <receipt>.xml entry, with unclosed meta
// tags, lower-case tags and a euc-kr meta over UTF-8 bytes.
const dividendHTMLFixture = "testdata/dart_dividend_html_20261211900567.html"

func readDividendHTMLFixture(t *testing.T) []byte {
	t.Helper()
	document, err := os.ReadFile(dividendHTMLFixture)
	if err != nil {
		t.Fatal(err)
	}
	return document
}

func requireBadResponse(t *testing.T, err error) {
	t.Helper()
	var failed *Failure
	if !errors.As(err, &failed) || failed.Code != codeBadResponse {
		t.Fatalf("want bad_response, got %v", err)
	}
}

func TestDividendDateHTMLFixture(t *testing.T) {
	document := readDividendHTMLFixture(t)
	date, err := dividendDate(document, true)
	if err != nil || date != "2026-12-31" {
		t.Fatalf("generic label: date=%q err=%v", date, err)
	}
	date, err = dividendDate(document, false)
	if err != nil || date != "" {
		t.Fatalf("without generic label: date=%q err=%v", date, err)
	}
}

func TestDividendDateHTMLPrefixVariants(t *testing.T) {
	document := readDividendHTMLFixture(t)
	variants := map[string][]byte{
		"byte-order mark":          append([]byte("\xEF\xBB\xBF"), document...),
		"leading comment":          append([]byte("<!-- DART 공시 원문 -->\r\n"), document...),
		"mark, space and comments": append([]byte("\xEF\xBB\xBF \r\n<!-- a --><!-- b -->\n"), document...),
		"doctype":                  append([]byte("<!DOCTYPE html>\n"), document...),
	}
	for name, variant := range variants {
		date, err := dividendDate(variant, true)
		if err != nil || date != "2026-12-31" {
			t.Errorf("%s: date=%q err=%v", name, date, err)
		}
	}
}

func TestDividendDateHTMLInvalidUTF8IsBadResponse(t *testing.T) {
	document := bytes.Replace(readDividendHTMLFixture(t), []byte("<title>"), []byte("<title>\xff"), 1)
	_, err := dividendDate(document, true)
	requireBadResponse(t, err)
}

func TestDividendDateHTMLWithoutTableIsBadResponse(t *testing.T) {
	document := []byte("<!doctype html><html><head><title>기준일</title></head><body><p>기준일 2026-12-31</p></body></html>")
	_, err := dividendDate(document, true)
	requireBadResponse(t, err)
}

func TestDividendDateHTMLTwoDatesGiveNoValue(t *testing.T) {
	document := []byte(`<html><body><table>
<tr><td>기준일</td><td>2026-12-31</td></tr>
<tr><td>기준일</td><td>2027-01-02</td></tr>
</table></body></html>`)
	date, err := dividendDate(document, true)
	if err != nil || date != "" {
		t.Fatalf("date=%q err=%v", date, err)
	}
}

func TestDividendDateBrokenXMLIsBadResponse(t *testing.T) {
	for name, document := range map[string]string{
		"unclosed root":  `<DOCUMENT><TABLE><TR><TD>1. 배당기준일</TD><TD>2026년 12월 31일</TD></TR></TABLE>`,
		"mismatched end": `<DOCUMENT><TABLE><TR><TD>1. 배당기준일</TD><TD>2026년 12월 31일</TABLE></DOCUMENT>`,
	} {
		_, err := dividendDate([]byte(document), false)
		if err == nil {
			t.Errorf("%s: want bad_response", name)
			continue
		}
		requireBadResponse(t, err)
	}
}
