package cryptonotices

import (
	"encoding/json"
	"testing"
	"time"
)

var received = time.Date(2026, 11, 26, 1, 0, 0, 0, time.UTC)

func TestRecordedNoticeNormalizationAndHashes(t *testing.T) {
	upbitRow := upbitFixtureRow(t)
	upbit, err := NormalizeUpbitNotice(upbitRow, map[string]bool{"STABLE": true}, received)
	if err != nil {
		t.Fatal(err)
	}
	if upbit.Source != UpbitSource || upbit.SourceEventID != "88001" || upbit.Symbol == nil || *upbit.Symbol != "STABLE" {
		t.Fatalf("upbit identity: %+v", upbit)
	}
	if !upbit.ProviderCreatedAt.Equal(time.Date(2026, 11, 26, 1, 0, 0, 0, time.UTC)) {
		t.Fatalf("created %v", upbit.ProviderCreatedAt)
	}
	if upbit.ProviderUpdatedAt == nil || !upbit.ProviderUpdatedAt.Equal(time.Date(2026, 11, 26, 1, 5, 0, 0, time.UTC)) {
		t.Fatalf("updated %v", upbit.ProviderUpdatedAt)
	}
	if upbit.ProviderCreatedRaw != "2026-11-26T10:00:00+09:00" || upbit.ProviderUpdatedRaw == nil || *upbit.ProviderUpdatedRaw != "2026-11-26T10:05:00+09:00" {
		t.Fatalf("raw timestamps %q %v", upbit.ProviderCreatedRaw, upbit.ProviderUpdatedRaw)
	}
	if upbit.EventDate != "2026-11-26" || upbit.ReleaseTimeLocal.Format("2006-01-02 15:04:05") != "2026-11-26 10:00:00" {
		t.Fatalf("times %s %v", upbit.EventDate, upbit.ReleaseTimeLocal)
	}
	if upbit.RawPayload["notice_kind"] != "listing" {
		t.Fatalf("notice kind %v", upbit.RawPayload["notice_kind"])
	}
	categories, ok := upbit.RawPayload["categories"].([]string)
	if !ok || len(categories) != 1 || categories[0] != "거래" {
		t.Fatalf("categories %#v", upbit.RawPayload["categories"])
	}
	if upbit.ContentHash != "5ff1d6d1f3efc5f3cbe3b60e4cd2a77ce63eed872156989f11dbe2d5ff17f982" {
		t.Fatalf("upbit hash %s", upbit.ContentHash)
	}
	if upbit.SourceURL != "https://upbit.com/service_center/notice?id=88001" || upbit.Title != "스테이블(STABLE) 신규 거래지원 안내" {
		t.Fatalf("title/url %q %q", upbit.Title, upbit.SourceURL)
	}

	bithumbRow := bithumbFixtureRow(t)
	bithumb, err := NormalizeBithumbNotice(bithumbRow, map[string]bool{"STABLE": true}, received)
	if err != nil {
		t.Fatal(err)
	}
	if bithumb.Source != BithumbSource || bithumb.SourceEventID != "23001" || bithumb.Symbol == nil || *bithumb.Symbol != "STABLE" {
		t.Fatalf("bithumb identity: %+v", bithumb)
	}
	if bithumb.ProviderUpdatedAt == nil || !bithumb.ProviderUpdatedAt.Equal(time.Date(2026, 11, 26, 1, 5, 0, 0, time.UTC)) {
		t.Fatalf("updated %v", bithumb.ProviderUpdatedAt)
	}
	if bithumb.ProviderUpdatedRaw == nil || *bithumb.ProviderUpdatedRaw != "2026-11-26 10:05:00" {
		t.Fatalf("updated raw %v", bithumb.ProviderUpdatedRaw)
	}
	if bithumb.RawPayload["notice_kind"] != "deposit_withdrawal_suspend" {
		t.Fatalf("kind %v", bithumb.RawPayload["notice_kind"])
	}
	if bithumb.ContentHash != "033ea6427130792b8a9a88093c47dbc715170c9a8f80f8821437d9211d08adec" {
		t.Fatalf("bithumb hash %s", bithumb.ContentHash)
	}
	canonical, err := canonicalJSON(bithumbRow)
	if err != nil {
		t.Fatal(err)
	}
	want := `{"categories":["\uc785\ucd9c\uae08"],"modified_at":"2026-11-26 10:05:00","pc_url":"https://feed.bithumb.com/notice/23001","published_at":"2026-11-26 10:00:00","title":"\uc2a4\ud14c\uc774\ube14(STABLE) \uc785\ucd9c\uae08 \uc77c\uc2dc \uc911\ub2e8 \uc548\ub0b4"}`
	if string(canonical) != want {
		t.Fatalf("canonical\n%s\nwant\n%s", canonical, want)
	}
}

func TestCanonicalJSONMatchesPythonEscaping(t *testing.T) {
	value := map[string]any{
		"z": "\x7f\x00\u2028",
		"a": "가😀/<>&",
		"n": json.Number("1.0"),
	}
	got, err := canonicalJSON(value)
	if err != nil {
		t.Fatal(err)
	}
	want := `{"a":"\uac00\ud83d\ude00/<>&","n":1.0,"z":"\u007f\u0000\u2028"}`
	if string(got) != want {
		t.Fatalf("got %s\nwant %s", got, want)
	}
}

func TestTickerAndNoticeKindRules(t *testing.T) {
	if got := ExtractTicker("신규 거래지원(STABLE)", map[string]bool{"STABLE": true}); got == nil || *got != "STABLE" {
		t.Fatalf("ticker %v", got)
	}
	for _, title := range []string{"스테이블 신규 거래지원", "신규 거래지원(OTHER)"} {
		if got := ExtractTicker(title, map[string]bool{"STABLE": true}); got != nil {
			t.Fatalf("%q: %v", title, *got)
		}
	}
	if got := ExtractTicker("(STABLE) (OTHER)", map[string]bool{"STABLE": true, "OTHER": true}); got != nil {
		t.Fatalf("two tickers: %v", *got)
	}
	if got := ExtractTicker("(stable)", map[string]bool{"STABLE": true}); got != nil {
		t.Fatalf("lowercase: %v", *got)
	}

	cases := []struct {
		title      string
		categories []string
		want       string
	}{
		{"신규 거래지원 안내", []string{"거래"}, "listing"},
		{"거래지원 종료 안내", []string{"거래"}, "delisting"},
		{"유의종목 지정 안내", []string{"거래"}, "warning_designation"},
		{"유의종목 해제 안내", []string{"거래"}, "warning_release"},
		{"유의종목 지정 해제 안내", []string{"거래"}, "warning_release"},
		{"입출금 일시 중단 안내", []string{"입출금"}, "deposit_withdrawal_suspend"},
		{"입출금 재개 안내", []string{"입출금"}, "deposit_withdrawal_resume"},
		{"점검 안내", []string{"안내"}, "other"},
		{"스테이블 원화 마켓 추가", []string{"마켓추가"}, "listing"},
		{"시빅(CVC) 거래 유의 종목 지정 안내", []string{"거래"}, "warning_designation"},
		{"해달프로토콜(HAEDAL) KRW 마켓 디지털 자산 추가", []string{"거래"}, "listing"},
		{"대시(DASH) 출금 일시 중단 안내 (11/29 18:00 ~)", []string{"입출금"}, "deposit_withdrawal_suspend"},
	}
	for _, tc := range cases {
		if got := ClassifyNoticeKind(tc.title, tc.categories); got != tc.want {
			t.Errorf("%q: %s, want %s", tc.title, got, tc.want)
		}
	}
}

func TestNormalizeRejectsContractViolations(t *testing.T) {
	row := upbitFixtureRow(t)
	delete(row, "title")
	if _, err := NormalizeUpbitNotice(row, nil, received); err == nil {
		t.Fatal("missing title accepted")
	}
	row = upbitFixtureRow(t)
	row["first_listed_at"] = "2026-11-26T10:00:00"
	if _, err := NormalizeUpbitNotice(row, nil, received); err == nil {
		t.Fatal("naive timestamp accepted")
	}
	bithumb := bithumbFixtureRow(t)
	bithumb["pc_url"] = "https://example.com/notice/1"
	if _, err := NormalizeBithumbNotice(bithumb, nil, received); err == nil {
		t.Fatal("non-allowlisted bithumb host accepted")
	}
	bithumb = bithumbFixtureRow(t)
	bithumb["pc_url"] = "http://feed.bithumb.com/notice/1"
	if _, err := NormalizeBithumbNotice(bithumb, nil, received); err == nil {
		t.Fatal("http bithumb pc_url accepted")
	}
	bithumb = bithumbFixtureRow(t)
	bithumb["modified_at"] = nil
	notice, err := NormalizeBithumbNotice(bithumb, nil, received)
	if err != nil || notice.ProviderUpdatedAt != nil || notice.ProviderUpdatedRaw != nil {
		t.Fatalf("null modified_at: %+v %v", notice, err)
	}
}

func TestRevisionLockMatchesAutoTrader(t *testing.T) {
	if got := revisionLockID(UpbitSource, Category, Market, "88001"); got != -7445780619813585242 {
		t.Fatalf("upbit lock %d", got)
	}
	if got := revisionLockID(BithumbSource, Category, Market, "23001"); got != -5874675495580631182 {
		t.Fatalf("bithumb lock %d", got)
	}
}

func TestNoticeSymbolShouldClear(t *testing.T) {
	if !noticeSymbolShouldClear("거래소 안내문 수정") {
		t.Fatal("no ticker must clear")
	}
	if noticeSymbolShouldClear("안내 (MISSING) 거래소 공지") {
		t.Fatal("one unresolved ticker must not clear")
	}
	if !noticeSymbolShouldClear("(A) (B) 안내") {
		t.Fatal("two tickers must clear")
	}
}
