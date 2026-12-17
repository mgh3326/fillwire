package krmovers

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/mgh3326/fillwire/internal/kst"
)

var testDay = time.Date(2026, 11, 24, 0, 0, 0, 0, kst.Zone)

func atKST(hour, minute, second int) time.Time {
	return time.Date(2026, 11, 24, hour, minute, second, 0, kst.Zone)
}

func TestObservationWindowsHaveExactKSTBoundaries(t *testing.T) {
	cases := []struct {
		hour, minute, second int
		want                 string
	}{
		{7, 59, 59, ""}, {8, 0, 0, "nxt_pre"}, {8, 49, 59, "nxt_pre"}, {8, 50, 0, ""},
		{9, 0, 0, "regular"}, {15, 29, 59, "regular"}, {15, 30, 0, ""}, {15, 59, 59, ""},
		{16, 0, 0, "after"}, {19, 59, 59, "after"}, {20, 0, 0, ""},
	}
	for _, tc := range cases {
		if got := ObservationWindow(atKST(tc.hour, tc.minute, tc.second)); got != tc.want {
			t.Errorf("%02d:%02d:%02d = %q, want %q", tc.hour, tc.minute, tc.second, got, tc.want)
		}
	}
}

func TestRunIDMatchesPythonUUID5(t *testing.T) {
	at := time.Date(2026, 11, 24, 1, 0, 0, 0, time.UTC)
	if got := RunIDFor(at).String(); got != "138f9937-f3e8-5a14-ad10-1d3d0e93777e" {
		t.Fatalf("run id = %s", got)
	}
}

func TestNaverPayloadClassificationAndParsing(t *testing.T) {
	row := map[string]any{
		"itemcode": "5930", "itemname": "삼성전자", "nowPrice": "78,500",
		"compareToPreviousClosePrice": "1,200", "prevChangeRate": "1.55%",
		"tradeVolume": "12.9", "tradeAmount": "12000", "marketSum": "468000000000000",
	}
	outcome := ClassifyNaverPayload([]any{row, row, map[string]any{"itemcode": "000660", "itemname": "SK하이닉스"}})
	if outcome.Status != StatusOK || len(outcome.Rows) != 2 {
		t.Fatalf("outcome = %+v", outcome)
	}
	first := outcome.Rows[0]
	if first.Symbol != "005930" || first.Rank != 1 || *first.Price != "78500" || *first.ChangeAmount != "1200" || *first.ChangeRate != "1.55" || *first.Volume != 12 || *first.TradeValue != "12000" {
		t.Fatalf("first row = %+v", first)
	}
	if outcome.Rows[1].Rank != 3 {
		t.Fatalf("provider order fallback rank = %d, want 3", outcome.Rows[1].Rank)
	}
}

func TestNaverClassificationClosedShapes(t *testing.T) {
	cases := []struct {
		payload any
		status  string
		reason  string
	}{
		{[]any{}, StatusEmpty, ReasonNoRows},
		{map[string]any{"result": map[string]any{"stocks": []any{}}}, StatusEmpty, ReasonNoRows},
		{nil, StatusError, ReasonBadResponse},
		{"<html>", StatusError, ReasonBadResponse},
		{map[string]any{"unexpected": "shape"}, StatusError, ReasonUnparseable},
		{[]any{map[string]any{"itemname": "no code"}}, StatusError, ReasonUnparseable},
	}
	for _, tc := range cases {
		outcome := ClassifyNaverPayload(tc.payload)
		if outcome.Status != tc.status || outcome.Reason == nil || *outcome.Reason != tc.reason || len(outcome.Rows) != 0 {
			t.Errorf("%#v = (%s,%v,%d), want (%s,%s,0)", tc.payload, outcome.Status, outcome.Reason, len(outcome.Rows), tc.status, tc.reason)
		}
	}
}

func TestNaverFirstListKeyWinsEvenWhenEmpty(t *testing.T) {
	payload := map[string]any{"stocks": []any{}, "meta": map[string]any{"items": []any{map[string]any{"itemcode": "005930"}}}}
	outcome := ClassifyNaverPayload(payload)
	if outcome.Status != StatusEmpty || outcome.Reason == nil || *outcome.Reason != ReasonNoRows {
		t.Fatalf("outcome = %+v", outcome)
	}
}

func TestErrorClassificationClosedVocabulary(t *testing.T) {
	cases := []struct {
		err  error
		want string
	}{
		{&HTTPError{400}, ReasonHTTP4xx}, {&HTTPError{404}, ReasonHTTP4xx},
		{&HTTPError{401}, ReasonAuth}, {&HTTPError{403}, ReasonAuth},
		{&HTTPError{429}, ReasonRateLimited}, {&HTTPError{418}, ReasonHTTP4xx},
		{&HTTPError{500}, ReasonHTTP5xx}, {ErrTimeout, ReasonTimeout},
		{ErrTransport, ReasonTransport}, {ErrBadPayload, ReasonBadResponse},
		{ErrSourceUnavailable, ReasonSourceUnavailable}, {errors.New("secret detail"), ReasonUnexpected},
	}
	for _, tc := range cases {
		if got := ClassifyError(tc.err); got != tc.want {
			t.Errorf("%v = %s, want %s", tc.err, got, tc.want)
		}
	}
}

type fakeNaver struct {
	byOrder map[string]any
	calls   []NaverRequest
}

func (f *fakeNaver) FetchDomesticStockDefault(_ context.Context, request NaverRequest) (any, error) {
	f.calls = append(f.calls, request)
	value := f.byOrder[request.OrderType+"/"+request.TradeType]
	if value == nil {
		value = f.byOrder[request.OrderType]
	}
	if err, ok := value.(error); ok {
		return nil, err
	}
	return value, nil
}

type fakeKIS struct {
	payload any
	calls   []string
	err     error
}

func (f *fakeKIS) FluctuationRank(_ context.Context, market, direction string, limit int) (any, error) {
	f.calls = append(f.calls, "fluctuation_rank:"+market+":"+direction)
	if f.err != nil {
		return nil, f.err
	}
	return f.payload, nil
}

func (f *fakeKIS) VolumeRank(_ context.Context, market string, limit int) (any, error) {
	f.calls = append(f.calls, "volume_rank:"+market)
	if f.err != nil {
		return nil, f.err
	}
	return f.payload, nil
}

var fixtureRow = map[string]any{"itemcode": "005930", "itemname": "삼성전자", "nowPrice": "78500"}

func collectAt(fetcher *fakeNaver, kis KISFetcher, now time.Time, ticks ...time.Time) RunReport {
	index := 0
	return Collect(context.Background(), CollectConfig{
		Naver: fetcher, KIS: kis,
		IsSessionDay: func(time.Time) bool { return true },
		Clock: func() time.Time {
			if index >= len(ticks) {
				return now.UTC()
			}
			value := ticks[index]
			index++
			return value
		},
	}, now)
}

func TestCollectRegularSurfacesRowsAndReceiptTimes(t *testing.T) {
	fetcher := &fakeNaver{byOrder: map[string]any{
		"up": []any{fixtureRow}, "down": []any{}, "priceTop": []any{fixtureRow, map[string]any{"itemcode": "000660"}},
	}}
	now := atKST(10, 0, 0)
	receivedUp := time.Date(2026, 11, 24, 1, 6, 12, 0, time.UTC)
	receivedPriceTop := time.Date(2026, 11, 24, 1, 9, 30, 0, time.UTC)
	report := collectAt(fetcher, nil, now, receivedUp, time.Time{}, receivedPriceTop)
	if report.Status != "collected" || report.SnapshotAt != now.UTC() || report.TradingDate != "2026-11-24" || len(report.Surfaces) != 3 {
		t.Fatalf("report = %+v", report)
	}
	wantCalls := []NaverRequest{
		{TradeType: "KRX", MarketType: "ALL", OrderType: "up", StartIdx: 0, PageSize: 50},
		{TradeType: "KRX", MarketType: "ALL", OrderType: "down", StartIdx: 0, PageSize: 50},
		{TradeType: "KRX", MarketType: "ALL", OrderType: "priceTop", StartIdx: 0, PageSize: 50},
	}
	if len(fetcher.calls) != 3 {
		t.Fatalf("calls = %+v", fetcher.calls)
	}
	for i := range wantCalls {
		if fetcher.calls[i] != wantCalls[i] {
			t.Errorf("call %d = %+v, want %+v", i, fetcher.calls[i], wantCalls[i])
		}
	}
	statuses := map[string]SurfaceReport{}
	for _, surface := range report.Surfaces {
		statuses[surface.OrderType] = surface
	}
	if statuses["up"].Status != StatusOK || statuses["down"].Status != StatusEmpty || statuses["priceTop"].RowCount != 2 {
		t.Fatalf("surfaces = %+v", report.Surfaces)
	}
	row := statuses["up"].Rows[0]
	if row.Surface != "domestic_market_stock_default" || statuses["up"].Surface != "stock:KRX:ALL:up" ||
		row.TradeType != "KRX" || row.MarketType != "ALL" || row.Market != "kr" || row.AssetType != nil || row.FieldReasons != nil || row.RawPayload != nil {
		t.Fatalf("row = %+v surface %+v", row, statuses["up"])
	}
	if row.FirstReceivedAt == nil || !row.FirstReceivedAt.Equal(receivedUp) {
		t.Fatalf("first_received_at = %v, want %v", row.FirstReceivedAt, receivedUp)
	}
	if got := statuses["priceTop"].Rows[0].FirstReceivedAt; got == nil || !got.Equal(receivedPriceTop) {
		t.Fatalf("priceTop first_received_at = %v, want %v", got, receivedPriceTop)
	}
}

func TestCollectOutsideSessionFetchesNothing(t *testing.T) {
	fetcher := &fakeNaver{byOrder: map[string]any{}}
	report := collectAt(fetcher, nil, atKST(15, 45, 0))
	if report.Status != "outside_session" || len(report.Surfaces) != 0 || len(fetcher.calls) != 0 {
		t.Fatalf("report=%+v calls=%+v", report, fetcher.calls)
	}
	called := false
	report = Collect(context.Background(), CollectConfig{
		Naver:        fetcher,
		IsSessionDay: func(time.Time) bool { called = true; return false },
	}, atKST(10, 0, 0))
	if report.Status != "outside_session" || !called || len(fetcher.calls) != 0 {
		t.Fatalf("calendar fail-closed report=%+v called=%v calls=%d", report, called, len(fetcher.calls))
	}
}

func TestCollectExtendedSurfaceOrderAndNames(t *testing.T) {
	fetcher := &fakeNaver{byOrder: map[string]any{"up": []any{fixtureRow}, "down": []any{}, "priceTop": []any{fixtureRow}}}
	report := collectAt(fetcher, nil, atKST(16, 0, 0))
	if len(report.Surfaces) != 5 {
		t.Fatalf("surfaces = %+v", report.Surfaces)
	}
	wantSurfaces := []string{
		"stock:naver_stock:NXT:nxt_post:ALL:up", "stock:naver_stock:NXT:nxt_post:ALL:down",
		"stock:naver_stock:KRX:krx_after:ALL:up", "stock:naver_stock:KRX:krx_after:ALL:down", "stock:naver_stock:KRX:krx_after:ALL:priceTop",
	}
	wantTrades := []string{"NXT", "NXT", "KRX", "KRX", "KRX"}
	for i := range wantSurfaces {
		if report.Surfaces[i].Surface != wantSurfaces[i] || fetcher.calls[i].TradeType != wantTrades[i] {
			t.Errorf("%d surface=%s trade=%s", i, report.Surfaces[i].Surface, fetcher.calls[i].TradeType)
		}
		if len(report.Surfaces[i].Rows) > 0 && report.Surfaces[i].Rows[0].Surface != wantSurfaces[i] {
			t.Errorf("stored surface = %s, want %s", report.Surfaces[i].Rows[0].Surface, wantSurfaces[i])
		}
	}
}

func TestNXTFallsBackOnlyForDocumentedUnsupported4xx(t *testing.T) {
	kisPayload := []map[string]any{{"stck_shrn_iscd": "005930", "hts_kor_isnm": "삼성전자", "stck_prpr": "171300", "prdy_ctrt": "-0.12"}}
	for _, status := range []int{400, 404} {
		naver := &fakeNaver{byOrder: map[string]any{"up": &HTTPError{StatusCode: status}}}
		kis := &fakeKIS{payload: kisPayload}
		outcome := FetchExtendedSurface(context.Background(), naver, kis, "NXT", "up")
		if outcome.Status != StatusOK || outcome.Source != KISSource || len(kis.calls) != 1 {
			t.Errorf("status %d outcome=%+v kis=%v", status, outcome, kis.calls)
		}
	}
	for status, reason := range map[int]string{401: ReasonAuth, 403: ReasonAuth, 429: ReasonRateLimited, 418: ReasonHTTP4xx} {
		naver := &fakeNaver{byOrder: map[string]any{"up": &HTTPError{StatusCode: status}}}
		kis := &fakeKIS{payload: kisPayload}
		outcome := FetchExtendedSurface(context.Background(), naver, kis, "NXT", "up")
		if outcome.Status != StatusError || outcome.Source != NaverSource || outcome.Reason == nil || *outcome.Reason != reason || len(kis.calls) != 0 {
			t.Errorf("status %d outcome=%+v kis=%v", status, outcome, kis.calls)
		}
	}
}

func TestKISPayloadNormalization(t *testing.T) {
	outcome := ClassifyKISPayload([]map[string]any{
		{"stck_shrn_iscd": "0256c0", "hts_kor_isnm": "새코드", "stck_prpr": "1,000", "prdy_vrss": "10", "prdy_ctrt": "1.01", "acml_vol": "123", "acml_tr_pbmn": "456", "hts_avls": "10224000"},
		{"mksc_shrn_iscd": "0009K0", "hts_kor_isnm": "알파", "stck_prpr": "2000"},
		{"stck_shrn_iscd": "bad!", "hts_kor_isnm": "무효"},
		{"stck_shrn_iscd": "12345", "hts_kor_isnm": "짧은코드"},
		{"stck_shrn_iscd": "1234ı0", "hts_kor_isnm": "비ASCII"},
	})
	if outcome.Status != StatusOK || len(outcome.Rows) != 2 {
		t.Fatalf("outcome = %+v", outcome)
	}
	row := outcome.Rows[0]
	if row.Symbol != "0256C0" || row.Rank != 1 || *row.Price != "1000" || *row.Volume != 123 || *row.TradeValue != "456" {
		t.Fatalf("row = %+v", row)
	}
	if *row.MarketCap != "1022400000000000" {
		t.Fatalf("market cap = %q", *row.MarketCap)
	}
	if outcome.Rows[1].Rank != 2 {
		t.Fatalf("rank of skipped-position row = %d, want original index 2", outcome.Rows[1].Rank)
	}
}

func TestKISNilFetcherIsSourceUnavailable(t *testing.T) {
	outcome := FetchKISSurface(context.Background(), nil, "up")
	if outcome.Status != StatusError || outcome.Reason == nil || *outcome.Reason != ReasonSourceUnavailable || outcome.Source != KISSource {
		t.Fatalf("outcome = %+v", outcome)
	}
}

func TestSlimRawPayload(t *testing.T) {
	if got := SlimRawPayload(map[string]string{"row": "secret", "trade_value_basis": "provider"}); len(got) != 1 || got["trade_value_basis"] != "provider" {
		t.Fatalf("slim = %#v", got)
	}
	for _, raw := range []map[string]string{nil, {}, {"trade_value_basis": ""}} {
		if got := SlimRawPayload(raw); got != nil {
			t.Fatalf("slim(%#v) = %#v, want nil", raw, got)
		}
	}
}

func TestNaverZeroOrMissingRankFallsBackToProviderOrder(t *testing.T) {
	outcome := ClassifyNaverPayload([]any{
		map[string]any{"itemcode": "005930", "rank": "0"},
		map[string]any{"itemcode": "000660", "rank": "7"},
	})
	if outcome.Status != StatusOK || outcome.Rows[0].Rank != 1 || outcome.Rows[1].Rank != 7 {
		t.Fatalf("rows = %+v", outcome.Rows)
	}
}

func TestFindRowsDoesNotRescanSubtrees(t *testing.T) {
	var payload any = map[string]any{"leaf": "not a row"}
	for i := 0; i < 32; i++ {
		payload = map[string]any{"result": payload}
	}
	done := make(chan []map[string]any, 1)
	go func() { done <- findRows(payload) }()
	select {
	case rows := <-done:
		if len(rows) != 0 {
			t.Fatalf("rows = %v", rows)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("findRows rescanned nested subtrees exponentially")
	}
}

func TestFindRowsIgnoresArbitraryListKeys(t *testing.T) {
	payload := map[string]any{
		"meta": map[string]any{
			"notes": []any{map[string]any{"itemcode": "005930", "nowPrice": "1"}},
		},
	}
	if rows := findRows(payload); len(rows) != 0 {
		t.Fatalf("rows = %v", rows)
	}
	outcome := ClassifyNaverPayload(payload)
	if outcome.Status != StatusError || outcome.Reason == nil || *outcome.Reason != ReasonUnparseable || len(outcome.Rows) != 0 {
		t.Fatalf("outcome = %+v", outcome)
	}
}

func TestDecimalRejectsNonDecimalRadixNotation(t *testing.T) {
	for _, raw := range []string{"0x10", "0b101", "0o17", "0x1p2", "1/2", "", "NaN", "Infinity", "1__0"} {
		if got, ok := parseDecimal(raw); ok {
			t.Errorf("parseDecimal(%q) = %q, want rejection", raw, got)
		}
	}
	cases := map[string]string{
		"1e3": "1000", "1E-2": "0.01", "+1.5": "1.5", "-.5": "-0.5",
		".5": "0.5", "1.": "1", "1_000": "1000",
	}
	for raw, want := range cases {
		got, ok := parseDecimal(raw)
		if !ok || got != want {
			t.Errorf("parseDecimal(%q) = %q,%v, want %q,true", raw, got, ok, want)
		}
	}
}
