package krtradingflags

import (
	"encoding/json"
	"errors"
	"reflect"
	"testing"
)

func byKey(t *testing.T, obs []Observation, symbol, category string) Observation {
	t.Helper()
	var matches []Observation
	for _, o := range obs {
		if o.Symbol == symbol && o.Category == category {
			matches = append(matches, o)
		}
	}
	if len(matches) != 1 {
		t.Fatalf("%s/%s: %d matches (%+v)", symbol, category, len(matches), matches)
	}
	return matches[0]
}

func TestNaverStatusFixtureMatchesAutoTraderGolden(t *testing.T) {
	golden := loadGolden(t, "naver_golden.json")
	obs, skipped, err := ParseNaverStatusPayload(readTestdata(t, "naver_management_sample.json"))
	if err != nil {
		t.Fatal(err)
	}
	if skipped != golden.SkippedItems {
		t.Fatalf("skipped %d, golden %d", skipped, golden.SkippedItems)
	}
	got := toGolden(obs)
	if !reflect.DeepEqual(got, golden.Observations) {
		t.Fatalf("observations differ from auto_trader golden:\ngot  %+v\nwant %+v", got, golden.Observations)
	}
}

func TestNaverStatusFixtureManagementDateReasonAndAlert01(t *testing.T) {
	obs, skipped, err := ParseNaverStatusPayload(readTestdata(t, "naver_management_sample.json"))
	if err != nil || skipped != 0 {
		t.Fatalf("skipped=%d err=%v", skipped, err)
	}
	management := byKey(t, obs, "724900", CategoryManagement)
	if management.State != "designated" || management.RawCode != "1" || management.Source != SourceNaverIntraday {
		t.Fatalf("management %+v", management)
	}
	if management.ReasonCode == nil || *management.ReasonCode != "6045" {
		t.Fatalf("reason %v", management.ReasonCode)
	}
	if management.EffectiveDate == nil || *management.EffectiveDate != "2026-06-10" {
		t.Fatalf("effective date %v", management.EffectiveDate)
	}
	alert := byKey(t, obs, "724900", CategoryMarketAlert)
	if alert.State != "caution" || alert.RawCode != "01" {
		t.Fatalf("alert %+v", alert)
	}
	halt := byKey(t, obs, "724900", CategoryTradingHalt)
	if halt.State != "none" || halt.RawCode != "N" {
		t.Fatalf("halt %+v", halt)
	}
}

func TestNaverStatusHaltedRowCarriesDateReasonAndRawManagement(t *testing.T) {
	obs, _, err := ParseNaverStatusPayload(readTestdata(t, "naver_management_sample.json"))
	if err != nil {
		t.Fatal(err)
	}
	halt := byKey(t, obs, "724901", CategoryTradingHalt)
	if halt.State != "halted" || halt.RawCode != "Y" {
		t.Fatalf("halt %+v", halt)
	}
	if halt.ReasonCode == nil || *halt.ReasonCode != "625" {
		t.Fatalf("halt reason %v", halt.ReasonCode)
	}
	if halt.EffectiveDate == nil || *halt.EffectiveDate != "2026-06-08" {
		t.Fatalf("halt date %v", halt.EffectiveDate)
	}
	management := byKey(t, obs, "724901", CategoryManagement)
	if management.State != StateUnmapped || management.RawCode != "3" {
		t.Fatalf("management %+v", management)
	}
}

func TestNaverStatusNeverEmitsDelistingObservation(t *testing.T) {
	obs, _, err := ParseNaverStatusPayload(readTestdata(t, "naver_management_sample.json"))
	if err != nil {
		t.Fatal(err)
	}
	for _, o := range obs {
		if o.Category == CategoryDelistingTrade {
			t.Fatalf("delisting observation emitted: %+v", o)
		}
	}
}

func TestNaverStatusUnknownMarketAlertCodeIsKeptRaw(t *testing.T) {
	obs, _, err := ParseNaverStatusPayload([]byte(`[{"itemcode":"005930","marketAlertType":"09"}]`))
	if err != nil {
		t.Fatal(err)
	}
	if len(obs) != 1 || obs[0].State != StateUnmapped || obs[0].RawCode != "09" {
		t.Fatalf("obs %+v", obs)
	}
}

func TestNaverStatusMissingFieldYieldsNoObservation(t *testing.T) {
	obs, skipped, err := ParseNaverStatusPayload([]byte(`[{"itemcode":"005930"}]`))
	if err != nil || skipped != 0 || len(obs) != 0 {
		t.Fatalf("obs=%+v skipped=%d err=%v", obs, skipped, err)
	}
}

func TestNaverStatusBadSymbolRowsAreSkippedAndCounted(t *testing.T) {
	payload := `[{"itemcode":"12"},"not-a-row",{"itemcode":"224060","tradeStopYn":"N"}]`
	obs, skipped, err := ParseNaverStatusPayload([]byte(payload))
	if err != nil {
		t.Fatal(err)
	}
	if skipped != 2 || len(obs) != 1 || obs[0].Symbol != "224060" {
		t.Fatalf("obs=%+v skipped=%d", obs, skipped)
	}
}

func TestNaverStatusWrappedStocksListIsAccepted(t *testing.T) {
	payload := `{"stocks":[{"itemcode":"724900","manageStatusGb":"1","tradeStopYn":"N","marketAlertType":"01"}]}`
	obs, _, err := ParseNaverStatusPayload([]byte(payload))
	if err != nil {
		t.Fatal(err)
	}
	if byKey(t, obs, "724900", CategoryMarketAlert).State != "caution" {
		t.Fatalf("obs %+v", obs)
	}
}

func TestNaverStatusNonListShapeIsRefused(t *testing.T) {
	for _, payload := range []string{`{"error":"x"}`, `"text"`, `null`, `7`, `{"stocks":"x"}`} {
		_, _, err := ParseNaverStatusPayload([]byte(payload))
		var flagErr *Error
		if !errors.As(err, &flagErr) || flagErr.Reason != "shape" {
			t.Fatalf("payload %s: error %v", payload, err)
		}
	}
}

func TestNaverStatusInvalidJSONIsRefused(t *testing.T) {
	for _, payload := range []string{``, `[`, `[]{}`} {
		_, _, err := ParseNaverStatusPayload([]byte(payload))
		var flagErr *Error
		if !errors.As(err, &flagErr) || flagErr.Reason != "invalid_json" {
			t.Fatalf("payload %q: error %v", payload, err)
		}
	}
}

func TestNaverStatusNumberValuesMatchPythonString(t *testing.T) {
	payload := `[{"itemcode":"724900","manageStatusGb":1,"tradeStopYn":"N","managementDate":20260610,"managementReasonCode":6045}]`
	obs, _, err := ParseNaverStatusPayload([]byte(payload))
	if err != nil {
		t.Fatal(err)
	}
	management := byKey(t, obs, "724900", CategoryManagement)
	if management.State != "designated" || management.RawCode != "1" {
		t.Fatalf("management %+v", management)
	}
	if management.EffectiveDate == nil || *management.EffectiveDate != "2026-06-10" {
		t.Fatalf("date %v", management.EffectiveDate)
	}
	if management.ReasonCode == nil || *management.ReasonCode != "6045" {
		t.Fatalf("reason %v", management.ReasonCode)
	}
}

func TestNaverStatusNullFieldIsAbsent(t *testing.T) {
	payload := `[{"itemcode":"724900","manageStatusGb":null,"tradeStopYn":null,"marketAlertType":null}]`
	obs, skipped, err := ParseNaverStatusPayload([]byte(payload))
	if err != nil || skipped != 0 || len(obs) != 0 {
		t.Fatalf("obs=%+v skipped=%d err=%v", obs, skipped, err)
	}
}

func TestNaverStatusInvalidDateIsDroppedNotGuessed(t *testing.T) {
	var item map[string]any
	if err := json.Unmarshal([]byte(`{"itemcode":"724900","manageStatusGb":"1","managementDate":"20260230"}`), &item); err != nil {
		t.Fatal(err)
	}
	payload, _ := json.Marshal([]any{item})
	obs, _, err := ParseNaverStatusPayload(payload)
	if err != nil {
		t.Fatal(err)
	}
	if byKey(t, obs, "724900", CategoryManagement).EffectiveDate != nil {
		t.Fatalf("invalid date kept: %+v", obs)
	}
}
