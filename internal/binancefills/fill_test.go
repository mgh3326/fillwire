package binancefills

import (
	"encoding/json"
	"os"
	"reflect"
	"testing"
	"time"
)

func fixture(t *testing.T, name string) []byte {
	t.Helper()
	raw, err := os.ReadFile("testdata/" + name + ".json")
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func TestDocumentedFillFrames(t *testing.T) {
	// The official order-update examples are NEW. Their TRADE variants
	// change execution, quantity, fee and other fill-specific values.
	// Spot: https://github.com/binance/binance-spot-api-docs/blob/master/user-data-stream.md#order-update
	// USD-M: https://developers.binance.com/en/docs/products/derivatives-trading-usds-futures/user-data-streams#event-order-update
	const fingerprint = "1d4b145b95b863a4a01af0e150437118b3518102f3b24eae34d90b4132bfc2c3"
	if got := sha([]byte("P4-fixture-alias")); got != fingerprint {
		t.Fatalf("P4 fingerprint = %s", got)
	}
	received := time.Date(2026, 12, 14, 12, 24, 36, 123456789, time.FixedZone("KST", 9*3600))
	cases := []struct {
		product product
		want    string
	}{
		{spot, `{"account_fingerprint":"` + fingerprint + `","product":"spot","symbol":"ETHBTC","trade_id":9007199254740993,
			"order_id":4293153,"client_order_id":"mUvoqJxFIILMdfAW5iGSOW","side":"BUY","price":"0.10264410",
			"qty":"0.02000000","quote_qty":"0.0020528820000000","commission":"0.00002000","commission_asset":"ETH",
			"is_maker":true,"realized_pnl":null,"position_side":null,"trade_time":"2017-07-07T05:34:18.657Z",
			"received_at":"2026-12-14T03:24:36.123456789Z","raw_sha256":"e6d47e6e5fd4b291ea9c26189ae1821f6fdbd1b08a67b927f55326a9aabbe9eb"}`},
		{usdm, `{"account_fingerprint":"` + fingerprint + `","product":"usdm","symbol":"BTCUSDT","trade_id":123456,
			"order_id":8886774,"client_order_id":"TEST","side":"SELL","price":"9910.00","qty":"0.001",
			"quote_qty":"9.91000","commission":"0.00396400","commission_asset":"USDT","is_maker":false,
			"realized_pnl":"-0.0400","position_side":"LONG","trade_time":"2019-09-19T07:51:05.649Z",
			"received_at":"2026-12-14T03:24:36.123456789Z","raw_sha256":"1944e4095b37f249e50860cedae8b9b1573768601f7fe7ec2da4bbc5a2be2a66"}`},
	}
	for _, tc := range cases {
		t.Run(string(tc.product), func(t *testing.T) {
			got, err := parseFrame(tc.product, fixture(t, string(tc.product)+"-trade"), fingerprint, received)
			if err != nil || got == nil {
				t.Fatalf("fill missing: %v", err)
			}
			wire, err := json.Marshal(got)
			if err != nil {
				t.Fatal(err)
			}
			// RawMessage comparison preserves integer digits and differentiates null from a missing member.
			var gotFields, wantFields map[string]json.RawMessage
			if json.Unmarshal(wire, &gotFields) != nil || json.Unmarshal([]byte(tc.want), &wantFields) != nil ||
				!reflect.DeepEqual(gotFields, wantFields) {
				t.Fatalf("wire fill = %s, want %s", wire, tc.want)
			}
			ignored, err := parseFrame(tc.product, fixture(t, string(tc.product)+"-new"), fingerprint, received)
			if ignored != nil || err != nil {
				t.Fatalf("non-trade = %+v, %v", ignored, err)
			}
		})
	}
}
