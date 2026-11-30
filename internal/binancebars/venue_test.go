package binancebars

import (
	"strings"
	"testing"
)

func TestVenuesNeverShareHostsProductsOrSources(t *testing.T) {
	seen := map[string]Venue{}
	for _, v := range Venues {
		s := v.spec()
		for _, value := range []string{s.product, s.wsHost, s.restHost, s.wsSource, s.restSource} {
			if other, dup := seen[value]; dup {
				t.Fatalf("%q is used by %s and %s", value, other, v)
			}
			seen[value] = v
		}
	}
	if Spot.WSSource() != "binance_sdk_ws" || Spot.Product() != "spot" || USDM.Product() != "usdm_futures" {
		t.Fatal("spot must keep the Python ingester's source and product labels")
	}
}

func TestStreamURLStaysOnItsVenue(t *testing.T) {
	for _, v := range Venues {
		url := v.StreamURL([]string{"BTCUSDT", "ETHUSDT"})
		if err := v.ValidateStreamURL(url); err != nil {
			t.Fatalf("%s own URL refused: %v", v, err)
		}
		if !strings.HasSuffix(url, "?streams=btcusdt@kline_1m/ethusdt@kline_1m") {
			t.Fatalf("%s URL %s", v, url)
		}
	}
	for _, tc := range []struct {
		venue Venue
		url   string
	}{
		{Spot, USDM.StreamURL([]string{"BTCUSDT"})},
		{USDM, Spot.StreamURL([]string{"BTCUSDT"})},
		// The legacy USD-M path connects but carries no klines any more.
		{USDM, "wss://fstream.binance.com/stream?streams=btcusdt@kline_1m"},
		{Spot, "ws://stream.binance.com:9443/stream"},
		{Spot, "wss://stream.binance.com:443/stream"},
		{Spot, "wss://stream.binance.com.evil.example:9443/stream"},
		{Spot, "wss://user@stream.binance.com:9443/stream"},
		{Spot, "wss://demo-stream.binance.com:9443/stream"},
	} {
		if err := tc.venue.ValidateStreamURL(tc.url); err == nil {
			t.Errorf("%s accepted %s", tc.venue, tc.url)
		}
	}
}

func TestRESTBaseStaysOnItsVenue(t *testing.T) {
	for _, v := range Venues {
		if err := v.ValidateRESTBase(v.RESTBase(), false); err != nil {
			t.Fatalf("%s own base refused: %v", v, err)
		}
	}
	for _, tc := range []struct {
		venue Venue
		base  string
	}{
		{Spot, USDM.RESTBase()},
		{USDM, Spot.RESTBase()},
		{Spot, "http://api.binance.com"},
		{Spot, "https://api.binance.com/api"},
		{Spot, "http://127.0.0.1:8080"}, // loopback only when allowed
		{USDM, "https://testnet.binancefuture.com"},
	} {
		if err := tc.venue.ValidateRESTBase(tc.base, false); err == nil {
			t.Errorf("%s accepted %s", tc.venue, tc.base)
		}
	}
	if err := Spot.ValidateRESTBase("http://127.0.0.1:8080", true); err != nil {
		t.Fatal(err)
	}
}

func TestValidSymbol(t *testing.T) {
	for s, want := range map[string]bool{"BTCUSDT": true, "1000PEPEUSDT": true, "btcusdt": false, "BTCBUSD": false, "USDT": false, "BTC-USDT": false} {
		if ValidSymbol(s) != want {
			t.Errorf("ValidSymbol(%q) != %v", s, want)
		}
	}
}
