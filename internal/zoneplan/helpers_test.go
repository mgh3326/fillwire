package zoneplan

import (
	"math/big"
	"testing"
	"time"

	"github.com/mgh3326/fillwire/internal/binancespotdemo"
)

// base is the zone's confirmed_at in the fixtures.
var base = time.Date(2027, 3, 1, 12, 0, 0, 0, time.UTC)

func dec(s string) binancespotdemo.Decimal {
	value, err := binancespotdemo.ParseDecimal(s)
	if err != nil {
		panic(err)
	}
	return value
}

func rat(s string) *big.Rat {
	value, ok := new(big.Rat).SetString(s)
	if !ok {
		panic(s)
	}
	return value
}

func testZone(top, mid, bottom, stop string) Zone {
	return Zone{Symbol: "SOLUSDT", FormedOpen: base.Add(-time.Hour), ConfirmedAt: base,
		ExpiresAt: base.Add(48 * time.Hour), Top: dec(top), Mid: dec(mid), Bottom: dec(bottom), Stop: dec(stop)}
}

func solFilters() binancespotdemo.Filters {
	return binancespotdemo.Filters{Symbol: "SOLUSDT", Status: "TRADING",
		MinPrice: dec("0.01"), MaxPrice: dec("100000"), TickSize: dec("0.01"),
		MinQuantity: dec("0.001"), MaxQuantity: dec("90000"), StepSize: dec("0.001"),
		MinNotional: dec("5"), MaxNotional: dec("9000000")}
}

func quoteAt(bid, ask string, at time.Time) Quote {
	return Quote{Bid: dec(bid), Ask: dec(ask), ReceivedAt: at}
}

func wantDecimal(t *testing.T, name string, got binancespotdemo.Decimal, want string) {
	t.Helper()
	if got != dec(want) {
		t.Errorf("%s = %s, want %s", name, got, want)
	}
}
