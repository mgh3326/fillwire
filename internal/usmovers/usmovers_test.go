package usmovers

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/mgh3326/fillwire/internal/marketminute"
)

func TestAlpacaCredentialsUseDataPairBeforePaperPair(t *testing.T) {
	t.Setenv("ALPACA_DATA_API_KEY_ID", "data-key")
	t.Setenv("ALPACA_DATA_API_SECRET_KEY", "data-secret")
	t.Setenv("ALPACA_PAPER_API_KEY", "paper-key")
	t.Setenv("ALPACA_PAPER_API_SECRET", "paper-secret")
	got, ok := AlpacaCredentialsFromEnv()
	if !ok || got.Key != "data-key" || got.Secret != "data-secret" {
		t.Fatalf("credential pair selection = %t, data precedence not applied", ok)
	}
	t.Setenv("ALPACA_DATA_API_SECRET_KEY", "")
	got, ok = AlpacaCredentialsFromEnv()
	if ok || got.Key != "" || got.Secret != "" {
		t.Fatal("a partial data pair must not fall through to the paper pair")
	}
}

func TestPollOutsideSessionMakesNoProviderOrDatabaseCall(t *testing.T) {
	calendar, err := marketminute.LoadCalendar([]byte(`{"us_closed":[],"us_early_close":{}}`))
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"ALPACA_DATA_API_KEY_ID", "ALPACA_DATA_API_SECRET_KEY", "ALPACA_PAPER_API_KEY", "ALPACA_PAPER_API_SECRET", "BENZINGA_API_KEY"} {
		t.Setenv(name, "")
	}
	source := &Source{Calendar: calendar, Now: func() time.Time { return time.Date(2026, 12, 22, 3, 0, 0, 0, time.UTC) }}
	_, raw, err := source.Poll(context.Background(), json.RawMessage(`{}`))
	if err != nil {
		t.Fatalf("closed-session poll: %v", err)
	}
	got, ok := raw.(summary)
	if !ok || len(got.Surfaces) != 0 {
		t.Fatalf("closed-session report = %#v", raw)
	}
}

func TestParsersRetainSurfaceStatusesAndExactDollarBasis(t *testing.T) {
	up := parseAlpaca(map[string]any{"gainers": []any{map[string]any{"symbol": "BRK.B", "price": "12.25", "change": "1.25", "percent_change": "11.11"}}, "losers": []any{}}, "up")
	if up.Status != "ok" || len(up.Rows) != 1 || up.Rows[0].Symbol != "BRK.B" || up.Rows[0].Reasons["volume"] != "not_in_payload" {
		t.Fatalf("Alpaca parse = %+v", up)
	}
	empty := parseAlpaca(map[string]any{"gainers": []any{}, "losers": []any{}}, "down")
	if empty.Status != "empty" || empty.Reason != "no_rows" {
		t.Fatalf("empty side = %+v", empty)
	}
	benzinga := parseBenzinga(map[string]any{"result": map[string]any{"gainers": []any{map[string]any{"ticker": "ABC", "price": "12.25", "volume": "4"}}, "losers": []any{}}}, "up")
	if benzinga.Status != "ok" || benzinga.Rows[0].TradeValue == nil || *benzinga.Rows[0].TradeValue != "49" || benzinga.Rows[0].Basis != "price_times_volume" {
		t.Fatalf("Benzinga dollar value = %+v", benzinga)
	}
}

func TestPriceTimesVolumeKeepsProviderDecimalPrecision(t *testing.T) {
	got := multiply("0.00000000125", 3)
	if got == nil || *got != "0.00000000375" {
		t.Fatalf("multiply = %v", got)
	}
}
