package usmovers

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/mgh3326/fillwire/internal/krmovers"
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
	if source.IntervalAfterPoll() != 5*time.Minute {
		t.Fatalf("closed interval = %s, want 5m", source.IntervalAfterPoll())
	}
}

func TestPollUsesRegularCadenceForXNYSSession(t *testing.T) {
	calendar, err := marketminute.LoadCalendar([]byte(`{"us_closed":[],"us_early_close":{}}`))
	if err != nil {
		t.Fatal(err)
	}
	source := &Source{Calendar: calendar, RegularInterval: 90 * time.Second, Now: func() time.Time { return time.Date(2026, 12, 21, 15, 0, 0, 0, time.UTC) }}
	if _, _, err := source.Poll(context.Background(), json.RawMessage(`{}`)); err == nil {
		t.Fatal("in-session source without writer should fail closed")
	}
	if source.IntervalAfterPoll() != 90*time.Second {
		t.Fatalf("regular interval = %s", source.IntervalAfterPoll())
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
	for _, tc := range []struct {
		price  string
		volume int64
		want   string
	}{{"0.00000000125", 3, "0.00000000375"}, {"12", 50, "600"}, {"100", 3, "300"}, {"0", 5, "0"}, {"1e-2", 3, "0.03"}} {
		got := multiply(tc.price, tc.volume)
		if got == nil || *got != tc.want {
			t.Errorf("multiply(%q,%d) = %v, want %s", tc.price, tc.volume, got, tc.want)
		}
	}
}

func TestRunIDMatchesAT6510NamespaceAndUTCISOInput(t *testing.T) {
	at := time.Date(2026, 12, 21, 15, 0, 0, 0, time.UTC)
	if got := RunIDFor(at).String(); got != "6d696dfb-b17b-5fce-bf17-0f728974f3ff" {
		t.Fatalf("run id = %s", got)
	}
}

type fakeSurfaceWriter struct {
	surfaces []krmovers.SurfaceReport
	fail     map[string]error
}

func (f *fakeSurfaceWriter) WriteSurface(_ context.Context, _ uuid.UUID, _ time.Time, _ string, surface krmovers.SurfaceReport) (int, bool, error) {
	f.surfaces = append(f.surfaces, surface)
	if err := f.fail[surface.Surface]; err != nil {
		return 0, false, err
	}
	return len(surface.Rows), false, nil
}

func TestPersistKeepsRowsAndFirstReceiptTimestamp(t *testing.T) {
	received := time.Date(2026, 12, 21, 14, 30, 3, 0, time.UTC)
	writer := &fakeSurfaceWriter{fail: map[string]error{}}
	source := &Source{Store: writer}
	report := summary{Surfaces: map[string]outcome{"us:alpaca_screener:us_regular:up": {Status: "ok", ReceivedAt: received, Rows: []row{{Symbol: "ABC", Rank: 1, Price: ptr("12"), Volume: ptrInt(5), TradeValue: ptr("60"), Basis: "price_times_volume"}}}}}
	if err := source.persist(context.Background(), received, "2026-12-21", report); err != nil {
		t.Fatal(err)
	}
	if len(writer.surfaces) != 1 || len(writer.surfaces[0].Rows) != 1 {
		t.Fatalf("stored surfaces=%+v", writer.surfaces)
	}
	got := writer.surfaces[0].Rows[0]
	if got.FirstReceivedAt == nil || !got.FirstReceivedAt.Equal(received) || got.RawPayload["trade_value_basis"] != "price_times_volume" {
		t.Fatalf("stored row=%+v", got)
	}
}

func TestPersistAttemptsEverySurfaceAfterWriteFailure(t *testing.T) {
	writeErr := errors.New("write failed")
	writer := &fakeSurfaceWriter{fail: map[string]error{"us:alpaca_screener:us_regular:down": writeErr}}
	source := &Source{Store: writer}
	report := summary{Surfaces: map[string]outcome{"us:alpaca_screener:us_regular:up": {Status: "empty"}, "us:alpaca_screener:us_regular:down": {Status: "error", Reason: "bad_response"}, "us:benzinga_market_movers:us_regular:up": {Status: "empty"}}}
	if err := source.persist(context.Background(), time.Now(), "2026-12-21", report); err == nil {
		t.Fatal("expected aggregate write error")
	}
	if len(writer.surfaces) != 3 {
		t.Fatalf("attempted %d surfaces, want all 3", len(writer.surfaces))
	}
}

func TestAlpacaUnparseableFieldsGetReasons(t *testing.T) {
	got := parseAlpaca(map[string]any{"gainers": []any{map[string]any{"symbol": "ABC", "price": "N/A", "change": "1", "percent_change": "2"}}}, "up")
	if got.Status != "ok" || len(got.Rows) != 1 || got.Rows[0].Price != nil || got.Rows[0].Reasons["price"] != "unavailable" {
		t.Fatalf("Alpaca field reason=%+v", got)
	}
}

func ptr(v string) *string  { return &v }
func ptrInt(v int64) *int64 { return &v }
