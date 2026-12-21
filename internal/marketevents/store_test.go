package marketevents

import (
	"context"
	"encoding/json"
	"regexp"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/mgh3326/fillwire/internal/krdisclosure"
)

// dartReplayTx models one stored DART row. It decodes JSONB the way pgx does
// for each scan target and applies only the two payload writes PostgreSQL
// would apply; TestPostgresDailyMarketEventWriterACL runs the real SQL in CI.
type dartReplayTx struct {
	pgx.Tx
	t      *testing.T
	stored []byte
}

type dartReplayRows struct {
	pgx.Rows
	stored []byte
	read   bool
}

func (r *dartReplayRows) Next() bool {
	available := !r.read
	r.read = true
	return available
}

func (r *dartReplayRows) Scan(args ...any) error {
	*args[0].(*int64) = 1
	var payload map[string]any
	if err := json.Unmarshal(r.stored, &payload); err != nil {
		return err
	}
	switch target := args[1].(type) {
	case *map[string]any:
		*target = payload
	case **string:
		if value, ok := payload["rcept_dt"].(string); ok {
			*target = &value
		}
	}
	return nil
}

func (r *dartReplayRows) Close()     {}
func (r *dartReplayRows) Err() error { return nil }

func (tx *dartReplayTx) Query(context.Context, string, ...any) (pgx.Rows, error) {
	return &dartReplayRows{stored: tx.stored}, nil
}

var storedReceipt = regexp.MustCompile(`"rcept_dt": "[^"]*"`)

func (tx *dartReplayTx) Exec(_ context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
	if !strings.HasPrefix(sql, "UPDATE public.market_events") {
		return pgconn.NewCommandTag("SELECT 1"), nil
	}
	const keep = `raw_payload_json=CASE WHEN NOT $8 THEN $17::jsonb WHEN $18::text IS NULL THEN raw_payload_json
 ELSE jsonb_set(coalesce(raw_payload_json,'{}'::jsonb),'{rcept_dt}',to_jsonb($18::text)) END`
	whole := strings.Contains(sql, "raw_payload_json=$17,")
	if !whole && !strings.Contains(sql, keep) {
		tx.t.Fatalf("unknown payload write: %s", sql)
	}
	if whole || !args[7].(bool) {
		var err error
		if tx.stored, err = json.Marshal(args[16]); err != nil {
			tx.t.Fatal(err)
		}
	} else if patch := args[17].(*string); patch != nil {
		tx.stored = storedReceipt.ReplaceAll(tx.stored, []byte(`"rcept_dt": "`+*patch+`"`))
	}
	return pgconn.NewCommandTag("UPDATE 1"), nil
}

func TestDARTPreservedDetailKeepsStoredPayload(t *testing.T) {
	const dateOnly = `{"rcept_dt": "20261124", "exact": 9007199254740993, "dart_reset_floor_basis": "stored"}`
	const timed = `{"rcept_dt": "2026-11-24 09:15:00", "exact": 9007199254740993, "dart_reset_floor_basis": "stored"}`
	for _, test := range []struct{ name, stored, incoming, want string }{
		{"new receipt time", dateOnly, "2026-11-24 09:15:00", timed},
		{"no receipt time", dateOnly, "20261124", dateOnly},
		{"stored time, none incoming", timed, "20261124", timed},
	} {
		t.Run(test.name, func(t *testing.T) {
			tx := &dartReplayTx{t: t, stored: []byte(test.stored)}
			event := krdisclosure.Event{SourceEventID: "20261124000001", EventDate: "2026-11-24",
				RawPayload: map[string]any{"rcept_dt": test.incoming, "other": "incoming"}}
			if _, err := upsertDART(context.Background(), tx, Filing{Event: event, PreserveDetail: true}); err != nil {
				t.Fatal(err)
			}
			if string(tx.stored) != test.want {
				t.Fatalf("stored payload = %s, want %s", tx.stored, test.want)
			}
		})
	}
}

func TestDARTFullDetailKeepsStoredReceiptTime(t *testing.T) {
	tx := &dartReplayTx{t: t, stored: []byte(`{"rcept_dt": "2026-11-24 09:15:00"}`)}
	incoming := map[string]any{"rcept_dt": "20261124", "other": "incoming"}
	event := krdisclosure.Event{SourceEventID: "20261124000001", EventDate: "2026-11-24", RawPayload: incoming}
	if _, err := upsertDART(context.Background(), tx, Filing{Event: event}); err != nil {
		t.Fatal(err)
	}
	if want := `{"other":"incoming","rcept_dt":"2026-11-24 09:15:00"}`; string(tx.stored) != want || incoming["rcept_dt"] != "20261124" {
		t.Fatalf("stored payload = %s, incoming = %v", tx.stored, incoming)
	}
}
