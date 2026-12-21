package bracketjournal

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgconn"
)

var testPlan = PlanKey{ID: uuid.MustParse("6f8656e0-9960-4541-a719-d3696f5994bf"), Version: 1}

var testDeadline = time.Date(2026, 12, 21, 6, 0, 0, 0, time.UTC)

type execFunc func(context.Context, string, ...any) (pgconn.CommandTag, error)

func (f execFunc) Exec(ctx context.Context, query string, args ...any) (pgconn.CommandTag, error) {
	return f(ctx, query, args...)
}

func TestInsertClaimDuplicateReturnsNoClaim(t *testing.T) {
	key := ClaimKey{Plan: testPlan, Leg: Entry, Sequence: 0}
	attempts := 0
	store := NewStore(execFunc(func(_ context.Context, query string, args ...any) (pgconn.CommandTag, error) {
		if !strings.Contains(query, "ON CONFLICT DO NOTHING") ||
			args[1] != testPlan.ID || args[2] != testPlan.Version || args[3] != string(Entry) ||
			args[4] != key.Sequence || args[5] != key.ClientOrderID() {
			t.Fatal("claim insert did not use the deterministic key and uniqueness constraint")
		}
		attempts++
		if attempts == 2 {
			return pgconn.NewCommandTag("INSERT 0 0"), nil
		}
		return pgconn.NewCommandTag("INSERT 0 1"), nil
	}))
	payload := json.RawMessage(`{"fixture":true}`)
	claim, err := store.InsertClaim(t.Context(), key, payload)
	if err != nil || claim.ID == uuid.Nil || claim.ClientOrderID != key.ClientOrderID() {
		t.Fatalf("insert: %+v, %v", claim, err)
	}
	claim, err = store.InsertClaim(t.Context(), key, payload)
	if !errors.Is(err, ErrDuplicateClaim) || claim != (Claim{}) {
		t.Fatalf("duplicate insert: %+v, %v", claim, err)
	}
}

func TestClientOrderIDIncludesEveryKeyField(t *testing.T) {
	key := ClaimKey{Plan: testPlan, Leg: Entry, Sequence: 0}
	newPlan := PlanKey{ID: uuid.MustParse("6f8656e0-9960-4541-a719-d3696f5994be"), Version: 1}
	newVersion := PlanKey{ID: testPlan.ID, Version: 2}
	seen := map[string]bool{key.ClientOrderID(): true}
	for _, variant := range []ClaimKey{
		{Plan: newPlan, Leg: Entry, Sequence: 0},
		{Plan: newVersion, Leg: Entry, Sequence: 0},
		{Plan: testPlan, Leg: Target, Sequence: 0},
		{Plan: testPlan, Leg: Entry, Sequence: 1},
	} {
		id := variant.ClientOrderID()
		if len(id) != 64 || seen[id] {
			t.Fatal("unexpected client order ID")
		}
		seen[id] = true
	}
}
