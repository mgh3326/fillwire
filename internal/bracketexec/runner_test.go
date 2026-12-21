package bracketexec

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"slices"
	"testing"
	"time"

	"github.com/google/uuid"
	contracts "github.com/mgh3326/fillwire/execution_contracts"
	"github.com/mgh3326/fillwire/internal/bracketjournal"
	"github.com/mgh3326/fillwire/internal/kismockedge"
	"github.com/mgh3326/fillwire/internal/kisread"
)

type sendHarness struct {
	t                     *testing.T
	now                   time.Time
	decision              Decision
	listed                bool
	book                  kisread.Orderbook
	snapshot              bracketjournal.Snapshot
	posts                 []bracketjournal.Leg
	placeResult           kismockedge.BrokerResult
	cancelResult          kismockedge.CancelBrokerResult
	history               map[string]BrokerOrder
	reads                 int
	reserveErr, appendErr error
	onReserve             func()
}

type fakePlace func(context.Context) kismockedge.BrokerResult

func (f fakePlace) Send(ctx context.Context) kismockedge.BrokerResult { return f(ctx) }

type fakeCancel func(context.Context) kismockedge.CancelBrokerResult

func (f fakeCancel) SendCancel(ctx context.Context) kismockedge.CancelBrokerResult { return f(ctx) }

func newSendHarness(t *testing.T, autoStop *bool) *sendHarness {
	t.Helper()
	wire := wirePlan()
	wire.AutoStop = autoStop
	plan, err := ParsePlan(wire)
	if err != nil {
		t.Fatal(err)
	}
	sha, err := wire.SHA256()
	if err != nil {
		t.Fatal(err)
	}
	return &sendHarness{t: t, now: decisionNoon, decision: Decision{Plan: plan, Source: wire, SHA256: sha}, listed: true,
		book: kisread.Orderbook{Bid: 70900, Ask: 71000}, history: make(map[string]BrokerOrder),
		placeResult:  kismockedge.BrokerResult{Accepted: true, BrokerOrderID: "101"},
		cancelResult: kismockedge.CancelBrokerResult{State: kismockedge.CancelStateCancelled}}
}

func (h *sendHarness) runner() *Runner {
	return &Runner{Journal: h, Broker: h, Now: func() time.Time { return h.now }, Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
		sleep:   func(ctx context.Context, _ time.Duration) error { return ctx.Err() },
		Session: func(time.Time) Session { return Session{Open: at("09:00:00"), Close: at("15:30:00")} },
		Quote: func(_ context.Context, _ string, _ func() time.Time) (kisread.Orderbook, error) {
			h.book.At = h.now
			return h.book, nil
		},
		Plans: func(context.Context) (ApprovedList, error) {
			if !h.listed {
				return ApprovedList{}, nil
			}
			list := ApprovedList{Listed: map[bracketjournal.PlanKey]string{h.decision.Plan.Key: h.decision.SHA256}}
			if len(h.snapshot.Claims) == 0 {
				list.Decisions = []Decision{h.decision}
			}
			return list, nil
		},
		Orders: func(_ context.Context, q OrderQuery) ([]BrokerOrder, error) {
			h.reads++
			if row, ok := h.history[q.Number]; ok {
				return []BrokerOrder{row}, nil
			}
			return nil, nil
		}}
}

func (h *sendHarness) pass(r *Runner, elapsed time.Duration) {
	h.t.Helper()
	h.now = h.now.Add(elapsed)
	if err := r.Pass(h.t.Context()); err != nil {
		h.t.Fatal(err)
	}
}

func (h *sendHarness) post(ctx context.Context, leg bracketjournal.Leg) {
	h.t.Helper()
	if err := ctx.Err(); err != nil {
		h.t.Fatal(err)
	}
	c := h.snapshot.Claims[len(h.snapshot.Claims)-1]
	if c.Key.Leg != leg || len(c.Outcomes) != 0 {
		h.t.Fatalf("POST without an unanswered committed %s claim: %+v", leg, c)
	}
	h.posts = append(h.posts, leg)
}

func (h *sendHarness) Prepare(_ context.Context, c contracts.ExecutionCommandV1) (kismockedge.PreparedBroker, string) {
	return fakePlace(func(ctx context.Context) kismockedge.BrokerResult {
		var claim *bracketjournal.ClaimRecord
		for i := range h.snapshot.Claims {
			if h.snapshot.Claims[i].Key.ClientOrderID() == c.CommandID {
				claim = &h.snapshot.Claims[i]
			}
		}
		if claim == nil || c.AccountScope != contracts.AccountScopeKISMock || c.OrderType != "limit" {
			h.t.Fatalf("unsafe mock order: %+v", c)
		}
		h.post(ctx, claim.Key.Leg)
		return h.placeResult
	}), ""
}

func (h *sendHarness) PrepareCancel(_ context.Context, target kismockedge.CancelTarget) (kismockedge.PreparedCancelBroker, string) {
	return fakeCancel(func(ctx context.Context) kismockedge.CancelBrokerResult {
		h.post(ctx, cancelLeg)
		if target.BrokerOrderID == "" || h.snapshot.Claims[len(h.snapshot.Claims)-1].CancelTarget.String() != target.CommandID {
			h.t.Fatalf("cancel not bound to a journaled order: %+v", target)
		}
		return h.cancelResult
	}), ""
}

func (h *sendHarness) Load(context.Context) (bracketjournal.Snapshot, error) { return h.snapshot, nil }

func (h *sendHarness) Reserve(_ context.Context, key bracketjournal.ClaimKey, target uuid.UUID, sha string, _ time.Time, payload json.RawMessage) (bracketjournal.Claim, error) {
	for _, c := range h.snapshot.Claims {
		if c.Key == key {
			return bracketjournal.Claim{}, bracketjournal.ErrDuplicateClaim
		}
	}
	if h.reserveErr != nil {
		return bracketjournal.Claim{}, h.reserveErr
	}
	id := uuid.New()
	h.snapshot.Claims = append(h.snapshot.Claims, bracketjournal.ClaimRecord{ID: id, Key: key, Payload: payload, ClaimedAt: h.now, CancelTarget: target})
	if h.onReserve != nil {
		h.onReserve()
	}
	return bracketjournal.Claim{ID: id}, nil
}

func (h *sendHarness) AppendOutcome(_ context.Context, outcome bracketjournal.Outcome) error {
	if h.appendErr != nil {
		return h.appendErr
	}
	for i := range h.snapshot.Claims {
		c := &h.snapshot.Claims[i]
		if outcome.ClaimID == c.ID {
			c.Outcomes = append(c.Outcomes, outcome)
			return nil
		}
	}
	h.t.Fatal("outcome without claim")
	return nil
}

func (h *sendHarness) RecordStop(_ context.Context, stop bracketjournal.StopEvent) error {
	h.snapshot.Stops = append(h.snapshot.Stops, stop)
	return nil
}

func TestSendRequiresCommittedClaimAndNeverReplays(t *testing.T) {
	for _, tc := range []struct {
		name      string
		amend     func(*sendHarness)
		wantPosts int
	}{
		{"claim refused by the journal", func(h *sendHarness) { h.reserveErr = bracketjournal.ErrIneligibleClaim }, 0},
		{"claim commit unknown", func(h *sendHarness) { h.reserveErr = errors.New("commit response lost") }, 0},
		{"quote expires during claim", func(h *sendHarness) { h.onReserve = func() { h.now = h.now.Add(QuoteMaxAge + time.Second) } }, 0},
		{"POST response uncertain", func(h *sendHarness) { h.placeResult = kismockedge.BrokerResult{} }, 1},
		{"outcome write interrupted", func(h *sendHarness) { h.appendErr = errors.New("response could not be written") }, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newSendHarness(t, nil)
			tc.amend(h)
			err := h.runner().Pass(t.Context())
			wantErr := h.appendErr
			if h.reserveErr != nil && !errors.Is(h.reserveErr, bracketjournal.ErrIneligibleClaim) {
				wantErr = h.reserveErr
			}
			if !errors.Is(err, wantErr) {
				t.Fatalf("Pass = %v, want %v", err, wantErr)
			}
			restarted := h.runner()
			for range 3 {
				err := restarted.Pass(t.Context())
				if err != nil && !errors.Is(err, wantErr) {
					t.Fatal(err)
				}
			}
			if len(h.posts) != tc.wantPosts {
				t.Fatalf("posts %v, wanted %d", h.posts, tc.wantPosts)
			}
		})
	}
}

func TestTargetWaitsForTerminalReadback(t *testing.T) {
	h := newSendHarness(t, nil)
	r := h.runner()
	h.pass(r, 0)
	h.pass(r, time.Second) // empty history
	row := BrokerOrder{Number: "101", Day: day(h.now), Symbol: "005930", Side: "buy", Qty: 10, Price: 71000, Filled: 3, Average: "71000"}
	h.history["101"] = row
	h.pass(r, readEvery) // nonterminal partial
	if !slices.Equal(h.posts, []bracketjournal.Leg{entry}) {
		t.Fatalf("target sent before terminal entry: %v", h.posts)
	}
	row.CancelFlag, row.Canceled = true, 7
	h.history["101"] = row
	h.placeResult.BrokerOrderID = "102"
	h.pass(r, readEvery)
	if !slices.Equal(h.posts, []bracketjournal.Leg{entry, target}) {
		t.Fatalf("expected target after terminal fill: %v", h.posts)
	}
	var p claimPayload
	if err := json.Unmarshal(h.snapshot.Claims[1].Payload, &p); err != nil || p.Quantity != 3 {
		t.Fatalf("target quantity: %d, %v", p.Quantity, err)
	}
}

func TestStopFollowsApprovedPlanAndConfirmedCancel(t *testing.T) {
	for _, tc := range []struct {
		name    string
		enabled *bool
	}{
		{"missing defaults off", nil},
		{"false", new(false)},
		{"true persists through restart", new(true)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newSendHarness(t, tc.enabled)
			r := h.runner()
			h.pass(r, 0)
			h.history["101"] = BrokerOrder{Number: "101", Day: day(h.now), Symbol: "005930", Side: "buy", Qty: 10, Price: 71000, Filled: 10, Average: "71000"}
			h.placeResult.BrokerOrderID = "102"
			h.pass(r, time.Second)
			h.listed = false // exits keep the original plan after it leaves the list
			h.book.Bid, h.book.Ask = 69000, 69100
			h.history["102"] = BrokerOrder{Number: "102", Day: day(h.now), Symbol: "005930", Side: "sell", Qty: 10, Price: 75000}
			h.pass(r, time.Second)
			if tc.enabled == nil || !*tc.enabled {
				if !slices.Equal(h.posts, []bracketjournal.Leg{entry, target}) || len(h.snapshot.Stops) != 1 || h.snapshot.Stops[0].Kind != bracketjournal.StopManual {
					t.Fatalf("manual stop: posts %v events %+v", h.posts, h.snapshot.Stops)
				}
				return
			}
			if !slices.Equal(h.posts, []bracketjournal.Leg{entry, target, cancelLeg}) || len(h.snapshot.Stops) != 1 || h.snapshot.Stops[0].Kind != bracketjournal.StopLatched {
				t.Fatalf("automatic stop before confirmation: posts %v events %+v", h.posts, h.snapshot.Stops)
			}
			r = h.runner()
			reads := h.reads
			h.pass(r, time.Second)
			if h.reads != reads {
				t.Fatal("open cancel bypassed inquiry interval after restart")
			}
			h.pass(r, readEvery)
			h.pass(r, time.Second)
			if h.reads != reads+1 || len(h.posts) != 3 {
				t.Fatalf("unchanged cancel inquiry repeated or unlocked stop: reads=%d posts=%v", h.reads, h.posts)
			}
			row := h.history["102"]
			row.CancelFlag, row.Canceled = true, 10
			h.history["102"] = row
			h.book.Bid, h.book.Ask = 70000, 70100
			h.placeResult.BrokerOrderID = "103"
			h.pass(r, readEvery)
			if !slices.Equal(h.posts, []bracketjournal.Leg{entry, target, cancelLeg, stop}) {
				t.Fatalf("latched stop failed to resume after readback: %v", h.posts)
			}
			var p claimPayload
			if err := json.Unmarshal(h.snapshot.Claims[3].Payload, &p); err != nil || p.Quantity != 10 || p.Price != 69000 {
				t.Fatalf("latched stop order %+v: %v", p, err)
			}
		})
	}
}

func TestThrottledCancelRetriesOnlyAfterBoundReadback(t *testing.T) {
	h := newSendHarness(t, new(true))
	r := h.runner()
	h.pass(r, 0)
	h.history["101"] = BrokerOrder{Number: "101", Day: day(h.now), Symbol: "005930", Side: "buy", Qty: 10, Price: 71000, Filled: 10, Average: "71000"}
	h.placeResult.BrokerOrderID = "102"
	h.pass(r, time.Second)
	h.book.Bid, h.book.Ask = 69000, 69100
	h.cancelResult = kismockedge.CancelBrokerResult{State: kismockedge.CancelStateRejectedThrottled,
		Rejection: &contracts.BrokerRejectionV1{HTTPStatus: 500, RtCd: "1", MsgCd: "EGW00201"}}
	h.pass(r, time.Second)
	got := h.snapshot.Claims[2].Outcomes[0].Kind
	if got != rejected {
		t.Fatalf("throttled cancel outcome=%s, want rejected", got)
	}
	h.pass(r, readEvery)
	if len(h.posts) != 3 {
		t.Fatalf("retried without an exact row: %v", h.posts)
	}
	h.history["102"] = BrokerOrder{Number: "102", Day: day(h.now), Symbol: "005930", Side: "sell", Qty: 10, Price: 75000}
	h.cancelResult = kismockedge.CancelBrokerResult{State: kismockedge.CancelStateCancelled}
	h.pass(r, readEvery)
	if !slices.Equal(h.posts, []bracketjournal.Leg{entry, target, cancelLeg, cancelLeg}) {
		t.Fatalf("bound read did not unlock one retry: %v", h.posts)
	}
}

func TestReadbackCooldownSurvivesRestartAfterEmptyInquiry(t *testing.T) {
	h := newSendHarness(t, nil)
	r := h.runner()
	h.pass(r, 0)
	h.pass(r, readEvery) // No row was returned or appended.
	reads := h.reads
	r = h.runner()
	h.pass(r, time.Second)
	if h.reads != reads {
		t.Fatalf("restarted before cooldown: reads=%d want=%d", h.reads, reads)
	}
	h.pass(r, readEvery)
	if h.reads != reads+1 {
		t.Fatalf("did not resume inquiry: reads=%d want=%d", h.reads, reads+1)
	}
}

func TestReconcileExactMockOrderResumesTargetWithoutReplayingEntry(t *testing.T) {
	for _, tc := range []struct {
		name    string
		change  func(*sendHarness, *BrokerOrder)
		wantErr bool
	}{
		{"exact fill", func(*sendHarness, *BrokerOrder) {}, false},
		{"empty history", func(_ *sendHarness, row *BrokerOrder) { row.Number = "999" }, true},
		{"different price", func(_ *sendHarness, row *BrokerOrder) { row.Price++ }, true},
		{"different symbol", func(_ *sendHarness, row *BrokerOrder) { row.Symbol = "000000" }, true},
		{"older matching order", func(_ *sendHarness, row *BrokerOrder) { row.Clock = "115900" }, true},
		{"later manual order", func(h *sendHarness, row *BrokerOrder) { h.now = h.now.Add(time.Minute); row.Clock = "120059" }, true},
		{"cancel child", func(_ *sendHarness, row *BrokerOrder) { row.Original = "42" }, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newSendHarness(t, nil)
			h.placeResult = kismockedge.BrokerResult{}
			h.pass(h.runner(), 0)
			claim := h.snapshot.Claims[0]
			row := BrokerOrder{Number: "0000000101", Day: day(h.now), Clock: "120000", Symbol: "005930", Side: "buy",
				Qty: 10, Price: 71000, Filled: 10, Average: "71000"}
			tc.change(h, &row)
			h.history["0000000101"] = row
			recovery := h.runner()
			recovery.Broker = nil // reconciliation cannot prepare either POST
			err := recovery.Reconcile(t.Context(), claim.ID, "101")
			if (err != nil) != tc.wantErr {
				t.Fatalf("reconcile error=%v, want error=%t", err, tc.wantErr)
			}
			if !slices.Equal(h.posts, []bracketjournal.Leg{entry}) {
				t.Fatalf("reconciliation placed orders: %v", h.posts)
			}
			if tc.wantErr {
				if len(h.snapshot.Claims[0].Outcomes) != 1 {
					t.Fatal("mismatch appended evidence")
				}
				return
			}
			got := h.snapshot.Claims[0].Outcomes[1]
			if got.Kind != filled || got.BrokerOrderID == nil || *got.BrokerOrderID != row.Number ||
				got.FilledQty == nil || *got.FilledQty != "10" {
				t.Fatalf("readback evidence = %+v", got)
			}
			if err := recovery.Reconcile(t.Context(), claim.ID, "101"); err == nil {
				t.Fatal("reused a bound claim")
			}
			h.placeResult = kismockedge.BrokerResult{Accepted: true, BrokerOrderID: "102"}
			h.pass(h.runner(), time.Second)
			if !slices.Equal(h.posts, []bracketjournal.Leg{entry, target}) {
				t.Fatalf("expected one entry and one target: %v", h.posts)
			}
		})
	}
}
