package stratruncmd

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/mgh3326/fillwire/internal/bookfeed"
	"github.com/mgh3326/fillwire/internal/exec/e1"
)

const (
	testTargetIntentID = "aaaaaaaa-abcd-4321-aaaa-123456789abc"
	testStopIntentID   = "bbbbbbbb-abcd-4321-aaaa-123456789abc"
)

var reduceStart = time.Date(2026, 12, 3, 1, 0, 0, 0, time.UTC) // Thursday 10:00 KST

// fakeReduceAT answers the AT issue and child routes for the reduce test plan.
type fakeReduceAT struct {
	t               *testing.T
	journal         string
	mu              sync.Mutex
	issueHTTP       int
	onIssue         func()            // runs once, while that request is unanswered
	entries         map[string]string // leg -> intent entry
	childHTTP       int
	childAnswer     string
	issues          []string
	children        []string
	endpoint, token string
}

func issuedEntry(leg, status, id string, quantity, limit int64, orderPrice string) string {
	return fmt.Sprintf(`{"leg":%q,"status":%q,"intent_id":%q,"journal_key":"lps:%s","expires_at":"2026-12-03T06:30:00Z","max_quantity":%d,"limit_price_krw":%d,"order_price":%s}`,
		leg, status, id, id, quantity, limit, orderPrice)
}

func refusedEntry(leg, reason string) string {
	return fmt.Sprintf(`{"leg":%q,"status":"refused","reason":%q,"detail":{"intents":[]}}`, leg, reason)
}

func newFakeReduceAT(t *testing.T) *fakeReduceAT {
	t.Helper()
	f := &fakeReduceAT{t: t, journal: t.TempDir(), entries: map[string]string{}, childAnswer: `{"status":"accepted"}`, token: "gateway-token"}
	srv := httptest.NewServer(http.HandlerFunc(f.serve))
	t.Cleanup(srv.Close)
	f.endpoint = srv.URL + levelChildrenPath
	return f
}

func (f *fakeReduceAT) serve(w http.ResponseWriter, req *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	body, _ := io.ReadAll(req.Body)
	switch req.URL.Path {
	case "/execution-intents/level-plans/4/versions/2/intents":
		if req.Header.Get(e1.ConfirmHeader) != "lp:4:2" || req.Header.Get(e1.DefaultTokenHeader) != f.token {
			f.t.Error("wrong issue headers")
		}
		f.issues = append(f.issues, string(body))
		var in levelIssueBody
		if json.Unmarshal(body, &in) != nil || len(in.Legs) != 1 {
			f.t.Errorf("issue request names no single leg: %s", body)
			w.WriteHeader(http.StatusUnprocessableEntity)
			return
		}
		// The answer is the one set when the request arrived.
		status, entry := f.issueHTTP, f.entries[in.Legs[0].Leg]
		if hook := f.onIssue; hook != nil {
			f.onIssue = nil
			f.mu.Unlock()
			hook()
			f.mu.Lock()
		}
		if status != 0 {
			w.WriteHeader(status)
			return
		}
		fmt.Fprintf(w, `{"plan_id":4,"plan_version":2,"market":"kr","symbol":"005930","side":"reduce","intents":[%s]}`, entry)
	case levelChildrenPath:
		key := req.Header.Get(e1.ConfirmHeader)
		if _, err := os.Stat(filepath.Join(f.journal, key)); err != nil {
			f.t.Errorf("child %s POSTed before its journal marker: %v", key, err)
		}
		f.children = append(f.children, string(body))
		if f.childHTTP != 0 {
			w.WriteHeader(f.childHTTP)
			return
		}
		fmt.Fprint(w, f.childAnswer)
	default:
		f.t.Errorf("unexpected route %s", req.URL.Path)
		w.WriteHeader(http.StatusNotFound)
	}
}

func (f *fakeReduceAT) set(change func()) {
	f.mu.Lock()
	defer f.mu.Unlock()
	change()
}

func (f *fakeReduceAT) calls() (issues, children []string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.issues), slices.Clone(f.children)
}

type reduceHarness struct {
	t      *testing.T
	at     *fakeReduceAT
	plan   v3LevelPlan
	now    time.Time
	log    bytes.Buffer
	runner *levelPlanRunner
}

func newReduceHarness(t *testing.T) *reduceHarness {
	t.Helper()
	h := &reduceHarness{t: t, at: newFakeReduceAT(t), plan: levelV3TestPlan(t, "reduce"), now: reduceStart}
	h.restart()
	return h
}

// restart replaces the runner, keeping the journal directory and the fake AT.
func (h *reduceHarness) restart() {
	h.t.Helper()
	client, err := newLevelPlanAT(h.at.endpoint, h.at.token)
	if err != nil {
		h.t.Fatal(err)
	}
	h.t.Cleanup(client.http.CloseIdleConnections)
	h.runner = &levelPlanRunner{at: client, journal: h.at.journal, maxAge: 3 * time.Second, warn: io.Discard,
		log: json.NewEncoder(&h.log), superseded: make(map[string]int64), now: func() time.Time { return h.now }}
}

// kisBook is one book entry as the KIS bookfeed producer writes it.
func kisBook(at time.Time, bid, bidQty int64) map[string]any {
	s := bookfeed.Snapshot{Symbol: "005930", Exchange: at, Received: at, Source: "ws"}
	for i := range int64(5) {
		s.Bids[i].Price, s.Bids[i].Qty = bid-100*i, 20
		s.Asks[i].Price, s.Asks[i].Qty = bid+100+100*i, 20
	}
	s.Bids[0].Qty = bidQty
	return s.Values()
}

func (h *reduceHarness) handle(event feedEvent) {
	h.t.Helper()
	if err := h.runner.handle(context.Background(), h.plan, event); err != nil {
		h.t.Fatal(err)
	}
}

// quote advances the clock by step and delivers a book observed at that instant.
func (h *reduceHarness) quote(step time.Duration, bid, bidQty int64) {
	h.t.Helper()
	h.now = h.now.Add(step)
	event, err := decodeKISBook(kisBook(h.now, bid, bidQty))
	if err != nil {
		h.t.Fatal(err)
	}
	h.handle(event)
}

func (h *reduceHarness) records() []string {
	h.t.Helper()
	var out []string
	for _, line := range strings.Split(strings.TrimSpace(h.log.String()), "\n") {
		if line == "" {
			continue
		}
		var rec levelPlanRecord
		if err := json.Unmarshal([]byte(line), &rec); err != nil {
			h.t.Fatal(err)
		}
		out = append(out, strings.Join([]string{rec.Leg, rec.Outcome, rec.Reason}, ":"))
	}
	return out
}

func (h *reduceHarness) want(issues, children int, records ...string) {
	h.t.Helper()
	gotIssues, gotChildren := h.at.calls()
	if len(gotIssues) != issues || len(gotChildren) != children || !slices.Equal(h.records(), records) {
		h.t.Fatalf("issues %d children %d records %q; want %d, %d, %q",
			len(gotIssues), len(gotChildren), h.records(), issues, children, records)
	}
}

func childBody(id string, quantity, price int64) string {
	return fmt.Sprintf(`{"action":"submit","intent_id":%q,"idempotency_key":"lps:%s","quantity":%d,"limit_price_krw":%d}`, id, id, quantity, price)
}

func TestLevelPlanReduceTargetIssuesOnceAcrossDuplicatesAndReplay(t *testing.T) {
	h := newReduceHarness(t)
	h.at.entries["target"] = issuedEntry("target", "issued", testTargetIntentID, 2, 72000, "72000")
	mini := miniredis.RunT(t)
	const stream = "book:kis:005930"
	add := func(id string, at time.Time, bid, qty int64) {
		t.Helper()
		var fields []string
		for key, value := range kisBook(at, bid, qty) {
			fields = append(fields, key, value.(string))
		}
		if _, err := mini.XAdd(stream, id, fields); err != nil {
			t.Fatal(err)
		}
	}
	add("2-0", reduceStart, 70500, 20)                    // between stop and target
	add("3-0", reduceStart.Add(time.Second), 72100, 1)    // target without depth
	add("4-0", reduceStart.Add(2*time.Second), 72100, 5)  // fires
	add("5-0", reduceStart.Add(2*time.Second), 72100, 5)  // duplicate
	add("6-0", reduceStart.Add(4*time.Second), 72200, 20) // still above target
	// replay consumes the stream from the first entry, as a reconnect that
	// redelivers does. The runner's clock follows each entry's receive time.
	replay := func() {
		t.Helper()
		var cursors sync.Map
		cursors.Store(stream, "1-0")
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		done := errors.New("replayed")
		err := readRedisStreamsFrom(ctx, "redis://"+mini.Addr(), []string{stream}, &cursors, func(event feedEvent) error {
			h.now = event.bookReceived
			h.handle(event)
			if event.redisID == "6-0" {
				return done
			}
			return nil
		})
		if !errors.Is(err, done) {
			t.Fatal(err)
		}
	}
	replay()
	h.want(1, 1)
	issues, children := h.at.calls()
	// Position and sellable are absent, so AT proves them itself.
	const wantIssue = `{"delivery":"trigger","legs":[{"leg":"target","quote":{"session":"krx_regular","venue":"KRX","observed_at":"2026-12-03T01:00:02Z","best_bid":"72100","bid_depth":5}}]}`
	if issues[0] != wantIssue || children[0] != childBody(testTargetIntentID, 2, 72000) {
		t.Fatalf("issue %s\nchild %s", issues[0], children[0])
	}
	replay()
	h.want(1, 1)
	// A restarted runner gets the stored intent back and finds its key consumed.
	h.at.set(func() {
		h.at.entries["target"] = issuedEntry("target", "existing", testTargetIntentID, 2, 72000, "null")
	})
	h.restart()
	replay()
	h.want(2, 1)
}

func TestLevelPlanReducePartialFillThenStop(t *testing.T) {
	h := newReduceHarness(t)
	h.at.entries["target"] = issuedEntry("target", "issued", testTargetIntentID, 2, 72000, "72000")
	h.quote(0, 72100, 20)
	h.want(1, 1)
	// One share fills. The bid then falls through the stop while the target works.
	h.at.set(func() { h.at.entries["stop"] = refusedEntry("stop", "prior_order_working") })
	h.quote(time.Second, 69400, 20)
	h.quote(100*time.Millisecond, 69400, 20) // inside the retry spacing
	h.want(2, 1, "stop:e1_refused:prior_order_working")
	h.quote(time.Second, 69300, 20)
	h.want(3, 1, "stop:e1_refused:prior_order_working")
	h.at.set(func() { h.at.entries["stop"] = refusedEntry("stop", "prior_intent_unsettled") })
	h.quote(time.Second, 69300, 20)
	h.want(4, 1, "stop:e1_refused:prior_order_working", "stop:e1_refused:prior_intent_unsettled")
	// No retry without a quote that still fires the stop.
	h.quote(time.Second, 70000, 20)
	h.want(4, 1, "stop:e1_refused:prior_order_working", "stop:e1_refused:prior_intent_unsettled")
	// Settled: AT issues the remaining share, priced at this quote's bid.
	h.at.set(func() { h.at.entries["stop"] = issuedEntry("stop", "issued", testStopIntentID, 1, 69000, "69200") })
	h.quote(time.Second, 69200, 1)
	h.want(5, 2, "stop:e1_refused:prior_order_working", "stop:e1_refused:prior_intent_unsettled")
	issues, children := h.at.calls()
	const wantIssue = `{"delivery":"trigger","legs":[{"leg":"stop","quote":{"session":"krx_regular","venue":"KRX","observed_at":"2026-12-03T01:00:05.1Z","best_bid":"69200","bid_depth":1}}]}`
	if issues[4] != wantIssue || children[1] != childBody(testStopIntentID, 1, 69200) {
		t.Fatalf("issue %s\nchild %s", issues[4], children[1])
	}
	h.quote(time.Second, 69100, 20)
	h.want(5, 2, "stop:e1_refused:prior_order_working", "stop:e1_refused:prior_intent_unsettled")
	h.at.set(func() { h.at.entries["stop"] = issuedEntry("stop", "existing", testStopIntentID, 1, 69000, "null") })
	h.restart()
	h.quote(time.Second, 69100, 20)
	h.quote(2*time.Second, 69100, 20)
	h.want(6, 2, "stop:e1_refused:prior_order_working", "stop:e1_refused:prior_intent_unsettled")
}

// A slow issue answer leaves the intent unsent; the next stop quote sends it at
// its own bid, clamped to the plan floor, not at the answered order price.
func TestLevelPlanReduceRetainedStopUsesFreshBid(t *testing.T) {
	h := newReduceHarness(t)
	h.at.entries["stop"] = issuedEntry("stop", "issued", testStopIntentID, 2, 69000, "69400")
	event, err := decodeKISBook(kisBook(reduceStart, 69400, 20))
	if err != nil {
		t.Fatal(err)
	}
	h.runner.now = func() time.Time {
		if issues, _ := h.at.calls(); len(issues) > 0 {
			return reduceStart.Add(3 * time.Second)
		}
		return reduceStart
	}
	h.handle(event)
	h.want(1, 0)
	h.runner.now = func() time.Time { return h.now }
	h.quote(3*time.Second, 68500, 20)
	h.want(1, 1)
	if _, children := h.at.calls(); children[0] != childBody(testStopIntentID, 2, 69000) {
		t.Fatalf("child %s", children[0])
	}
}

func TestLevelPlanReduceRecordsQuoteUnavailable(t *testing.T) {
	h := newReduceHarness(t)
	h.quote(0, 68000, 0) // no size at the best bid
	h.quote(time.Second, 68000, 0)
	h.want(0, 0, ":quote_unavailable:missing")
	h.quote(time.Second, 70500, 20) // usable, target not reached: no row
	h.want(0, 0, ":quote_unavailable:missing")
	stale, err := decodeKISBook(kisBook(h.now, 68000, 20))
	if err != nil {
		t.Fatal(err)
	}
	h.now = h.now.Add(3 * time.Second) // older than the plan's two seconds
	h.handle(stale)
	h.handle(stale)
	h.want(0, 0, ":quote_unavailable:missing", ":quote_unavailable:stale")

	// A silent feed delivers no event at all; the runner's timer notices.
	h = newReduceHarness(t)
	silence := func(step time.Duration) {
		t.Helper()
		h.now = h.now.Add(step)
		if err := h.runner.watchSilence(h.plan); err != nil {
			t.Fatal(err)
		}
	}
	silence(0)
	silence(2 * time.Second)
	h.want(0, 0)
	silence(time.Second)
	silence(time.Second)
	h.want(0, 0, ":quote_unavailable:missing")
	h.quote(0, 70500, 20)
	silence(2 * time.Second)
	h.want(0, 0, ":quote_unavailable:missing")
	silence(time.Second)
	h.want(0, 0, ":quote_unavailable:missing", ":quote_unavailable:missing")

	// Outside the session nothing is expected; the next day's clock starts anew.
	h = newReduceHarness(t)
	silence(6 * time.Hour)
	silence(time.Hour)
	h.quote(0, 68000, 0)
	silence(17 * time.Hour)
	h.want(0, 0)
}

func TestLevelPlanReduceRecordsRefusals(t *testing.T) {
	h := newReduceHarness(t)
	h.at.entries["target"] = refusedEntry("target", "sellable_unproven")
	h.quote(0, 72100, 20)
	h.quote(time.Second, 72100, 20)
	h.want(2, 0, "target:e1_refused:sellable_unproven")
	h.at.set(func() { h.at.issueHTTP = http.StatusForbidden })
	h.quote(time.Second, 72100, 20)
	h.quote(time.Second, 72100, 20)
	h.want(4, 0, "target:e1_refused:sellable_unproven", "target:e1_refused:http_403")
	h.at.set(func() {
		h.at.issueHTTP = 0
		h.at.entries["target"] = refusedEntry("target", "plan_version_stale")
	})
	h.quote(time.Second, 72100, 20)
	h.quote(time.Second, 68000, 20)
	h.want(5, 0, "target:e1_refused:sellable_unproven", "target:e1_refused:http_403", "target:e1_refused:plan_version_stale")

	// E1 refusing the child consumes its key.
	h = newReduceHarness(t)
	h.at.entries["stop"] = issuedEntry("stop", "issued", testStopIntentID, 2, 69000, "69400")
	h.at.childAnswer = `{"status":"refused","reason":"prior_intent_unsettled"}`
	h.quote(0, 69400, 20)
	h.quote(2*time.Second, 69400, 20)
	h.want(1, 1, "stop:e1_refused:prior_intent_unsettled")

	// An uncertain child is not sent again, before or after a restart.
	h = newReduceHarness(t)
	h.at.entries["stop"] = issuedEntry("stop", "issued", testStopIntentID, 2, 69000, "69400")
	h.at.childHTTP = http.StatusServiceUnavailable
	h.quote(0, 69400, 20)
	h.quote(2*time.Second, 69400, 20)
	h.restart()
	h.quote(2*time.Second, 69400, 20)
	h.want(2, 1)
}

// The registry gates new entries. A revoked strategy still exits, including
// through AT's cancel-then-retry.
func TestLevelPlanReduceIsNotHeldByTheRegistry(t *testing.T) {
	h := newReduceHarness(t)
	registry, url := newFakeRegistry(t, "paused")
	h.runner.gate = testRegistryGate(t, url, "mock")
	h.at.entries["stop"] = refusedEntry("stop", "prior_order_working")
	h.quote(0, 69400, 20)
	h.at.set(func() { h.at.entries["stop"] = issuedEntry("stop", "issued", testStopIntentID, 2, 69000, "69400") })
	h.quote(time.Second, 69400, 20)
	h.want(2, 1, "stop:e1_refused:prior_order_working")
	if registry.reads != 0 {
		t.Fatalf("reduce read the registry %d times", registry.reads)
	}
}

// handleAging delivers one stop quote while the runner's clock passes the quote's
// age limit as soon as aged reports true.
func (h *reduceHarness) handleAging(aged func() bool) {
	h.t.Helper()
	at := h.now
	event, err := decodeKISBook(kisBook(at, 69400, 20))
	if err != nil {
		h.t.Fatal(err)
	}
	h.runner.now = func() time.Time {
		if aged() {
			return at.Add(3 * time.Second)
		}
		return at
	}
	h.handle(event)
	h.now = at.Add(3 * time.Second)
	h.runner.now = func() time.Time { return h.now }
}

// AT answers a stored intent without cancelling anything, so a target sent beside
// an unsent stop intent would get that stop refused and its key consumed.
func TestLevelPlanReduceUnsentStopHoldsTarget(t *testing.T) {
	stop := issuedEntry("stop", "issued", testStopIntentID, 2, 69000, "69400")
	for name, leave := range map[string]func(*reduceHarness){
		"slow answer": func(h *reduceHarness) {
			h.handleAging(func() bool { issues, _ := h.at.calls(); return len(issues) > 0 })
		},
		"reservation released": func(h *reduceHarness) {
			h.handleAging(func() bool {
				_, err := os.Stat(filepath.Join(h.at.journal, "lps:"+testStopIntentID))
				return err == nil
			})
		},
		"answer lost": func(h *reduceHarness) {
			h.at.set(func() { h.at.issueHTTP = http.StatusServiceUnavailable })
			h.quote(0, 69400, 20)
		},
		"answer unreadable": func(h *reduceHarness) {
			h.at.set(func() { h.at.entries["stop"] = `{"leg":"stop","status":"issued"}` })
			h.quote(0, 69400, 20)
		},
		"refused after a lost answer": func(h *reduceHarness) {
			h.at.set(func() { h.at.issueHTTP = http.StatusServiceUnavailable })
			h.quote(0, 69400, 20)
			h.at.set(func() { h.at.issueHTTP, h.at.entries["stop"] = 0, refusedEntry("stop", "account_busy") })
			h.quote(time.Second, 69400, 20)
			h.log.Reset()
		},
	} {
		for _, restarted := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s restarted=%v", name, restarted), func(t *testing.T) {
				h := newReduceHarness(t)
				h.at.entries["stop"] = stop
				h.at.entries["target"] = issuedEntry("target", "issued", testTargetIntentID, 2, 72000, "72000")
				leave(h)
				if restarted {
					h.restart()
				}
				asked, children := h.at.calls()
				if len(children) != 0 {
					t.Fatalf("stop was sent: %v", children)
				}
				h.quote(2*time.Second, 72100, 20)
				h.quote(2*time.Second, 72100, 20)
				h.want(len(asked), 0, "target:target_held:stop_unsent")
				// The stop fires again and is the first order sent.
				h.at.set(func() { h.at.issueHTTP, h.at.entries["stop"] = 0, stop })
				h.quote(2*time.Second, 69400, 20)
				if _, children = h.at.calls(); len(children) != 1 || children[0] != childBody(testStopIntentID, 2, 69400) {
					t.Fatalf("children %v", children)
				}
				// With the stop sent, AT orders the legs: the target is asked again.
				h.at.set(func() { h.at.entries["target"] = refusedEntry("target", "prior_order_working") })
				h.restart()
				before, _ := h.at.calls()
				h.quote(2*time.Second, 69400, 20) // a restarted runner re-reads the consumed stop
				h.quote(2*time.Second, 72100, 20)
				if after, _ := h.at.calls(); len(after) != len(before)+2 {
					t.Fatalf("target still held after the stop was sent: %v", h.records())
				}
			})
		}
	}
}

// A stop AT stored nothing for does not hold the target back.
func TestLevelPlanReduceRefusedStopLeavesTargetFree(t *testing.T) {
	for name, answer := range map[string]func(*fakeReduceAT){
		"refused":      func(f *fakeReduceAT) { f.entries["stop"] = refusedEntry("stop", "sellable_unproven") },
		"route closed": func(f *fakeReduceAT) { f.issueHTTP = http.StatusForbidden },
		"bad request":  func(f *fakeReduceAT) { f.issueHTTP = http.StatusUnprocessableEntity },
	} {
		t.Run(name, func(t *testing.T) {
			h := newReduceHarness(t)
			h.at.entries["target"] = issuedEntry("target", "issued", testTargetIntentID, 2, 72000, "72000")
			h.at.set(func() { answer(h.at) })
			h.quote(0, 69400, 20)
			h.at.set(func() { h.at.issueHTTP = 0 })
			h.restart()
			h.quote(2*time.Second, 72100, 20)
			if issues, children := h.at.calls(); len(issues) != 2 || len(children) != 1 {
				t.Fatalf("issues %v children %v records %v", issues, children, h.records())
			}
		})
	}
}

// Runners that share a journal take turns on a symbol's reduce legs. Otherwise one
// runner's refusal clears the mark that covers another's unanswered stop, or a stop
// is asked and sent between another runner's target check and its POST.
func TestLevelPlanReduceRunnersSharingAJournalTakeTurns(t *testing.T) {
	// pair delivers a first quote to one runner and, while AT has not answered it,
	// a stop quote to a second runner whose own answer would be lost.
	pair := func(t *testing.T, leg, entry string, bid int64) (first, second *reduceHarness) {
		first = newReduceHarness(t)
		second = &reduceHarness{t: t, at: first.at, plan: first.plan, now: reduceStart}
		second.restart()
		first.at.entries[leg] = entry
		first.at.onIssue = func() {
			first.at.set(func() { first.at.issueHTTP = http.StatusServiceUnavailable })
			second.quote(0, 69400, 20)
			first.at.set(func() { first.at.issueHTTP = 0 })
		}
		first.quote(0, bid, 20)
		if issues, _ := first.at.calls(); len(issues) != 1 {
			t.Fatalf("second runner asked beside an unanswered request: %v", issues)
		}
		return first, second
	}
	t.Run("refused stop", func(t *testing.T) {
		first, second := pair(t, "stop", refusedEntry("stop", "account_busy"), 69400)
		// After the first runner cleared its own mark, the second takes its turn
		// and loses the answer. The first is then refused again.
		first.at.set(func() { first.at.issueHTTP = http.StatusServiceUnavailable })
		second.quote(2*time.Second, 69400, 20)
		first.at.set(func() { first.at.issueHTTP = 0 })
		first.quote(2*time.Second, 69400, 20)
		marks, err := filepath.Glob(filepath.Join(first.at.journal, "lp-stop-asked:*"))
		if err != nil || len(marks) != 1 {
			t.Fatalf("second runner's stop mark did not survive: %v %v", marks, err)
		}
		first.at.set(func() {
			first.at.entries["target"] = issuedEntry("target", "issued", testTargetIntentID, 2, 72000, "72000")
		})
		first.quote(2*time.Second, 72100, 20)
		second.quote(2*time.Second, 72100, 20)
		if issues, children := first.at.calls(); len(issues) != 3 || len(children) != 0 {
			t.Fatalf("target not held: issues %v children %v", issues, children)
		}
		// The stop fires at both runners and one child is sent.
		first.at.set(func() { first.at.entries["stop"] = issuedEntry("stop", "issued", testStopIntentID, 2, 69000, "69400") })
		first.quote(2*time.Second, 69400, 20)
		first.at.set(func() { first.at.entries["stop"] = issuedEntry("stop", "existing", testStopIntentID, 2, 69000, "null") })
		second.quote(2*time.Second, 69400, 20)
		second.quote(2*time.Second, 69400, 20)
		if _, children := first.at.calls(); len(children) != 1 || children[0] != childBody(testStopIntentID, 2, 69400) {
			t.Fatalf("stop not sent exactly once: %v", children)
		}
	})
	t.Run("target in flight", func(t *testing.T) {
		first, second := pair(t, "target", issuedEntry("target", "issued", testTargetIntentID, 2, 72000, "72000"), 72100)
		if _, children := first.at.calls(); len(children) != 1 {
			t.Fatalf("children %v", children)
		}
		first.at.set(func() { first.at.entries["stop"] = refusedEntry("stop", "prior_order_working") })
		second.quote(2*time.Second, 69400, 20)
		if issues, _ := first.at.calls(); len(issues) != 2 {
			t.Fatalf("second runner never took its turn: %v", issues)
		}
	})
}

func TestLevelPlanReduceMismatchedIntentSendsNothing(t *testing.T) {
	for name, c := range map[string]struct {
		bid   int64
		leg   string
		entry string
	}{
		"target below plan":     {72100, "target", issuedEntry("target", "issued", testTargetIntentID, 2, 71900, "71900")},
		"stop floor moved":      {69400, "stop", issuedEntry("stop", "issued", testStopIntentID, 2, 68000, "69400")},
		"other order price":     {69400, "stop", issuedEntry("stop", "issued", testStopIntentID, 2, 69000, "69300")},
		"more than the plan":    {69400, "stop", issuedEntry("stop", "issued", testStopIntentID, 3, 69000, "69400")},
		"answers the other leg": {69400, "stop", issuedEntry("target", "issued", testTargetIntentID, 2, 72000, "72000")},
	} {
		h := newReduceHarness(t)
		h.at.entries[c.leg] = c.entry
		event, err := decodeKISBook(kisBook(h.now, c.bid, 20))
		if err != nil {
			t.Fatal(err)
		}
		err = h.runner.handle(context.Background(), h.plan, event)
		// A wrong leg is an invalid answer (retried); wrong terms stop the run.
		if (err == nil) != (name == "answers the other leg") {
			t.Errorf("%s: error %v", name, err)
		}
		if _, children := h.at.calls(); len(children) != 0 {
			t.Errorf("%s: sent %v", name, children)
		}
	}
}

func TestLevelPlanLiveHoldsReduceWithoutSellableEvidence(t *testing.T) {
	p := levelV3TestPlan(t, "reduce")
	p.row.AccountType, p.row.MockOnly = "live", false
	var out bytes.Buffer
	// An uninitialized client will fail the test if the reduce reaches any POST.
	r := levelPlanRunner{at: &levelPlanAT{}, now: func() time.Time { return reduceStart },
		maxAge: 3 * time.Second, log: json.NewEncoder(&out)}
	if err := r.watchSilence(p); err != nil {
		t.Fatal(err)
	}
	book := Book{Instrument: p.Instrument, At: reduceStart, Bid: "68500", Ask: "68600"}
	if err := r.handle(context.Background(), p, feedEvent{book: &book, bookAskDepth: 1, bookBidDepth: 1}); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(out.String(), `"outcome":"sellable_unproven"`) || !strings.Contains(out.String(), `"leg":"stop"`) ||
		strings.Contains(out.String(), "quote_unavailable") {
		t.Fatalf("expected held stop decision, got %s", &out)
	}
}

type lockedBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (l *lockedBuffer) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(p)
}

func (l *lockedBuffer) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.String()
}

// The confirmed mock run, wired as Run wires it: plans over HTTP, books over
// Redis, a feed that is silent at first, then one target sale.
func TestLevelPlanReduceConfirmedMockRun(t *testing.T) {
	f := newFakeReduceAT(t)
	f.entries["target"] = issuedEntry("target", "issued", testTargetIntentID, 2, 72000, "72000")
	p := levelV3TestPlan(t, "reduce")
	plans := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(plansResponseV2{Success: true, Market: "kr", SchemaVersion: levelPlansSchema,
			BatchID: 1, PlanCount: 1, Plans: []planRowV2{p.row}})
	}))
	defer plans.Close()
	t.Setenv("STRATRUN_TEST_PLANS_TOKEN", "plans-token")
	t.Setenv("STRATRUN_TEST_E1_TOKEN", f.token)
	mini := miniredis.RunT(t)
	var offset atomic.Int64
	clock := func() time.Time { return reduceStart.Add(time.Duration(offset.Load())) }
	var out, warn lockedBuffer
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- runLevelPlan(ctx, options{mode: "mock", confirm: true, redisURL: "redis://" + mini.Addr(),
			plansURL: plans.URL + levelPlansPath, registryTokenEnv: "STRATRUN_TEST_PLANS_TOKEN", plansRefresh: time.Hour,
			gateway: f.endpoint, gatewayTokenEnv: "STRATRUN_TEST_E1_TOKEN", journal: f.journal,
			maxAge: 3 * time.Second, clock: clock}, nil, &out, &warn)
	}()
	defer func() {
		cancel()
		if err := <-done; !errors.Is(err, context.Canceled) {
			t.Errorf("run ended: %v", err)
		}
	}()
	waitFor := func(what string, each func(), ok func() bool) {
		t.Helper()
		deadline := time.Now().Add(10 * time.Second)
		for !ok() {
			if time.Now().After(deadline) {
				t.Fatalf("no %s; output %s; warnings %s", what, out.String(), warn.String())
			}
			each()
			time.Sleep(20 * time.Millisecond)
		}
	}
	// Nothing is published yet, so only the runner's timer can write this row.
	waitFor("silence record", func() { offset.Add(int64(100 * time.Millisecond)) }, func() bool {
		return strings.Contains(out.String(), `"outcome":"quote_unavailable","reason":"missing"`)
	})
	publish := func() {
		var fields []string
		for key, value := range kisBook(clock(), 72100, 20) {
			fields = append(fields, key, value.(string))
		}
		if _, err := mini.XAdd("book:kis:005930", "*", fields); err != nil {
			t.Error(err)
		}
	}
	waitFor("target child", publish, func() bool { _, c := f.calls(); return len(c) == 1 })
	for range 10 {
		publish()
	}
	if issues, children := f.calls(); len(issues) != 1 || len(children) != 1 {
		t.Fatalf("issues %v children %v", issues, children)
	}
}
