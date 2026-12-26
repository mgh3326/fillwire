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
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/mgh3326/fillwire/internal/bookfeed"
	"github.com/mgh3326/fillwire/internal/exec/e1"
	"github.com/mgh3326/fillwire/internal/kst"
)

// These tests drive the KR live entry (-mode live) against a fake AT issue route,
// a fake children gateway and a fake strategy registry, counting every request
// that could reach a broker.

const krLiveSymbol = "005930"

var krLiveStart = time.Date(2026, 12, 3, 1, 0, 0, 0, time.UTC) // Thursday 10:00 KST

func krLiveID(day string) string {
	return strings.ReplaceAll(day, "-", "") + "-abcd-4321-aaaa-123456789abc"
}

// krLiveClose is the KRX close, 15:30 KST, of a KST day: where AT expires an intent.
func krLiveClose(t testing.TB, day string) time.Time {
	t.Helper()
	d, err := time.ParseInLocation(time.DateOnly, day, kst.Zone)
	if err != nil {
		t.Fatal(err)
	}
	return d.Add(15*time.Hour + 30*time.Minute)
}

type krLiveAT struct {
	t       *testing.T
	url     string
	journal string

	mu           sync.Mutex
	now          time.Time // AT's clock: the KST issue day
	issueHTTP    int
	issueAnswer  func(day string, existing bool) string // nil answers as AT does
	onIssue      func()                                 // runs while that request is unanswered
	childReply   func(http.ResponseWriter)              // nil accepts
	seen         map[string]bool
	issues       []string
	issueHeaders []http.Header
	children     []string
	childHeaders []http.Header
	preJournaled []bool
}

func newKRLiveAT(t *testing.T, journal string, now time.Time) *krLiveAT {
	t.Helper()
	f := &krLiveAT{t: t, journal: journal, now: now, seen: map[string]bool{}}
	srv := httptest.NewServer(http.HandlerFunc(f.serve))
	t.Cleanup(srv.Close)
	f.url = srv.URL
	return f
}

func (f *krLiveAT) serve(w http.ResponseWriter, req *http.Request) {
	f.mu.Lock()
	body, _ := io.ReadAll(req.Body)
	switch {
	case req.Method == http.MethodPost && req.URL.Path == "/execution-intents/level-plans/4/versions/2/intents":
		f.issues = append(f.issues, string(body))
		f.issueHeaders = append(f.issueHeaders, req.Header.Clone())
		hook := f.onIssue
		f.onIssue = nil
		status, answer, day := f.issueHTTP, f.issueAnswer, f.now.In(kst.Zone).Format(time.DateOnly)
		existing := f.seen[day]
		f.seen[day] = true
		f.mu.Unlock()
		if hook != nil {
			hook()
		}
		if status != 0 {
			w.WriteHeader(status)
			return
		}
		entry := ""
		if answer != nil {
			entry = answer(day, existing)
		} else {
			state := "issued"
			if existing {
				state = "existing"
			}
			id := krLiveID(day)
			entry = fmt.Sprintf(`{"leg":null,"status":%q,"intent_id":%q,"journal_key":"lps:%s","expires_at":%q,"max_quantity":1,"limit_price_krw":70000,"order_price":null}`,
				state, id, id, krLiveClose(f.t, day).UTC().Format(time.RFC3339))
		}
		fmt.Fprintf(w, `{"plan_id":4,"plan_version":2,"market":"kr","symbol":%q,"side":"buy","intents":[%s]}`, krLiveSymbol, entry)
	case req.Method == http.MethodPost && req.URL.Path == levelChildrenPath:
		_, err := os.Stat(filepath.Join(f.journal, req.Header.Get(e1.ConfirmHeader)))
		f.children = append(f.children, string(body))
		f.childHeaders = append(f.childHeaders, req.Header.Clone())
		f.preJournaled = append(f.preJournaled, err == nil)
		reply := f.childReply
		f.mu.Unlock()
		if reply == nil {
			fmt.Fprint(w, `{"status":"accepted"}`)
			return
		}
		reply(w)
	default:
		f.mu.Unlock()
		f.t.Errorf("unexpected request %s %s", req.Method, req.URL)
		w.WriteHeader(http.StatusNotFound)
	}
}

func (f *krLiveAT) set(change func()) {
	f.mu.Lock()
	defer f.mu.Unlock()
	change()
}

// krLiveSeen is a copy of what AT has been sent.
type krLiveSeen struct {
	issues, children           []string
	issueHeaders, childHeaders []http.Header
	journaled                  []bool // whether each child's journal marker existed when it arrived
}

func (f *krLiveAT) snapshot() krLiveSeen {
	f.mu.Lock()
	defer f.mu.Unlock()
	return krLiveSeen{slices.Clone(f.issues), slices.Clone(f.children), slices.Clone(f.issueHeaders),
		slices.Clone(f.childHeaders), slices.Clone(f.preJournaled)}
}

func (f *krLiveAT) requests() (issues, children []string) {
	seen := f.snapshot()
	return seen.issues, seen.children
}

func krDrop(w http.ResponseWriter) {
	conn, _, err := w.(http.Hijacker).Hijack()
	if err == nil {
		_ = conn.Close()
	}
}

func krStatus(code int) func(http.ResponseWriter) {
	return func(w http.ResponseWriter) { w.WriteHeader(code) }
}

func krBody(text string) func(http.ResponseWriter) {
	return func(w http.ResponseWriter) { fmt.Fprint(w, text) }
}

type krLiveHarness struct {
	t       *testing.T
	at      *krLiveAT
	reg     *fakeRegistry
	gate    *registryGate
	plan    v3LevelPlan
	now     time.Time
	journal string
	log     bytes.Buffer
	runner  *levelPlanRunner
}

func newKRLiveHarness(t *testing.T) *krLiveHarness {
	t.Helper()
	h := &krLiveHarness{t: t, plan: levelV3LivePlan(t), now: krLiveStart, journal: t.TempDir()}
	var url string
	h.reg, url = newFakeRegistry(t, stageLive)
	h.gate = testRegistryGate(t, url, "live")
	h.at = newKRLiveAT(t, h.journal, h.now)
	h.restart()
	return h
}

// restart replaces the runner, keeping the journal directory, AT and the registry.
func (h *krLiveHarness) restart() {
	h.t.Helper()
	client, err := newLevelPlanAT(h.at.url+levelChildrenPath, "gateway-token")
	if err != nil {
		h.t.Fatal(err)
	}
	h.t.Cleanup(client.http.CloseIdleConnections)
	h.runner = &levelPlanRunner{at: client, gate: h.gate, journal: h.journal, maxAge: 3 * time.Second, warn: io.Discard,
		log: json.NewEncoder(&h.log), superseded: make(map[string]int64), now: func() time.Time { return h.now }}
}

func (h *krLiveHarness) advance(step time.Duration) {
	h.now = h.now.Add(step)
	h.at.set(func() { h.at.now = h.now })
}

// at moves the clock to t.
func (h *krLiveHarness) setClock(t time.Time) {
	h.now = t
	h.at.set(func() { h.at.now = t })
}

// try delivers one book and returns the runner's error.
func (h *krLiveHarness) try(book Book, askDepth int64) error {
	return h.runner.handle(context.Background(), h.plan, feedEvent{book: &book, bookAskDepth: askDepth})
}

func (h *krLiveHarness) book(ask string) Book {
	return Book{Instrument: h.plan.Instrument, At: h.now, Bid: "69900", Ask: ask}
}

// buy advances the clock by step and delivers a quote whose ask meets the plan.
func (h *krLiveHarness) buy(step time.Duration) {
	h.t.Helper()
	h.advance(step)
	if err := h.try(h.book("70000"), 1); err != nil {
		h.t.Fatal(err)
	}
}

func (h *krLiveHarness) records() []string {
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

// markers lists the journal directory.
func (h *krLiveHarness) markers() []string {
	h.t.Helper()
	entries, err := os.ReadDir(h.journal)
	if err != nil {
		h.t.Fatal(err)
	}
	var names []string
	for _, e := range entries {
		names = append(names, e.Name())
	}
	return names
}

func (h *krLiveHarness) registryReads() int {
	h.reg.mu.Lock()
	defer h.reg.mu.Unlock()
	return h.reg.reads
}

func (h *krLiveHarness) want(issues, children int, records ...string) {
	h.t.Helper()
	gotIssues, gotChildren := h.at.requests()
	if len(gotIssues) != issues || len(gotChildren) != children || !slices.Equal(h.records(), records) {
		h.t.Fatalf("issues %d children %d records %q; want %d, %d, %q",
			len(gotIssues), len(gotChildren), h.records(), issues, children, records)
	}
}

// silent asserts that nothing at all was asked of the registry, AT or the journal.
func (h *krLiveHarness) silent(what string) {
	h.t.Helper()
	h.want(0, 0)
	if h.registryReads() != 0 || len(h.markers()) != 0 {
		h.t.Fatalf("%s: registry reads %d, journal %v", what, h.registryReads(), h.markers())
	}
}

const krLiveDay1, krLiveDay2 = "2026-12-03", "2026-12-04"

func krLiveChild(day string, quantity, price int64) string {
	return childBody(krLiveID(day), quantity, price)
}

func TestKRLiveEntryFiresOncePerVersionLegAndDay(t *testing.T) {
	h := newKRLiveHarness(t)
	h.buy(0)
	h.want(1, 1)
	// A duplicate, later quotes and a long wait inside the same KST day send nothing more.
	h.buy(0)
	h.buy(time.Second)
	h.buy(registryRetry + time.Second)
	h.advance(time.Hour)
	h.buy(0)
	h.want(1, 1)

	issues, children := h.at.requests()
	if issues[0] != "{}" {
		t.Errorf("a buy row's issue request is %s", issues[0])
	}
	if children[0] != krLiveChild(krLiveDay1, 1, 70000) {
		t.Errorf("child = %s", children[0])
	}
	key := "lps:" + krLiveID(krLiveDay1)
	if !slices.Equal(h.markers(), []string{key}) {
		t.Errorf("journal = %v", h.markers())
	}
	seen := h.at.snapshot()
	issue, child := seen.issueHeaders[0], seen.childHeaders[0]
	if issue.Get(e1.ConfirmHeader) != "lp:4:2" || issue.Get(e1.DefaultTokenHeader) != "gateway-token" ||
		child.Get(e1.ConfirmHeader) != key || child.Get(e1.DefaultTokenHeader) != "gateway-token" {
		t.Errorf("headers: issue %v child %v", issue, child)
	}
	// The registry is read before the issue request and again before the child.
	if got := h.registryReads(); got != 2 {
		t.Errorf("registry reads = %d, want 2", got)
	}

	// The next KST day asks again and sends that day's intent under that day's key.
	h.setClock(krLiveStart.Add(24 * time.Hour))
	h.buy(0)
	h.want(2, 2)
	_, children = h.at.requests()
	if headers := h.at.snapshot().childHeaders[1]; children[1] != krLiveChild(krLiveDay2, 1, 70000) ||
		headers.Get(e1.ConfirmHeader) != "lps:"+krLiveID(krLiveDay2) {
		t.Errorf("second day child = %s %v", children[1], headers)
	}
	if h.registryReads() != 4 {
		t.Errorf("registry reads after the second day = %d, want 4", h.registryReads())
	}
}

func TestKRLiveChildIsJournaledBeforeThePOST(t *testing.T) {
	h := newKRLiveHarness(t)
	h.buy(0)
	h.want(1, 1)
	if journaled := h.at.snapshot().journaled; len(journaled) != 1 || !journaled[0] {
		t.Fatalf("the child reached the gateway before its journal marker: %v", journaled)
	}
}

func TestKRLiveRegistryRefusalsMakeNoRequest(t *testing.T) {
	for name, c := range map[string]struct {
		edit   func(*fakeRegistry)
		reason string
	}{
		"paused":            {func(f *fakeRegistry) { f.stage = "paused" }, reasonStageChanged},
		"still mock":        {func(f *fakeRegistry) { f.stage = stageMockRunning }, reasonStageChanged},
		"live candidate":    {func(f *fakeRegistry) { f.stage = "live_candidate" }, reasonStageChanged},
		"not listed":        {func(f *fakeRegistry) { f.stage = "" }, reasonStageChanged},
		"other code":        {func(f *fakeRegistry) { f.sha = strings.Repeat("e", 40) }, reasonSHAMismatch},
		"registry down":     {func(f *fakeRegistry) { f.status = http.StatusBadGateway }, reasonUnreadable},
		"registry rejected": {func(f *fakeRegistry) { f.status = http.StatusUnauthorized }, reasonUnreadable},
		"ambiguous record":  {func(f *fakeRegistry) { f.dup = true }, reasonUnreadable},
	} {
		t.Run(name, func(t *testing.T) {
			h := newKRLiveHarness(t)
			h.reg.set(c.edit)
			h.buy(0)
			refusal := "entry:" + c.reason + ":"
			h.want(0, 0, refusal)
			if len(h.markers()) != 0 {
				t.Fatalf("journal = %v", h.markers())
			}
			// A quote inside the retry gap neither asks the registry again nor writes again.
			reads := h.registryReads()
			h.buy(time.Second)
			if h.registryReads() != reads {
				t.Errorf("registry read again inside the retry gap")
			}
			// Past the gap the same refusal is asked again and written once.
			h.buy(registryRetry)
			h.want(0, 0, refusal)
			if h.registryReads() != reads+1 {
				t.Errorf("registry reads %d, want %d", h.registryReads(), reads+1)
			}
			// Approved again, the leg sends once.
			h.reg.set(func(f *fakeRegistry) { f.stage, f.sha, f.status, f.dup = stageLive, testRegistrySHA, 0, false })
			h.buy(registryRetry)
			h.want(1, 1, refusal)
		})
	}
}

func TestKRLiveRegistryChangeAfterIssueHoldsTheChild(t *testing.T) {
	for name, c := range map[string]struct {
		edit   func(*fakeRegistry)
		reason string
	}{
		"paused":        {func(f *fakeRegistry) { f.stage = "paused" }, reasonStageChanged},
		"other code":    {func(f *fakeRegistry) { f.sha = strings.Repeat("d", 40) }, reasonSHAMismatch},
		"registry down": {func(f *fakeRegistry) { f.status = http.StatusServiceUnavailable }, reasonUnreadable},
	} {
		t.Run(name, func(t *testing.T) {
			h := newKRLiveHarness(t)
			// The operator changes the registry while the issue request is unanswered.
			h.at.set(func() { h.at.onIssue = func() { h.reg.set(c.edit) } })
			h.buy(0)
			refusal := "entry:" + c.reason + ":"
			h.want(1, 0, refusal)
			if len(h.markers()) != 0 {
				t.Fatalf("an unsent child kept its reservation: %v", h.markers())
			}
			// Approved again, the issued intent is sent once and AT is not asked again.
			h.reg.set(func(f *fakeRegistry) { f.stage, f.sha, f.status = stageLive, testRegistrySHA, 0 })
			h.buy(registryRetry)
			h.want(1, 1, refusal)
			h.buy(registryRetry)
			h.want(1, 1, refusal)
		})
	}
}

func TestKRLiveUncertainChildIsNeverResent(t *testing.T) {
	for name, reply := range map[string]func(http.ResponseWriter){
		"connection lost":      krDrop,
		"gateway unavailable":  krStatus(http.StatusServiceUnavailable),
		"unreadable answer":    krBody(`<html>`),
		"no outcome recorded":  krBody(`{"status":"accepted","outcome_not_recorded":true}`),
		"unknown child status": krBody(`{"status":"pending"}`),
	} {
		t.Run(name, func(t *testing.T) {
			h := newKRLiveHarness(t)
			h.at.set(func() { h.at.childReply = reply })
			h.buy(0)
			h.want(1, 1)
			key := "lps:" + krLiveID(krLiveDay1)
			// The same process, then a restart that shares the journal and finds the
			// marker: AT answers with the same intent, and nothing is POSTed.
			h.buy(registryRetry)
			for range 3 {
				h.restart()
				h.buy(registryRetry)
			}
			_, children := h.at.requests()
			if len(children) != 1 || !slices.Equal(h.markers(), []string{key}) {
				t.Fatalf("children %d, journal %v", len(children), h.markers())
			}
			// Once AT confirms it never received the child, the runner still keeps
			// the key consumed: it is reconciled through AT's journal.
			h.at.set(func() { h.at.childReply = nil })
			h.restart()
			h.buy(registryRetry)
			if _, children = h.at.requests(); len(children) != 1 {
				t.Fatalf("a consumed key was sent again: %d children", len(children))
			}
			if got := h.records(); len(got) != 0 {
				t.Fatalf("an uncertain child wrote %q", got)
			}
		})
	}
}

func TestKRLiveRefusedChildIsRecordedAndNeverResent(t *testing.T) {
	for name, c := range map[string]struct {
		reply  func(http.ResponseWriter)
		record string
	}{
		"gate off":            {krBody(`{"status":"refused","reason":"kis_live_gate_disabled"}`), "entry:e1_refused:kis_live_gate_disabled"},
		"route closed":        {krStatus(http.StatusForbidden), "entry:e1_refused:http_403"},
		"refused no reason":   {krBody(`{"status":"refused"}`), "entry:e1_refused:"},
		"refused with reason": {krBody(`{"status":"refused","reason":"pilot_killed"}`), "entry:e1_refused:pilot_killed"},
	} {
		t.Run(name, func(t *testing.T) {
			h := newKRLiveHarness(t)
			h.at.set(func() { h.at.childReply = c.reply })
			h.buy(0)
			h.want(1, 1, c.record)
			for range 2 {
				h.restart()
				h.buy(registryRetry)
			}
			h.want(2+1, 1, c.record) // each restart asks AT again; AT answers with the same key
			if !slices.Equal(h.markers(), []string{"lps:" + krLiveID(krLiveDay1)}) {
				t.Fatalf("the consumed key was released: %v", h.markers())
			}
		})
	}
}

func TestKRLiveIssueRefusalIsRecordedAndEndsTheDay(t *testing.T) {
	h := newKRLiveHarness(t)
	h.at.set(func() {
		h.at.issueAnswer = func(string, bool) string {
			return `{"leg":null,"status":"refused","reason":"strategy_not_live","detail":{}}`
		}
	})
	h.buy(0)
	h.buy(registryRetry)
	h.buy(registryRetry)
	h.want(1, 0, "entry:e1_refused:strategy_not_live")
	h.restart()
	h.buy(registryRetry)
	h.want(2, 0, "entry:e1_refused:strategy_not_live", "entry:e1_refused:strategy_not_live")
	if len(h.markers()) != 0 {
		t.Fatalf("a refused issue left %v", h.markers())
	}
	// AT's closed gate: the issue route answers 403.
	h = newKRLiveHarness(t)
	h.at.set(func() { h.at.issueHTTP = http.StatusForbidden })
	h.buy(0)
	h.buy(registryRetry)
	h.want(1, 0, "entry:e1_refused:http_403")
	// An unavailable AT is not a refusal: the next quote asks again.
	h = newKRLiveHarness(t)
	h.at.set(func() { h.at.issueHTTP = http.StatusServiceUnavailable })
	h.buy(0)
	h.at.set(func() { h.at.issueHTTP = 0 })
	h.buy(time.Second)
	h.want(2, 1)
}

func TestKRLiveQuoteMustBeFreshOnKRXInSession(t *testing.T) {
	clock := func(hour, minute, second int) time.Time {
		return time.Date(2026, 12, 3, hour, minute, second, 0, kst.Zone)
	}
	for name, c := range map[string]struct {
		clock time.Time // zero keeps the harness start
		book  func(h *krLiveHarness) Book
		depth int64
	}{
		"older than the plan's two seconds": {book: func(h *krLiveHarness) Book {
			b := h.book("70000")
			b.At = h.now.Add(-2*time.Second - time.Millisecond)
			return b
		}, depth: 1},
		"older than the flag": {book: func(h *krLiveHarness) Book {
			b := h.book("70000")
			b.At = h.now.Add(-10 * time.Second)
			return b
		}, depth: 1},
		"from the future": {book: func(h *krLiveHarness) Book {
			b := h.book("70000")
			b.At = h.now.Add(time.Second)
			return b
		}, depth: 1},
		"NXT venue": {book: func(h *krLiveHarness) Book {
			b := h.book("70000")
			b.Venue = "NXT"
			return b
		}, depth: 1},
		"other symbol": {book: func(h *krLiveHarness) Book {
			b := h.book("70000")
			b.Symbol = "000660"
			return b
		}, depth: 1},
		"other market": {book: func(h *krLiveHarness) Book {
			b := h.book("70000")
			b.Market = "us"
			return b
		}, depth: 1},
		"before the open":  {clock: clock(8, 59, 59), book: func(h *krLiveHarness) Book { return h.book("70000") }, depth: 1},
		"at the close":     {clock: clock(15, 30, 0), book: func(h *krLiveHarness) Book { return h.book("70000") }, depth: 1},
		"Saturday":         {clock: time.Date(2026, 12, 5, 10, 0, 0, 0, kst.Zone), book: func(h *krLiveHarness) Book { return h.book("70000") }, depth: 1},
		"ask above plan":   {book: func(h *krLiveHarness) Book { return h.book("70100") }, depth: 1},
		"ask without size": {book: func(h *krLiveHarness) Book { return h.book("70000") }, depth: 0},
		"plan expired": {book: func(h *krLiveHarness) Book {
			h.plan.Expires = h.now
			return h.book("70000")
		}, depth: 1},
	} {
		t.Run(name, func(t *testing.T) {
			h := newKRLiveHarness(t)
			if !c.clock.IsZero() {
				h.setClock(c.clock)
			}
			if err := h.try(c.book(h), c.depth); err != nil {
				t.Fatal(err)
			}
			h.silent(name)
		})
	}
	// The same quote, fresh and in session, is the one that fires.
	h := newKRLiveHarness(t)
	if err := h.try(h.book("70000"), 1); err != nil {
		t.Fatal(err)
	}
	h.want(1, 1)
}

func TestKRLiveQuoteThatTurnsStaleWhileIssuingSendsNothing(t *testing.T) {
	h := newKRLiveHarness(t)
	// AT answers slowly: by the time the intent is back the quote is older than the plan allows.
	h.at.set(func() { h.at.onIssue = func() { h.advance(2*time.Second + time.Millisecond) } })
	h.buy(0)
	h.want(1, 0)
	if len(h.markers()) != 0 {
		t.Fatalf("journal = %v", h.markers())
	}
	// The issued intent is kept: the next fresh quote sends it without asking AT again.
	h.buy(0)
	h.want(1, 1)
}

// afterRegistryRead runs do once the nth registry read has been answered.
func (h *krLiveHarness) afterRegistryRead(nth int, do func()) {
	read, reads := h.gate.read, 0
	h.gate.read = func(ctx context.Context) (registrySnapshot, error) {
		snap, err := read(ctx)
		if reads++; reads == nth {
			do()
		}
		return snap, err
	}
}

// The last look before the POST reads the registry; the quote and the intent are
// judged again after it.
func TestKRLiveQuoteTurnsStaleBeforeThePOSTSendsNothing(t *testing.T) {
	h := newKRLiveHarness(t)
	h.afterRegistryRead(2, func() { h.advance(2*time.Second + time.Millisecond) })
	h.buy(0)
	h.want(1, 0)
	if len(h.markers()) != 0 {
		t.Fatalf("an unsent child kept its reservation: %v", h.markers())
	}
	// The next fresh quote sends the issued intent, without asking AT again.
	h.buy(0)
	h.want(1, 1)
}

func TestKRLiveIntentExpiringBeforeThePOSTSendsNothing(t *testing.T) {
	h := newKRLiveHarness(t)
	h.at.set(func() {
		h.at.issueAnswer = func(day string, _ bool) string {
			id := krLiveID(day)
			return fmt.Sprintf(`{"leg":null,"status":"issued","intent_id":%q,"journal_key":"lps:%s","expires_at":%q,"max_quantity":1,"limit_price_krw":70000,"order_price":null}`,
				id, id, h.now.Add(time.Second).UTC().Format(time.RFC3339))
		}
	})
	// The quote is still fresh after the registry read, the intent is not.
	h.afterRegistryRead(2, func() { h.advance(1500 * time.Millisecond) })
	h.buy(0)
	h.buy(0)
	h.buy(registryRetry)
	h.want(1, 0)
	if len(h.markers()) != 0 {
		t.Fatalf("journal = %v", h.markers())
	}
}

func TestKRLiveSupersededVersionSendsNothing(t *testing.T) {
	h := newKRLiveHarness(t)
	h.at.set(func() {
		h.at.issueAnswer = func(string, bool) string {
			return `{"leg":null,"status":"refused","reason":"plan_version_stale","detail":{}}`
		}
	})
	h.buy(0)
	h.buy(registryRetry)
	h.buy(registryRetry)
	h.want(1, 0)
	if len(h.markers()) != 0 {
		t.Fatalf("journal = %v", h.markers())
	}
	// A newer version of the symbol supersedes the older one in the batch itself.
	older, newer := h.plan.row, h.plan.row
	newer.PlanID, newer.PlanVersion = 5, 3
	batch, err := json.Marshal(plansResponseV2{Success: true, SchemaVersion: levelPlansSchema, Market: "kr", BatchID: 1,
		PlanCount: 2, Plans: []planRowV2{older, newer}})
	if err != nil {
		t.Fatal(err)
	}
	rows, _, err := decodeLevelPlanRows(batch, "kr")
	if err != nil || len(rows) != 1 || rows[0].PlanVersion != 3 {
		t.Fatalf("batch kept %v (%v), want only version 3", rows, err)
	}
}

func TestKRLiveIntentExpiredBeforeSubmitSendsNothing(t *testing.T) {
	h := newKRLiveHarness(t)
	// AT's intent expires at the instant the runner reads it.
	h.at.set(func() {
		h.at.issueAnswer = func(day string, _ bool) string {
			id := krLiveID(day)
			return fmt.Sprintf(`{"leg":null,"status":"issued","intent_id":%q,"journal_key":"lps:%s","expires_at":%q,"max_quantity":1,"limit_price_krw":70000,"order_price":null}`,
				id, id, h.now.UTC().Format(time.RFC3339))
		}
	})
	h.buy(0)
	h.buy(registryRetry)
	h.want(1, 0)
	if len(h.markers()) != 0 {
		t.Fatalf("journal = %v", h.markers())
	}
}

func TestKRLiveSendsNoCancelAtOrAfterTheClose(t *testing.T) {
	h := newKRLiveHarness(t)
	h.buy(0)
	h.want(1, 1)
	// Through the close, the next days' weekend and the plan's expiry, with fresh
	// quotes at every step: no request of any kind follows the one submit.
	for _, at := range []time.Time{
		krLiveClose(t, krLiveDay1), krLiveClose(t, krLiveDay1).Add(time.Hour),
		time.Date(2026, 12, 5, 10, 0, 0, 0, kst.Zone), time.Date(2026, 12, 10, 16, 0, 0, 0, kst.Zone),
	} {
		h.setClock(at)
		if err := h.try(h.book("70000"), 1); err != nil {
			t.Fatal(err)
		}
	}
	h.want(1, 1)
	_, children := h.at.requests()
	if !strings.HasPrefix(children[0], `{"action":"submit",`) {
		t.Fatalf("child = %s", children[0])
	}
}

// krLiveEntry is AT's issued answer for the buy leg, with the given limit, quantity and expiry.
func krLiveEntry(limit, quantity int64, expires string) func(string, bool) string {
	return func(day string, _ bool) string {
		id := krLiveID(day)
		return fmt.Sprintf(`{"leg":null,"status":"issued","intent_id":%q,"journal_key":"lps:%s","expires_at":%q,"max_quantity":%d,"limit_price_krw":%d,"order_price":null}`,
			id, id, expires, quantity, limit)
	}
}

func TestKRLiveIntentOutsideThePlanStopsTheRunnerBeforeAnyChild(t *testing.T) {
	for name, answer := range map[string]func(string, bool) string{
		"other limit":         krLiveEntry(69900, 1, "2026-12-03T06:30:00Z"),
		"more than the plan":  krLiveEntry(70000, 3, "2026-12-03T06:30:00Z"),
		"expires after plan":  krLiveEntry(70000, 1, "2026-12-10T06:31:00Z"),
		"expires another day": krLiveEntry(70000, 1, "2026-12-04T06:30:00Z"),
		"expired yesterday":   krLiveEntry(70000, 1, "2026-12-02T06:30:00Z"),
	} {
		t.Run(name, func(t *testing.T) {
			h := newKRLiveHarness(t)
			h.at.set(func() { h.at.issueAnswer = answer })
			err := h.try(h.book("70000"), 1)
			if err == nil || !strings.Contains(err.Error(), "does not match the triggered plan") {
				t.Fatalf("error = %v", err)
			}
			h.want(1, 0)
			if len(h.markers()) != 0 {
				t.Fatalf("journal = %v", h.markers())
			}
		})
	}
}

// The plan's own trigger and lower bound are off the KRX grid, and AT answers
// that same price: the limit matches the plan, so only the tick clause can refuse it.
func TestKRLiveLimitOffTheTickIsRefusedBeforeAnyChild(t *testing.T) {
	h := newKRLiveHarness(t)
	h.plan = levelV3LivePlanAt(t, "70001")
	h.at.set(func() { h.at.issueAnswer = krLiveEntry(70001, 1, "2026-12-03T06:30:00Z") })
	err := h.try(h.book("70000"), 1)
	if err == nil || !strings.Contains(err.Error(), "does not match the triggered plan") {
		t.Fatalf("error = %v", err)
	}
	h.want(1, 0)
	if len(h.markers()) != 0 {
		t.Fatalf("journal = %v", h.markers())
	}
}

func TestKRLiveAnswersThatAreNotIntentsSendNothing(t *testing.T) {
	good := `"intent_id":"` + krLiveID(krLiveDay1) + `","journal_key":"lps:` + krLiveID(krLiveDay1) + `","expires_at":"2026-12-03T06:30:00Z","max_quantity":1,"limit_price_krw":70000,"order_price":null`
	for name, entry := range map[string]string{
		"key is not the intent's": strings.Replace(good, `"journal_key":"lps:`, `"journal_key":"x:`, 1),
		"fractional quantity":     strings.Replace(good, `"max_quantity":1`, `"max_quantity":1.5`, 1),
		"decimal quantity":        strings.Replace(good, `"max_quantity":1`, `"max_quantity":"1"`, 1),
		"no quantity":             strings.Replace(good, `"max_quantity":1,`, ``, 1),
		"no expiry":               strings.Replace(good, `"expires_at":"2026-12-03T06:30:00Z",`, ``, 1),
		"no limit":                strings.Replace(good, `"limit_price_krw":70000,`, ``, 1),
		"not a uuid":              strings.Replace(good, krLiveID(krLiveDay1), "123", 2),
	} {
		t.Run(name, func(t *testing.T) {
			h := newKRLiveHarness(t)
			h.at.set(func() {
				h.at.issueAnswer = func(string, bool) string { return `{"leg":null,"status":"issued",` + entry + `}` }
			})
			h.buy(0)
			// An invalid answer is retried on a later quote, never sent.
			h.buy(time.Second)
			if _, children := h.at.requests(); len(children) != 0 || len(h.markers()) != 0 {
				t.Fatalf("children %d, journal %v", len(children), h.markers())
			}
		})
	}
}

// A live reduce row is judged and recorded but asks AT for nothing and sends nothing
// (hk 8587 adds the legs). It is not held back by the registry either.
func TestKRLiveReduceLegsWriteSellableUnprovenAndSendNothing(t *testing.T) {
	h := newKRLiveHarness(t)
	h.plan = levelV3TestPlan(t, "reduce")
	h.plan.row.AccountType, h.plan.row.MockOnly = "live", false
	if _, ok := compileV3LevelPlanFor(h.plan.row, true); !ok {
		t.Fatal("a live reduce row stopped compiling")
	}
	reduce := func(bid string, bidDepth int64) {
		t.Helper()
		b := Book{Instrument: h.plan.Instrument, At: h.now, Bid: bid, Ask: "73000"}
		if err := h.runner.handle(context.Background(), h.plan, feedEvent{book: &b, bookAskDepth: 1, bookBidDepth: bidDepth}); err != nil {
			t.Fatal(err)
		}
	}
	reduce("69400", 5) // the stop
	reduce("69400", 5)
	h.advance(time.Second)
	reduce("72100", 5) // the target
	reduce("72100", 5)
	h.advance(registryRetry + time.Second)
	reduce("69400", 5)
	h.want(0, 0, "stop:sellable_unproven:", "target:sellable_unproven:")
	if h.registryReads() != 0 || len(h.markers()) != 0 {
		t.Fatalf("registry reads %d, journal %v", h.registryReads(), h.markers())
	}
	// A new KST day writes the legs again, still without a request.
	h.setClock(krLiveStart.Add(24 * time.Hour))
	reduce("69400", 5)
	h.want(0, 0, "stop:sellable_unproven:", "target:sellable_unproven:", "stop:sellable_unproven:")
}

func krRowClone(t *testing.T, row planRowV2) planRowV2 {
	t.Helper()
	data, err := json.Marshal(row)
	if err != nil {
		t.Fatal(err)
	}
	var out planRowV2
	if err := json.Unmarshal(data, &out); err != nil {
		t.Fatal(err)
	}
	return out
}

// Only a stored, active, short-horizon live row for KRX regular session compiles in a
// live run, and a live row never compiles in a mock run.
func TestKRLiveRunsOnlyLiveRowsForKRXRegular(t *testing.T) {
	base := levelV3LivePlan(t).row
	if _, ok := compileV3LevelPlanFor(krRowClone(t, base), true); !ok {
		t.Fatal("the live row does not compile")
	}
	if _, ok := compileV3LevelPlanFor(krRowClone(t, base), false); ok {
		t.Fatal("a mock run compiled a live row")
	}
	for name, edit := range map[string]func(*planRowV2){
		"mock account":        func(r *planRowV2) { r.AccountType, r.MockOnly = "mock", true },
		"mock only flag":      func(r *planRowV2) { r.MockOnly = true },
		"demo account":        func(r *planRowV2) { r.AccountType = "demo" },
		"shadow account":      func(r *planRowV2) { r.AccountType = "shadow" },
		"watch row":           func(r *planRowV2) { r.State = "watch" },
		"derived":             func(r *planRowV2) { r.V2Source = "derived" },
		"long horizon":        func(r *planRowV2) { r.Horizon = "long" },
		"NXT venue":           func(r *planRowV2) { r.Venue, r.Trigger.Params["venue"] = "NXT", "NXT" },
		"NXT session":         func(r *planRowV2) { r.Session, r.Trigger.Params["session"] = "nxt_pre", "nxt_pre" },
		"US dollars":          func(r *planRowV2) { r.QuoteCurrency = "USD" },
		"no expiry":           func(r *planRowV2) { r.Expiry = nil },
		"no trigger":          func(r *planRowV2) { r.Trigger = nil },
		"no order price":      func(r *planRowV2) { r.OrderPrice = nil },
		"no quote age":        func(r *planRowV2) { delete(r.Trigger.Params, "max_quote_age_seconds") },
		"zero quote age":      func(r *planRowV2) { r.Trigger.Params["max_quote_age_seconds"] = "0" },
		"other trigger":       func(r *planRowV2) { r.Trigger.Kind = "price_at_or_below" },
		"other order price":   func(r *planRowV2) { r.OrderPrice.Method = "limit_zone" },
		"trigger above entry": func(r *planRowV2) { r.Trigger.Params["price"] = "70100" },
		"entry above ceiling": func(r *planRowV2) { r.OrderPrice.LowerBound = "70300" },
		"fractional quantity": func(r *planRowV2) { q := "1.5"; r.Quantity = &q },
		"no quantity":         func(r *planRowV2) { r.Quantity = nil },
		"other side":          func(r *planRowV2) { r.Side = "sell" },
	} {
		t.Run(name, func(t *testing.T) {
			row := krRowClone(t, base)
			edit(&row)
			if _, ok := compileV3LevelPlanFor(row, true); ok {
				t.Fatal("compiled")
			}
		})
	}
}

// krLiveRun is a live run wired as runLevelPlan wires it: plans over HTTP, books over
// Redis, the registry over HTTP and AT's two routes, on a clock the test controls.
type krLiveRun struct {
	t       *testing.T
	at      *krLiveAT
	reg     *fakeRegistry
	gate    *registryGate
	mini    *miniredis.Miniredis
	plans   string
	journal string
	now     time.Time
	out     lockedBuffer
	warn    lockedBuffer
}

func newKRLiveRun(t *testing.T, row planRowV2) *krLiveRun {
	t.Helper()
	r := &krLiveRun{t: t, journal: t.TempDir(), now: krLiveStart, mini: miniredis.RunT(t)}
	r.at = newKRLiveAT(t, r.journal, r.now)
	var url string
	r.reg, url = newFakeRegistry(t, stageLive)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if req.URL.Path != levelPlansPath || req.URL.RawQuery != "market=kr" || req.Header.Get(levelPlansTokenHeader) != "plans-token" {
			t.Errorf("unexpected plans request %s", req.URL)
		}
		_ = json.NewEncoder(w).Encode(plansResponseV2{Success: true, Market: "kr", SchemaVersion: levelPlansSchema,
			BatchID: row.BatchID, PlanCount: 1, Plans: []planRowV2{row}})
	}))
	t.Cleanup(srv.Close)
	r.plans = srv.URL + levelPlansPath
	t.Setenv("STRATRUN_TEST_PLANS_TOKEN", "plans-token")
	t.Setenv("STRATRUN_TEST_E1_TOKEN", "gateway-token")
	r.gate = testRegistryGate(t, url, "live")
	return r
}

func (r *krLiveRun) start() (stop func()) {
	r.t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- runLevelPlan(ctx, options{mode: "live", confirm: true, allowLive: true, gate: r.gate,
			redisURL: "redis://" + r.mini.Addr(), plansURL: r.plans, registryTokenEnv: "STRATRUN_TEST_PLANS_TOKEN",
			plansRefresh: time.Hour, gateway: r.at.url + levelChildrenPath, gatewayTokenEnv: "STRATRUN_TEST_E1_TOKEN",
			journal: r.journal, maxAge: 3 * time.Second, clock: func() time.Time { return r.now }}, nil, &r.out, &r.warn)
	}()
	return func() {
		cancel()
		if err := <-done; !errors.Is(err, context.Canceled) {
			r.t.Errorf("run ended: %v", err)
		}
	}
}

func (r *krLiveRun) publish(venue string, ask int64) {
	r.t.Helper()
	s := bookfeed.Snapshot{Symbol: krLiveSymbol, Exchange: r.now, Received: r.now, Source: "ws", Venue: venue}
	for i := range int64(5) {
		s.Bids[i].Price, s.Bids[i].Qty = ask-100-100*i, 20
		s.Asks[i].Price, s.Asks[i].Qty = ask+100*i, 20
	}
	var fields []string
	for key, value := range s.Values() {
		fields = append(fields, key, value.(string))
	}
	if _, err := r.mini.XAdd("book:kis:"+krLiveSymbol, "*", fields); err != nil {
		r.t.Error(err)
	}
}

// until publishes a quote every 20 ms until ok holds.
func (r *krLiveRun) until(what string, venue string, ask int64, ok func() bool) {
	r.t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !ok() {
		if time.Now().After(deadline) {
			r.t.Fatalf("no %s; output %s; warnings %s", what, r.out.String(), r.warn.String())
		}
		r.publish(venue, ask)
		time.Sleep(20 * time.Millisecond)
	}
}

func (r *krLiveRun) counts() (issues, children int) {
	i, c := r.at.requests()
	return len(i), len(c)
}

func TestKRLiveRunSendsOneChildAcrossQuotesAndRestart(t *testing.T) {
	row := levelV3LivePlan(t).row
	r := newKRLiveRun(t, row)
	stop := r.start()
	defer func() { stop() }()

	// An NXT book for the symbol shares its stream and fires nothing.
	for range 15 {
		r.publish(bookfeed.VenueNXT, 70000)
		time.Sleep(20 * time.Millisecond)
	}
	if issues, children := r.counts(); issues != 0 || children != 0 {
		t.Fatalf("an NXT book fired: issues %d children %d", issues, children)
	}
	// The KRX quote that meets the plan fires once.
	r.until("child", "", 70000, func() bool { _, c := r.counts(); return c == 1 })
	for range 20 {
		r.publish("", 70000)
	}
	time.Sleep(200 * time.Millisecond)
	seen := r.at.snapshot()
	key := "lps:" + krLiveID(krLiveDay1)
	if len(seen.issues) != 1 || seen.issues[0] != "{}" || len(seen.children) != 1 || seen.children[0] != krLiveChild(krLiveDay1, 1, 70000) ||
		seen.childHeaders[0].Get(e1.ConfirmHeader) != key || !seen.journaled[0] {
		t.Fatalf("issues %q children %q journaled %v; warnings %s", seen.issues, seen.children, seen.journaled, r.warn.String())
	}
	if got := strings.TrimSpace(r.out.String()); got != "" {
		t.Fatalf("an accepted entry wrote %s", got)
	}
	if _, err := os.Stat(filepath.Join(r.journal, key)); err != nil {
		t.Fatalf("no reservation: %v", err)
	}

	// A restarted run shares the journal: AT answers with the same intent, nothing is POSTed.
	stop()
	stop = r.start()
	r.until("second ask", "", 70000, func() bool { i, _ := r.counts(); return i >= 2 })
	for range 20 {
		r.publish("", 70000)
	}
	time.Sleep(200 * time.Millisecond)
	if _, children := r.counts(); children != 1 {
		t.Fatalf("restart sent %d children", children)
	}
}

func TestKRLiveRunRefusedByTheRegistryMakesNoRequest(t *testing.T) {
	row := levelV3LivePlan(t).row
	r := newKRLiveRun(t, row)
	r.reg.set(func(f *fakeRegistry) { f.stage = "paused" })
	stop := r.start()
	defer stop()
	r.until("refusal", "", 70000, func() bool {
		return strings.Contains(r.out.String(), `"outcome":"`+reasonStageChanged+`"`)
	})
	if issues, children := r.counts(); issues != 0 || children != 0 {
		t.Fatalf("issues %d children %d", issues, children)
	}
	entries, err := os.ReadDir(r.journal)
	if err != nil || len(entries) != 0 {
		t.Fatalf("journal %v %v", entries, err)
	}
}

func TestKRLiveStartRefusals(t *testing.T) {
	var hits int
	var mu sync.Mutex
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		mu.Lock()
		hits++
		mu.Unlock()
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer srv.Close()
	t.Setenv("STRATRUN_TEST_REGISTRY_TOKEN", testRegistryToken)
	t.Setenv("STRATRUN_TEST_PLANS_TOKEN", "plans-token")
	journal := t.TempDir()
	full := func() map[string]string {
		return map[string]string{
			"-strategy": "level_plan", "-mode": "live", "-confirm": "", "-allow-live": "",
			"-redis": "redis://127.0.0.1:1", "-level-plans-url": srv.URL + levelPlansPath, "-registry-token-env": "STRATRUN_TEST_PLANS_TOKEN",
			"-strategy-registry-url": srv.URL + strategyRegistryPath, "-strategy-registry-token-env": "STRATRUN_TEST_REGISTRY_TOKEN",
			"-strategy-id": testRegistryID, "-gateway-url": srv.URL + levelChildrenPath, "-gateway-token-env": "STRATRUN_TEST_REGISTRY_TOKEN",
			"-journal-dir": journal,
		}
	}
	for name, c := range map[string]struct {
		edit func(map[string]string)
		want string
	}{
		"no allow-live": {func(m map[string]string) { delete(m, "-allow-live") }, "level_plan live requires -allow-live"},
		"no confirm":    {func(m map[string]string) { delete(m, "-confirm") }, "level_plan live requires -confirm"},
		"no registry flags": {func(m map[string]string) {
			delete(m, "-strategy-registry-url")
			delete(m, "-strategy-registry-token-env")
			delete(m, "-strategy-id")
		}, "level_plan live requires -allow-live and the strategy registry"},
		"no registry url":          {func(m map[string]string) { delete(m, "-strategy-registry-url") }, "strategy registry requires"},
		"no strategy id":           {func(m map[string]string) { delete(m, "-strategy-id") }, "strategy registry requires"},
		"no registry token":        {func(m map[string]string) { delete(m, "-strategy-registry-token-env") }, "strategy registry requires"},
		"no redis":                 {func(m map[string]string) { delete(m, "-redis") }, "level_plan live requires -confirm, Redis"},
		"no plans url":             {func(m map[string]string) { delete(m, "-level-plans-url") }, "level_plan requires one level plan source"},
		"no journal":               {func(m map[string]string) { delete(m, "-journal-dir") }, "shared journal directory"},
		"journal is not a dir":     {func(m map[string]string) { m["-journal-dir"] = filepath.Join(journal, "missing") }, "existing journal directory"},
		"gateway on a remote host": {func(m map[string]string) { m["-gateway-url"] = "https://example.com" + levelChildrenPath }, "loopback E1 children URL"},
		"gateway on another path":  {func(m map[string]string) { m["-gateway-url"] = srv.URL + "/execution-intents" }, "loopback E1 children URL"},
		"no gateway token":         {func(m map[string]string) { m["-gateway-token-env"] = "STRATRUN_TEST_UNSET" }, "loopback E1 children URL"},
		"allow-live without live":  {func(m map[string]string) { m["-mode"] = "shadow" }, "level_plan requires one level plan source"},
		"live with a mandate":      {func(m map[string]string) { m["-mandate"] = "mandate.json" }, "level_plan requires one level plan source"},
		"live with an account cap": {func(m map[string]string) { m["-account-limit-krw"] = "1000000" }, "level_plan requires one level plan source"},
	} {
		t.Run(name, func(t *testing.T) {
			args := full()
			c.edit(args)
			var argv []string
			for _, flag := range []string{"-strategy", "-mode", "-confirm", "-allow-live", "-redis", "-level-plans-url", "-registry-token-env",
				"-strategy-registry-url", "-strategy-registry-token-env", "-strategy-id", "-gateway-url", "-gateway-token-env", "-journal-dir",
				"-mandate", "-account-limit-krw"} {
				value, ok := args[flag]
				if !ok {
					continue
				}
				argv = append(argv, flag)
				if value != "" {
					argv = append(argv, value)
				}
			}
			var out, errOut bytes.Buffer
			mu.Lock()
			before := hits
			mu.Unlock()
			// A run that wrongly starts would wait on Redis for ever: bound it.
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			rc := Run(ctx, argv, strings.NewReader(""), &out, &errOut)
			mu.Lock()
			after := hits
			mu.Unlock()
			if rc != 1 || !strings.Contains(errOut.String(), c.want) || out.Len() != 0 || after != before {
				t.Fatalf("rc %d, output %q, error %q (want %q), requests %d", rc, out.String(), errOut.String(), c.want, after-before)
			}
		})
	}
}
