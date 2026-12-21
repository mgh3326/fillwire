package bracketexec

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/mgh3326/fillwire/internal/bookfeed"
	"github.com/mgh3326/fillwire/internal/bracketjournal"
	"github.com/mgh3326/fillwire/internal/bracketplan"
	"github.com/mgh3326/fillwire/internal/kismockedge"
	"github.com/mgh3326/fillwire/internal/kismockread"
	"github.com/mgh3326/fillwire/internal/kismockws"
	"github.com/mgh3326/fillwire/internal/kisread"
	"github.com/mgh3326/fillwire/internal/marketminute"
)

// memoryJournal keeps the constraints the Postgres schema enforces.
type memoryJournal struct {
	claimed  func() // runs while a claim commits
	now      func() time.Time
	plans    map[bracketjournal.PlanKey]bool
	snapshot bracketjournal.Snapshot
}

func (j *memoryJournal) Load(context.Context) (bracketjournal.Snapshot, error) {
	out := bracketjournal.Snapshot{Claims: slices.Clone(j.snapshot.Claims), Events: slices.Clone(j.snapshot.Events)}
	for plan := range j.plans {
		out.Plans = append(out.Plans, plan)
	}
	for i := range out.Claims {
		out.Claims[i].Outcomes = slices.Clone(out.Claims[i].Outcomes)
	}
	return out, nil
}

func (j *memoryJournal) RecordPlan(_ context.Context, key bracketjournal.PlanKey, _ string) error {
	if j.plans[key] {
		return bracketjournal.ErrPlanSeen
	}
	j.plans[key] = true
	return nil
}

func (j *memoryJournal) RecordEvent(_ context.Context, key bracketjournal.PlanKey, kind bracketjournal.EventKind, _ json.RawMessage, _ time.Time) error {
	event := bracketjournal.EventRecord{Plan: key, Kind: kind}
	if !slices.Contains(j.snapshot.Events, event) {
		j.snapshot.Events = append(j.snapshot.Events, event)
	}
	return nil
}

func (j *memoryJournal) insert(key bracketjournal.ClaimKey, payload json.RawMessage, target uuid.UUID) (bracketjournal.Claim, error) {
	if !j.plans[key.Plan] {
		return bracketjournal.Claim{}, errors.New("claim without a recorded plan")
	}
	for _, c := range j.snapshot.Claims {
		if c.Key == key {
			return bracketjournal.Claim{}, bracketjournal.ErrDuplicateClaim
		}
	}
	if j.claimed != nil {
		j.claimed()
	}
	claim := bracketjournal.Claim{ID: uuid.New(), ClientOrderID: key.ClientOrderID()}
	j.snapshot.Claims = append(j.snapshot.Claims, bracketjournal.ClaimRecord{ID: claim.ID, Key: key,
		ClientOrderID: claim.ClientOrderID, Payload: payload, ClaimedAt: j.now(), CancelTarget: target})
	return claim, nil
}

func (j *memoryJournal) InsertClaim(_ context.Context, key bracketjournal.ClaimKey, payload json.RawMessage) (bracketjournal.Claim, error) {
	return j.insert(key, payload, uuid.Nil)
}

func (j *memoryJournal) InsertCancelClaim(_ context.Context, plan bracketjournal.PlanKey, seq int64, target uuid.UUID, payload json.RawMessage) (bracketjournal.Claim, error) {
	return j.insert(bracketjournal.ClaimKey{Plan: plan, Leg: bracketjournal.Cancel, Sequence: seq}, payload, target)
}

func (j *memoryJournal) AppendOutcome(ctx context.Context, o bracketjournal.Outcome) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if (o.FilledQty == nil) != (o.AvgPrice == nil) || (o.FilledQty != nil && o.BrokerOrderID == nil) ||
		((o.Kind == bracketjournal.Filled || o.Kind == bracketjournal.Partial) && o.FilledQty == nil) {
		return fmt.Errorf("outcome violates the schema: %+v", o)
	}
	for i := range j.snapshot.Claims {
		if j.snapshot.Claims[i].ID == o.ClaimID {
			j.snapshot.Claims[i].Outcomes = append(j.snapshot.Claims[i].Outcomes, o)
			return nil
		}
	}
	return errors.New("outcome without a claim")
}

// exchange is KIS VTS behind the real HTTP broker and the real row parser.
type exchange struct {
	t      *testing.T
	now    func() time.Time
	orders []*exchangeOrder
	posts  []string // "buy 10@71000", "cancel 2", in arrival order
	// reply, when set, answers a POST instead of the exchange. placed says
	// whether the order still reached the book.
	reply     func(post string) (status int, body string, placed bool)
	readError error
	hidden    bool                // history returns no rows
	read      func(number string) // runs before each history answer
	extra     []map[string]string // foreign history rows
}

type exchangeOrder struct {
	number              string
	at                  time.Time
	symbol, side        string
	qty, price, filled  int64
	amount              int64
	cancelled, finished bool
}

func (x *exchange) RoundTrip(request *http.Request) (*http.Response, error) {
	if request.Method != http.MethodPost {
		x.t.Errorf("unexpected %s %s", request.Method, request.URL.Path)
	}
	var body map[string]string
	if err := json.NewDecoder(request.Body).Decode(&body); err != nil {
		return nil, err
	}
	qty, _ := strconv.ParseInt(body["ORD_QTY"], 10, 64)
	price, _ := strconv.ParseInt(body["ORD_UNPR"], 10, 64)
	var post string
	var apply func() string
	switch request.Header.Get("tr_id") {
	case "VTTC0012U", "VTTC0011U":
		side := map[string]string{"VTTC0012U": "buy", "VTTC0011U": "sell"}[request.Header.Get("tr_id")]
		post = fmt.Sprintf("%s %d@%d", side, qty, price)
		apply = func() string {
			number := fmt.Sprintf("%010d", len(x.orders)+1)
			x.orders = append(x.orders, &exchangeOrder{number: number, at: x.now(), symbol: body["PDNO"], side: side, qty: qty, price: price})
			return `{"rt_cd":"0","msg_cd":"40600000","output":{"ODNO":"` + number + `","KRX_FWDG_ORD_ORGNO":"00950"}}`
		}
	case "VTTC0013U":
		number, _ := strconv.Atoi(body["ORGN_ODNO"])
		post = fmt.Sprintf("cancel %d", number)
		if body["KRX_FWDG_ORD_ORGNO"] != "00950" || len(body["ORGN_ODNO"]) != 10 {
			x.t.Errorf("cancel lost the broker's order identity: %v", body)
		}
		apply = func() string {
			o := x.orders[number-1]
			if o.finished || qty > o.qty-o.filled {
				return `{"rt_cd":"7","msg_cd":"40330000","msg1":"정정취소 가능수량 초과"}`
			}
			o.cancelled, o.finished = true, true
			return `{"rt_cd":"0","msg_cd":"40630000","output":{"ODNO":"0000009999"}}`
		}
	default:
		x.t.Errorf("unexpected transaction %s", request.Header.Get("tr_id"))
		return nil, errors.New("unexpected transaction")
	}
	x.posts = append(x.posts, post)
	status, answer, placed := http.StatusOK, "", true
	if x.reply != nil {
		status, answer, placed = x.reply(post)
	}
	if placed {
		if normal := apply(); answer == "" {
			answer = normal
		}
	}
	if status == 0 {
		return nil, errors.New("connection reset")
	}
	return &http.Response{StatusCode: status, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(answer)), Request: request}, nil
}

func (x *exchange) ReadPage(_ context.Context, path, tr string, query map[string]string, _ bool, out any) (string, error) {
	if path != "/uapi/domestic-stock/v1/trading/inquire-daily-ccld" || tr != "VTTC0081R" {
		x.t.Errorf("unexpected read %s %s", path, tr)
	}
	if x.read != nil {
		x.read(query["ODNO"])
	}
	if x.readError != nil {
		return "", x.readError
	}
	rows := slices.Clone(x.extra)
	for _, o := range x.orders {
		code := map[string]string{"buy": "02", "sell": "01"}[o.side]
		if x.hidden || day(o.at) != query["INQR_STRT_DT"] || o.symbol != query["PDNO"] || code != query["SLL_BUY_DVSN_CD"] ||
			query["ODNO"] != "" && query["ODNO"] != o.number {
			continue
		}
		row := map[string]string{"odno": o.number, "orgn_odno": "", "ord_gno_brno": "00950", "ord_dt": day(o.at), "ord_tmd": o.at.In(bookfeed.KST).Format("150405"),
			"pdno": o.symbol, "sll_buy_dvsn_cd": code, "ord_qty": strconv.FormatInt(o.qty, 10), "ord_unpr": strconv.FormatInt(o.price, 10),
			"tot_ccld_qty": strconv.FormatInt(o.filled, 10), "tot_ccld_amt": strconv.FormatInt(o.amount, 10), "avg_prvs": "0",
			"rmn_qty": strconv.FormatInt(o.qty-o.filled, 10), "cncl_yn": "N", "cncl_cfrm_qty": "0", "rjct_qty": "0"}
		if o.cancelled {
			row["cncl_yn"], row["cncl_cfrm_qty"], row["rmn_qty"] = "Y", strconv.FormatInt(o.qty-o.filled, 10), "0"
		}
		rows = append(rows, row)
	}
	raw, err := json.Marshal(map[string]any{"rt_cd": "0", "ctx_area_nk100": "   ", "output1": rows})
	if err != nil {
		return "", err
	}
	return "D", json.Unmarshal(raw, out)
}

func (x *exchange) fill(number int, qty, price int64) kismockws.Fill {
	o := x.orders[number-1]
	if o.finished || o.filled+qty > o.qty {
		x.t.Fatalf("fixture fills order %d beyond its open quantity: %+v", number, o)
	}
	o.filled += qty
	o.amount += qty * price
	o.finished = o.filled == o.qty
	return kismockws.Fill{OrderNo: o.number, Symbol: o.symbol, Side: o.side, Qty: strconv.FormatInt(qty, 10), Price: strconv.FormatInt(price, 10)}
}

type cachedToken struct{}

func (cachedToken) Load(context.Context, kismockread.Config) (string, string) {
	return "fixture-token", ""
}

type harness struct {
	t        *testing.T
	now      time.Time
	plans    []bracketplan.Plan
	plansErr error
	book     bookfeed.Snapshot
	hasBook  bool
	stream   []bookfeed.Snapshot // every book; the stream id is its index
	journal  *memoryJournal
	exchange *exchange
	log      bytes.Buffer
	autoStop bool
	runner   *Runner
}

func newHarness(t *testing.T, start time.Time, autoStop bool) *harness {
	h := &harness{t: t, now: start, plans: []bracketplan.Plan{wirePlan()}, autoStop: autoStop}
	clock := func() time.Time { return h.now }
	h.journal = &memoryJournal{now: clock, plans: map[bracketjournal.PlanKey]bool{}}
	h.exchange = &exchange{t: t, now: clock}
	h.restart()
	return h
}

// restart drops all process state and keeps the journal and the exchange.
func (h *harness) restart() {
	calendar, err := marketminute.LoadCalendar([]byte(`{"kr_closed":["2026-12-25"]}`))
	if err != nil {
		h.t.Fatal(err)
	}
	h.runner = NewRunner(Config{
		Plans:   func(context.Context) ([]bracketplan.Plan, error) { return h.plans, h.plansErr },
		Journal: h.journal,
		Book:    func(context.Context, string) (bookfeed.Snapshot, bool, error) { return h.book, h.hasBook, nil },
		Books: func(_ context.Context, _, id string, limit int64) ([]bookfeed.Snapshot, string, bool, error) {
			from, err := strconv.Atoi(id)
			if err != nil {
				return nil, id, false, err
			}
			end := min(len(h.stream), from+int(limit))
			return h.stream[from:end], strconv.Itoa(end), end-from == int(limit), nil
		},
		BookStart: func(_ context.Context, _ string, since time.Time) (string, error) {
			from := slices.IndexFunc(h.stream, func(s bookfeed.Snapshot) bool { return !s.Received.Before(since) })
			if from < 0 {
				from = len(h.stream)
			}
			return strconv.Itoa(from), nil
		},
		Broker: kismockedge.KISMockBroker{Transport: h.exchange, Tokens: cachedToken{}, LoadConfig: func() (kismockread.Config, string) {
			return kismockread.Config{BaseURL: kismockread.MockBaseURL, AppKey: "fixture-key", AppSecret: "fixture-secret",
				AccountNo: "12345678-01", Timeout: time.Second}, ""
		}},
		Orders: NewOrderReader(h.exchange, "12345678", "01"), Calendar: calendar, AutoStop: h.autoStop,
		Logger: slog.New(slog.NewTextHandler(&h.log, nil)), Now: func() time.Time { return h.now },
		Sleep: func(_ context.Context, d time.Duration) error { h.now = h.now.Add(max(d, 0)); return nil },
	})
	h.runner.SetFeed(true)
}

func (h *harness) setBook(bid, ask int64) {
	h.book = bookfeed.Snapshot{Symbol: "005930", Exchange: h.now, Received: h.now, Source: "ws"}
	for i := range int64(5) {
		h.book.Bids[i].Price, h.book.Bids[i].Qty = bid-100*i, 10
		h.book.Asks[i].Price, h.book.Asks[i].Qty = ask+100*i, 10
	}
	h.hasBook = true
	h.stream = append(h.stream, h.book)
}

// passes runs n passes two seconds apart.
func (h *harness) passes(n int) {
	h.t.Helper()
	for range n {
		if err := h.runner.Pass(h.t.Context()); err != nil {
			h.t.Fatal(err)
		}
		h.now = h.now.Add(2 * time.Second)
	}
}

func (h *harness) wantPosts(expected ...string) {
	h.t.Helper()
	if !slices.Equal(h.exchange.posts, expected) {
		h.t.Fatalf("broker received %q, want %q\n%s", h.exchange.posts, expected, &h.log)
	}
	if claims := len(h.journal.snapshot.Claims); claims != len(expected) {
		h.t.Fatalf("%d claims for %d POSTs", claims, len(expected))
	}
}

func TestReplayEntryFillTargetStop(t *testing.T) {
	for _, restart := range []bool{false, true} {
		t.Run(fmt.Sprintf("restart every step=%t", restart), func(t *testing.T) {
			file, err := os.Open("testdata/replay.jsonl")
			if err != nil {
				t.Fatal(err)
			}
			defer file.Close()
			h := newHarness(t, at("09:59:40"), true)
			lines := bufio.NewScanner(file)
			for lines.Scan() {
				var step struct {
					At   time.Time
					Book map[string]any
					Fill *struct {
						Order      int
						Qty, Price int64
						Notice     *bool
					}
				}
				if err := json.Unmarshal(lines.Bytes(), &step); err != nil {
					t.Fatal(err)
				}
				for h.now.Before(step.At) {
					h.passes(1)
				}
				if restart {
					h.restart()
				}
				if step.Book != nil {
					if h.book, err = bookfeed.Decode(step.Book); err != nil {
						t.Fatal(err)
					}
					h.hasBook = true
					h.stream = append(h.stream, h.book)
				}
				if step.Fill != nil {
					fill := h.exchange.fill(step.Fill.Order, step.Fill.Qty, step.Fill.Price)
					if step.Fill.Notice == nil || *step.Fill.Notice {
						h.runner.OnFill(fill)
					}
				}
			}
			h.passes(10)
			h.wantPosts("buy 10@71000", "sell 10@75000", "cancel 2", "sell 7@69000", "cancel 3", "sell 7@68900")
			all, err := episodes(h.journal.snapshot)
			if err != nil || len(all) != 1 || all[0].Position() != 0 || !all[0].Latched {
				t.Fatalf("final episode %+v: %v", all, err)
			}
			var statuses []string
			for _, o := range all[0].Orders {
				statuses = append(statuses, fmt.Sprintf("%s/%d %s %d", o.Leg, o.Seq, o.Status, o.Filled))
			}
			if want := []string{"entry/0 filled 10", "target/0 cancelled 3", "cancel/0 cancelled 0",
				"stop/0 cancelled 0", "cancel/1 cancelled 0", "stop/1 filled 7"}; !slices.Equal(statuses, want) {
				t.Fatalf("final orders %q, want %q", statuses, want)
			}
		})
	}
}

func TestFillNoticeAloneNeverCountsAsAFill(t *testing.T) {
	h := newHarness(t, at("10:00:00"), true)
	h.setBook(70900, 71000)
	h.passes(1)
	h.wantPosts("buy 10@71000")
	h.runner.OnFill(kismockws.Fill{OrderNo: "0000000001", Symbol: "005930", Side: "buy", Qty: "10", Price: "71000"})
	h.passes(5) // the broker's history still shows no fill
	h.wantPosts("buy 10@71000")
}

func TestUncertainSendIsNeverRepeated(t *testing.T) {
	for _, tc := range []struct {
		name   string
		status int
		body   string
	}{{"connection lost", 0, ""}, {"server error", 500, "{}"}, {"success without an order number", 200, `{"rt_cd":"0","output":{}}`}} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t, at("10:00:00"), true)
			h.setBook(70900, 71000)
			h.exchange.reply = func(string) (int, string, bool) { return tc.status, tc.body, true }
			h.exchange.hidden = true
			h.passes(1)
			h.exchange.reply = nil
			for range 20 {
				h.setBook(70900, 71000)
				h.passes(1)
			}
			h.restart()
			h.setBook(68000, 68100)
			h.passes(5)
			h.wantPosts("buy 10@71000")

			// A matching history row alone proves nothing. The operator names
			// the order, and the readback then confirms it.
			h.exchange.hidden = false
			h.exchange.fill(1, 10, 71000)
			h.setBook(72000, 72100)
			h.passes(8)
			h.wantPosts("buy 10@71000")
			claim := h.journal.snapshot.Claims[0].ID
			if err := h.runner.Resolve(t.Context(), claim, "2"); err == nil {
				t.Fatal("a missing order number was accepted")
			}
			if err := h.runner.Resolve(t.Context(), claim, "1"); err != nil {
				t.Fatal(err)
			}
			if err := h.runner.Resolve(t.Context(), claim, "1"); err == nil {
				t.Fatal("a resolved claim was resolved again")
			}
			h.setBook(72000, 72100)
			h.passes(8)
			h.wantPosts("buy 10@71000", "sell 10@75000")
		})
	}

	t.Run("a lone foreign order with the same terms is never adopted", func(t *testing.T) {
		h := newHarness(t, at("10:00:00"), true)
		h.setBook(70900, 71000)
		h.exchange.reply = func(string) (int, string, bool) { return 0, "", false } // never reached KIS
		h.passes(1)
		h.exchange.reply = nil
		h.exchange.orders = append(h.exchange.orders, &exchangeOrder{number: "0000000001", at: h.now, symbol: "005930",
			side: "buy", qty: 10, price: 71000, filled: 10, amount: 710000, finished: true})
		h.passes(10)
		h.wantPosts("buy 10@71000")
		if got := h.journal.snapshot.Claims[0].Outcomes; len(got) != 1 {
			t.Fatalf("foreign order changed the claim: %+v", got)
		}
	})
}

func TestUncertainCancelBlocksUntilTheOrderCloses(t *testing.T) {
	h := newHarness(t, at("10:00:00"), true)
	h.setBook(70900, 71000)
	h.passes(1)
	h.exchange.fill(1, 10, 71000)
	h.passes(6)
	h.exchange.reply = func(string) (int, string, bool) { return 0, "", false }
	h.setBook(68900, 69000)
	h.passes(2)
	h.exchange.reply = nil
	for range 10 {
		h.setBook(68900, 69000)
		h.passes(1)
	}
	h.wantPosts("buy 10@71000", "sell 10@75000", "cancel 2")
	h.exchange.orders[1].cancelled, h.exchange.orders[1].finished = true, true
	h.setBook(68900, 69000)
	h.passes(2)
	h.wantPosts("buy 10@71000", "sell 10@75000", "cancel 2", "sell 10@68900")
}

func TestRefusedOrderIsTerminalAndNotRepeated(t *testing.T) {
	h := newHarness(t, at("10:00:00"), true)
	h.exchange.reply = func(string) (int, string, bool) { return 200, `{"rt_cd":"1","msg_cd":"40310000"}`, false }
	for range 5 {
		h.setBook(70900, 71000)
		h.passes(1)
	}
	h.wantPosts("buy 10@71000")
	if outcomes := h.journal.snapshot.Claims[0].Outcomes; len(outcomes) != 1 || outcomes[0].Kind != rejected {
		t.Fatalf("refused entry outcomes %+v", outcomes)
	}
}

func TestCredentialAndRateRefusalsAbortTheRun(t *testing.T) {
	for _, status := range []int{401, 403, 429} {
		t.Run(fmt.Sprint("send ", status), func(t *testing.T) {
			h := newHarness(t, at("10:00:00"), true)
			h.setBook(70900, 71000)
			h.exchange.reply = func(string) (int, string, bool) { return status, `{"rt_cd":"1","msg_cd":"EGW00123"}`, false }
			if err := h.runner.Run(t.Context(), nil); !errors.Is(err, ErrAborted) {
				t.Fatalf("run ended with %v", err)
			}
			h.wantPosts("buy 10@71000")
			if got := h.journal.snapshot.Claims[0].Outcomes; len(got) != 1 || got[0].Kind != uncertain {
				t.Fatalf("aborted send outcomes %+v", got)
			}
		})
		t.Run(fmt.Sprint("read ", status), func(t *testing.T) {
			h := newHarness(t, at("10:00:00"), true)
			h.setBook(70900, 71000)
			h.passes(1)
			h.exchange.readError = &kisread.HTTPError{Status: status}
			if err := h.runner.Pass(t.Context()); !errors.Is(err, ErrAborted) {
				t.Fatalf("pass ended with %v", err)
			}
		})
	}
}

func TestAutoStopOffSendsNoStop(t *testing.T) {
	h := newHarness(t, at("10:00:00"), false)
	h.setBook(70900, 71000)
	h.passes(1)
	h.exchange.fill(1, 10, 71000)
	h.passes(6)
	for range 10 {
		h.setBook(68000, 68100)
		h.passes(1)
	}
	h.wantPosts("buy 10@71000", "sell 10@75000")
	if got := strings.Count(h.log.String(), "event=stop_triggered_manual"); got != 1 {
		t.Fatalf("manual stop logged %d times", got)
	}
}

func TestDayTargetIsReplacedNextSession(t *testing.T) {
	h := newHarness(t, at("15:00:00"), true)
	h.setBook(70900, 71000)
	h.passes(1)
	h.exchange.fill(1, 10, 71000)
	h.passes(6)
	h.exchange.fill(2, 4, 75000)
	h.passes(6)
	h.plans = nil // the plan is cancelled overnight; the exit keeps running
	h.now = at("09:00:01").AddDate(0, 0, 1)
	h.restart()
	h.passes(6)
	h.wantPosts("buy 10@71000", "sell 10@75000", "sell 6@75000")
	ids := map[string]bool{}
	for _, c := range h.journal.snapshot.Claims {
		ids[c.ClientOrderID] = true
	}
	if len(ids) != 3 {
		t.Fatal("the replacement target reused a client order ID")
	}
}

func TestCancelledAndSupersededPlans(t *testing.T) {
	t.Run("cancelled before the entry", func(t *testing.T) {
		h := newHarness(t, at("10:00:00"), true)
		h.passes(1)
		h.plans = nil
		h.setBook(70900, 71000)
		h.passes(2)
		h.wantPosts()
	})
	t.Run("cancelled with a working entry", func(t *testing.T) {
		h := newHarness(t, at("10:00:00"), true)
		h.setBook(70900, 71000)
		h.passes(1)
		h.plans = nil
		h.passes(5)
		h.wantPosts("buy 10@71000", "cancel 1")
	})
	t.Run("unreadable plan list cancels and starts nothing", func(t *testing.T) {
		h := newHarness(t, at("10:00:00"), true)
		h.setBook(70900, 71000)
		h.passes(1)
		h.plans, h.plansErr = nil, errors.New("fixture outage")
		h.passes(5)
		h.wantPosts("buy 10@71000")
	})
	t.Run("new version waits for the old entry to close", func(t *testing.T) {
		h := newHarness(t, at("10:00:00"), true)
		h.setBook(70900, 71000)
		h.passes(1)
		h.plans[0].Version, h.plans[0].Quantity = 2, "5"
		h.setBook(70900, 71000)
		h.passes(1)
		h.wantPosts("buy 10@71000", "cancel 1")
		h.setBook(70900, 71000)
		h.passes(2)
		h.wantPosts("buy 10@71000", "cancel 1", "buy 5@71000")
	})
	t.Run("new version never buys on top of a fill", func(t *testing.T) {
		h := newHarness(t, at("10:00:00"), true)
		h.setBook(70900, 71000)
		h.passes(1)
		h.exchange.fill(1, 10, 71000)
		h.passes(6)
		h.plans[0].Version = 2
		for range 5 {
			h.setBook(70900, 71000)
			h.passes(1)
		}
		h.wantPosts("buy 10@71000", "sell 10@75000")
	})
}

func TestNoEntryWithoutTheFillFeed(t *testing.T) {
	h := newHarness(t, at("10:00:00"), true)
	h.runner.SetFeed(false)
	h.setBook(70900, 71000)
	h.passes(1)
	h.wantPosts()
	h.runner.SetFeed(true)
	h.passes(1)
	h.wantPosts("buy 10@71000")
}

func TestQuoteThatAgesBeforeTheClaimSendsNothing(t *testing.T) {
	h := newHarness(t, at("10:00:00"), true)
	h.setBook(70900, 71000)
	h.now = h.now.Add(4500 * time.Millisecond)
	h.runner.lastCall = h.now // forces the full pacing gap before the send
	h.passes(1)
	h.wantPosts()
}

// hold brings a plan to a filled entry with a working target.
func hold(t *testing.T, autoStop bool) *harness {
	h := newHarness(t, at("10:00:00"), autoStop)
	h.setBook(70900, 71000)
	h.passes(1)
	h.runner.OnFill(h.exchange.fill(1, 10, 71000))
	h.passes(2)
	h.wantPosts("buy 10@71000", "sell 10@75000")
	return h
}

func TestStopCrossingBetweenPassesIsNotLost(t *testing.T) {
	t.Run("between ticks", func(t *testing.T) {
		h := hold(t, true)
		h.setBook(69000, 69100)
		h.now = h.now.Add(300 * time.Millisecond)
		h.setBook(70900, 71000)
		h.passes(3)
		h.wantPosts("buy 10@71000", "sell 10@75000", "cancel 2", "sell 10@69000")
	})
	t.Run("during a slow history read", func(t *testing.T) {
		h := hold(t, true)
		h.exchange.read = func(string) {
			h.exchange.read = nil
			h.setBook(68900, 69000)
			h.now = h.now.Add(8 * time.Second)
			h.setBook(70900, 71000)
		}
		h.passes(8)
		if !slices.Contains(h.exchange.posts, "cancel 2") {
			t.Fatalf("crossing during a slow read was lost: %q", h.exchange.posts)
		}
	})
	t.Run("auto_stop off records it once", func(t *testing.T) {
		h := hold(t, false)
		h.setBook(69000, 69100)
		h.setBook(70900, 71000)
		h.passes(5)
		h.wantPosts("buy 10@71000", "sell 10@75000")
		if got := strings.Count(h.log.String(), "event=stop_triggered_manual"); got != 1 {
			t.Fatalf("manual stop logged %d times", got)
		}
	})
	t.Run("a late or closed-session book is not a crossing", func(t *testing.T) {
		h := hold(t, true)
		h.setBook(68900, 69000)
		h.stream[len(h.stream)-1].Exchange = h.now.Add(-6 * time.Second)
		h.setBook(70900, 71000)
		h.passes(3)
		h.wantPosts("buy 10@71000", "sell 10@75000")
	})
}

func TestStopCrossingWhileTheFirstFillAwaitsReadback(t *testing.T) {
	for _, tc := range []struct {
		name    string
		crossed bool // after the fill notice
	}{{"after the notice", true}, {"before the notice", false}} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t, at("10:00:00"), true)
			h.setBook(70900, 71000)
			h.passes(1)
			notice := kismockws.Fill{OrderNo: "0000000001", Symbol: "005930", Side: "buy", Qty: "10", Price: "71000"}
			if tc.crossed {
				h.runner.OnFill(notice)
			}
			h.setBook(68900, 69000)
			h.passes(1) // KIS history still shows no fill
			h.setBook(70900, 71000)
			if !tc.crossed {
				h.runner.OnFill(notice)
			}
			h.passes(1)
			h.wantPosts("buy 10@71000")
			h.exchange.fill(1, 10, 71000)
			h.setBook(70900, 71000)
			h.passes(2)
			if tc.crossed {
				h.wantPosts("buy 10@71000", "sell 10@69000")
			} else {
				h.wantPosts("buy 10@71000", "sell 10@75000")
			}
		})
	}
}

func TestStopWatchStartsWhenTheNoticeArrived(t *testing.T) {
	for name, late := range map[string]bool{"before the readback": false, "after the readback": true} {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t, at("10:00:00"), true)
			h.setBook(70900, 71000)
			h.passes(1)
			notice := h.exchange.fill(1, 10, 71000)
			notice.ReceivedAt = h.now
			h.now = h.now.Add(time.Second)
			h.setBook(68900, 69000)
			h.now = h.now.Add(time.Second)
			h.setBook(70900, 71000)
			h.now = h.now.Add(2 * time.Second)
			if late {
				h.passes(6) // a routine read proves the fill and starts the watch
				h.wantPosts("buy 10@71000", "sell 10@75000")
			}
			h.runner.OnFill(notice) // it waited in the event buffer
			h.setBook(70900, 71000)
			h.passes(2)
			if got := h.exchange.posts[len(h.exchange.posts)-1]; got != "sell 10@69000" && got != "cancel 2" {
				t.Fatalf("crossing before the delayed notice was lost: %q", h.exchange.posts)
			}
		})
	}
}

func TestTimedOutSendStillRecordsItsOutcome(t *testing.T) {
	timeout := func(string) (int, string, bool) { time.Sleep(60 * time.Millisecond); return 0, "", true }
	last := func(h *harness) []bracketjournal.Outcome {
		return h.journal.snapshot.Claims[len(h.journal.snapshot.Claims)-1].Outcomes
	}
	t.Run("order", func(t *testing.T) {
		h := newHarness(t, at("10:00:00"), true)
		h.runner.sendTimeout = 30 * time.Millisecond
		h.setBook(70900, 71000)
		h.exchange.reply = timeout
		h.passes(1)
		if got := last(h); len(got) != 1 || got[0].Kind != uncertain {
			t.Fatalf("outcomes %+v", got)
		}
	})
	t.Run("shutdown during the send", func(t *testing.T) {
		h := newHarness(t, at("10:00:00"), true)
		h.setBook(70900, 71000)
		ctx, stop := context.WithCancel(t.Context())
		h.exchange.reply = func(string) (int, string, bool) { stop(); return 200, "", true }
		_ = h.runner.Pass(ctx)
		if got := last(h); len(got) != 1 || got[0].Kind != accepted {
			t.Fatalf("outcomes %+v", got)
		}
	})
	t.Run("cancel", func(t *testing.T) {
		h := hold(t, true)
		h.runner.sendTimeout = 30 * time.Millisecond
		h.exchange.reply = timeout
		h.setBook(68900, 69000)
		h.passes(1)
		h.wantPosts("buy 10@71000", "sell 10@75000", "cancel 2")
		if got := last(h); len(got) != 1 || got[0].Kind != uncertain {
			t.Fatalf("outcomes %+v", got)
		}
	})
}

func TestFeedLossDuringTheSendStopsTheEntry(t *testing.T) {
	t.Run("while pacing", func(t *testing.T) {
		h := newHarness(t, at("10:00:00"), true)
		h.setBook(70900, 71000)
		h.runner.lastCall = h.now
		h.runner.cfg.Sleep = func(context.Context, time.Duration) error { h.runner.SetFeed(false); return nil }
		h.passes(1)
		h.wantPosts()
	})
	t.Run("while the claim commits", func(t *testing.T) {
		h := newHarness(t, at("10:00:00"), true)
		h.setBook(70900, 71000)
		h.journal.claimed = func() { h.runner.SetFeed(false) }
		h.passes(1)
		if got := h.journal.snapshot.Claims[0].Outcomes; len(h.exchange.posts) != 0 || len(got) != 1 || !strings.Contains(string(got[0].Evidence), "not_sent") {
			t.Fatalf("posts %q outcomes %+v", h.exchange.posts, got)
		}
	})
}

func TestStuckCancelDoesNotStarveOtherReads(t *testing.T) {
	h := hold(t, true)
	h.exchange.reply = func(string) (int, string, bool) { return 0, "", false } // the cancel never arrives
	h.setBook(68900, 69000)
	h.passes(1)
	h.exchange.reply = nil
	second := wirePlan()
	second.ID = "6f8656e0-9960-4541-a719-d3696f5994b0"
	h.plans = append(h.plans, second)
	h.setBook(70900, 71000)
	h.passes(1)
	h.exchange.fill(3, 10, 71000) // its notice was lost
	h.passes(10)
	if got := h.exchange.posts[len(h.exchange.posts)-1]; got != "sell 10@75000" || len(h.exchange.posts) != 5 {
		t.Fatalf("the second fill was never read: %q", h.exchange.posts)
	}
}

func TestRefusedCancelReadsTheOrderBeforeRetrying(t *testing.T) {
	h := hold(t, true)
	h.passes(1)
	h.exchange.fill(2, 4, 75000) // no notice
	for range 4 {
		h.setBook(68900, 69000)
		h.passes(1)
	}
	h.wantPosts("buy 10@71000", "sell 10@75000", "cancel 2", "cancel 2", "sell 6@68900")
}

func TestRefusedCancelIsNotRepeatedWhileReadsFail(t *testing.T) {
	h := hold(t, true)
	h.passes(1)
	h.exchange.fill(2, 4, 75000) // no notice
	h.exchange.readError = errors.New("fixture outage")
	for range 6 {
		h.setBook(68900, 69000)
		h.passes(1)
	}
	h.wantPosts("buy 10@71000", "sell 10@75000", "cancel 2")
}

func TestFillNoticeGoesAheadOfRoutineReads(t *testing.T) {
	h := newHarness(t, at("10:00:00"), true)
	h.plans = nil
	for i := range 4 {
		wire := wirePlan()
		wire.ID = fmt.Sprintf("6f8656e0-9960-4541-a719-d3696f5994b%d", i)
		h.plans = append(h.plans, wire)
	}
	h.setBook(70900, 71000)
	h.passes(1)
	if len(h.exchange.orders) != 4 {
		t.Fatalf("%d entries", len(h.exchange.orders))
	}
	h.passes(5) // every order has been read once
	h.now = h.now.Add(20 * time.Second)
	var last uuid.UUID
	for claim, read := range h.runner.lastRead {
		if last == uuid.Nil || read.After(h.runner.lastRead[last]) {
			last = claim
		}
	}
	number := *h.journal.snapshot.Claims[slices.IndexFunc(h.journal.snapshot.Claims,
		func(c bracketjournal.ClaimRecord) bool { return c.ID == last })].Outcomes[0].BrokerOrderID
	h.runner.OnFill(kismockws.Fill{OrderNo: number, Symbol: "005930"})
	var reads []string
	h.exchange.read = func(number string) { reads = append(reads, number) }
	h.passes(1)
	if len(reads) != 1 || reads[0] != number {
		t.Fatalf("read %q first, want the noticed order %s", reads, number)
	}
}

func TestBrokerBranchIsPartOfTheOrder(t *testing.T) {
	foreign := func(h *harness, branch string) map[string]string {
		return map[string]string{"odno": "0000000001", "ord_gno_brno": branch, "ord_dt": day(h.now), "ord_tmd": "100000", "pdno": "005930",
			"sll_buy_dvsn_cd": "02", "ord_qty": "10", "ord_unpr": "71000", "tot_ccld_qty": "10", "avg_prvs": "71000", "rmn_qty": "0"}
	}
	t.Run("another branch is another order", func(t *testing.T) {
		h := newHarness(t, at("10:00:00"), true)
		h.setBook(70900, 71000)
		h.exchange.extra = []map[string]string{foreign(h, "06010")}
		h.passes(8)
		h.wantPosts("buy 10@71000") // the foreign fill is not ours
		h.runner.OnFill(h.exchange.fill(1, 10, 71000))
		h.passes(3)
		h.wantPosts("buy 10@71000", "sell 10@75000") // our own fill still is
	})
	t.Run("differing rows without a known branch bind neither", func(t *testing.T) {
		o := order(entry, 0, accepted, 10, 0, 71000)
		row := BrokerOrder{Number: o.BrokerID, Branch: "00950", Day: o.day(), Symbol: o.Symbol, Side: "buy", Qty: 10, Price: 71000}
		other := row
		other.CancelFlag = true
		if got, err := bind(o, []BrokerOrder{row, other}); err == nil {
			t.Fatalf("bound %+v", got)
		}
	})
	t.Run("a resolved order learns its branch for the cancel", func(t *testing.T) {
		h := newHarness(t, at("10:00:00"), true)
		h.setBook(70900, 71000)
		h.exchange.reply = func(string) (int, string, bool) { return 0, "", true }
		h.passes(1)
		h.exchange.reply = nil
		if err := h.runner.Resolve(t.Context(), h.journal.snapshot.Claims[0].ID, "0000000001"); err != nil {
			t.Fatal(err)
		}
		h.plans = nil
		h.passes(3) // the exchange fails the test on a wrong organisation number
		h.wantPosts("buy 10@71000", "cancel 1")
	})
}

func TestEntryDeadlineAndQuoteAreCheckedAtTheSend(t *testing.T) {
	t.Run("expired while pacing", func(t *testing.T) {
		h := newHarness(t, at("10:00:00"), true)
		h.plans[0].Entry.Trigger, h.plans[0].ValidUntil = "none", "2026-12-21T10:00:01+09:00"
		h.runner.lastCall = h.now
		h.passes(1)
		h.wantPosts()
	})
	for name, change := range map[string]func(*bracketplan.Plan){
		"plan expired during the commit": func(p *bracketplan.Plan) { p.Entry.Trigger, p.ValidUntil = "none", "2026-12-21T10:00:05+09:00" },
		"book aged during the commit":    func(*bracketplan.Plan) {},
	} {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t, at("10:00:00"), true)
			change(&h.plans[0])
			h.setBook(70900, 71000)
			h.journal.claimed = func() { h.now = h.now.Add(6 * time.Second) }
			h.passes(3)
			if len(h.exchange.posts) != 0 {
				t.Fatalf("sent %q after the limit passed", h.exchange.posts)
			}
			if got := h.journal.snapshot.Claims[0].Outcomes; len(got) != 1 || got[0].Kind != rejected || !strings.Contains(string(got[0].Evidence), "not_sent") {
				t.Fatalf("unsent claim outcomes %+v", got)
			}
		})
	}
}

func TestPlanThatNeverEnteredIsClosed(t *testing.T) {
	for _, tc := range []struct {
		kind   bracketjournal.EventKind
		change func(*harness)
	}{
		{bracketjournal.EntryCancelled, func(h *harness) { h.plans = nil }},
		{bracketjournal.EntrySuperseded, func(h *harness) { h.plans[0].Version = 2 }},
		{bracketjournal.EntryExpired, func(h *harness) { h.now = at("12:00:00").AddDate(0, 0, 3) }},
	} {
		t.Run(string(tc.kind), func(t *testing.T) {
			h := newHarness(t, at("10:00:00"), true)
			h.passes(2) // no book: the plan waits
			original := slices.Clone(h.plans)
			key := bracketjournal.PlanKey{ID: uuid.MustParse(original[0].ID), Version: 1}
			tc.change(h)
			h.passes(2)
			if want := []bracketjournal.EventRecord{{Plan: key, Kind: tc.kind}}; !slices.Equal(h.journal.snapshot.Events, want) {
				t.Fatalf("events %+v, want %+v", h.journal.snapshot.Events, want)
			}
			if tc.kind != bracketjournal.EntryExpired { // a closed version never enters later
				h.plans = original
				h.setBook(70900, 71000)
				h.passes(1)
				h.wantPosts()
			}
		})
	}
}

func TestOrderHistoryFollowsEveryPage(t *testing.T) {
	row := func(number string) string {
		return `{"odno":"` + number + `","ord_dt":"20261221","ord_tmd":"100000","pdno":"005930","sll_buy_dvsn_cd":"02","ord_qty":"10","ord_unpr":"71000","tot_ccld_qty":"0"}`
	}
	type page struct{ more, body string }
	first := page{"M", `{"ctx_area_fk100":"F1","ctx_area_nk100":"N1","output1":[` + row("1") + `]}`}
	for _, tc := range []struct {
		name  string
		pages []page
		rows  int // 0: refused
	}{
		{"two pages", []page{first, {"D", `{"ctx_area_nk100":"N1","output1":[` + row("2") + `]}`}}, 2},
		{"cursor without a continuation header", []page{{"", first.body}}, 0},
		{"continuation without a cursor", []page{{"M", `{"ctx_area_nk100":" ","output1":[]}`}}, 0},
		{"cursor that does not advance", []page{first, first}, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calls := 0
			read := NewOrderReader(readerFunc(func(query map[string]string, next bool, out any) (string, error) {
				if next != (calls > 0) || next && (query["CTX_AREA_FK100"] != "F1" || query["CTX_AREA_NK100"] != "N1") {
					t.Fatalf("page %d asked with next=%t %v", calls, next, query)
				}
				p := tc.pages[calls]
				calls++
				return p.more, json.Unmarshal([]byte(p.body), out)
			}), "12345678", "01")
			got, err := read(t.Context(), OrderQuery{Day: "20261221", Symbol: "005930", Side: "buy", Number: "1"})
			if len(got) != tc.rows || (err == nil) != (tc.rows > 0) {
				t.Fatalf("%d rows, %v", len(got), err)
			}
		})
	}
}

type readerFunc func(map[string]string, bool, any) (string, error)

func (f readerFunc) ReadPage(_ context.Context, _, _ string, query map[string]string, next bool, out any) (string, error) {
	return f(query, next, out)
}
