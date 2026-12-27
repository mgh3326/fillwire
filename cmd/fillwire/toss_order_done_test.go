package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/mgh3326/fillwire/internal/holdingsrefresh"
	"github.com/mgh3326/fillwire/internal/sink"
	"github.com/mgh3326/fillwire/internal/tossws"
)

type doneResult struct{ err error }
type fakeOrderDoneClient struct {
	mu      sync.Mutex
	results []error
	ids     []string
	entered chan string
	block   chan struct{}
}

func (c *fakeOrderDoneClient) BookTossOrder(ctx context.Context, order sink.TossOrderDone) error {
	c.mu.Lock()
	c.ids = append(c.ids, order.OrderID+":"+order.Event)
	index := len(c.ids) - 1
	var err error
	if index < len(c.results) {
		err = c.results[index]
	}
	c.mu.Unlock()
	if c.entered != nil {
		c.entered <- order.OrderID
	}
	if c.block != nil {
		select {
		case <-c.block:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return err
}

func (c *fakeOrderDoneClient) calls() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]string(nil), c.ids...)
}

func doneRecord(id, event string) tossws.Record {
	return tossws.Record{Kind: "order", Data: []byte(fmt.Sprintf(`{"event":%q,"order":{"orderId":%q,"symbol":"005930"}}`, event, id))}
}

func drainDone(t *testing.T, sender *tossOrderDoneSender) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	sender.Drain(ctx)
}

func TestTossOrderDoneTerminalEventsAndParallelOrders(t *testing.T) {
	client := &fakeOrderDoneClient{}
	sender := newTossOrderDoneSenderWithWait(client, slog.New(slog.DiscardHandler), func(time.Duration, <-chan struct{}) bool { return true })
	for _, event := range []string{"PARTIAL_FILL", "REPLACED"} {
		sender.Order(doneRecord("ignored-"+event, event))
	}
	sender.Order(doneRecord("fill-1", "FILL"))
	sender.Order(doneRecord("cancel-1", "CANCELED"))
	drainDone(t, sender)
	calls := client.calls()
	if len(calls) != 2 || !strings.Contains(strings.Join(calls, ","), "fill-1:FILL") || !strings.Contains(strings.Join(calls, ","), "cancel-1:CANCELED") {
		t.Fatalf("calls = %v", calls)
	}
}

func TestTossOrderDoneRetryAnswers(t *testing.T) {
	for _, tc := range []struct {
		name    string
		results []error
		want    int
		waits   []time.Duration
		warning string
	}{
		{name: "success", results: []error{nil}, want: 1},
		{name: "network then success", results: []error{errors.New("private transport detail"), nil}, want: 2, waits: []time.Duration{2 * time.Second}},
		{name: "timeout then success", results: []error{context.DeadlineExceeded, nil}, want: 2, waits: []time.Duration{2 * time.Second}},
		{name: "5xx exhausts", results: []error{&sink.HTTPStatusError{StatusCode: 503}, errors.New("network"), &sink.HTTPStatusError{StatusCode: 502}}, want: 3, waits: []time.Duration{2 * time.Second, 10 * time.Second}, warning: "order-1"},
		{name: "404 stops", results: []error{&sink.HTTPStatusError{StatusCode: 404}}, want: 1, warning: "status=404"},
		{name: "other status stops", results: []error{&sink.HTTPStatusError{StatusCode: 401}}, want: 1, warning: "status=401"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client := &fakeOrderDoneClient{results: tc.results}
			var waits []time.Duration
			logs := &strings.Builder{}
			sender := newTossOrderDoneSenderWithWait(client, slog.New(slog.NewTextHandler(logs, nil)), func(d time.Duration, _ <-chan struct{}) bool {
				waits = append(waits, d)
				return true
			})
			sender.Order(doneRecord("order-1", "FILL"))
			drainDone(t, sender)
			if got := len(client.calls()); got != tc.want {
				t.Fatalf("attempts = %d, want %d", got, tc.want)
			}
			if fmt.Sprint(waits) != fmt.Sprint(tc.waits) {
				t.Fatalf("waits = %v, want %v", waits, tc.waits)
			}
			if tc.warning != "" && !strings.Contains(logs.String(), tc.warning) {
				t.Fatalf("warning %q absent from %q", tc.warning, logs.String())
			}
			if tc.name == "404 stops" && strings.Contains(logs.String(), "order-1") {
				t.Fatalf("404 warning unexpectedly names order id: %s", logs.String())
			}
		})
	}
}

func TestTossOrderDoneDeduplicatesActiveAndCapsAt100(t *testing.T) {
	client := &fakeOrderDoneClient{entered: make(chan string, 101), block: make(chan struct{})}
	logs := &strings.Builder{}
	sender := newTossOrderDoneSender(client, slog.New(slog.NewTextHandler(logs, nil)))
	for i := 0; i < 100; i++ {
		sender.Order(doneRecord(fmt.Sprintf("id-%03d", i), "FILL"))
	}
	for i := 0; i < 100; i++ {
		<-client.entered
	}
	sender.Order(doneRecord("id-000", "CANCELED"))
	sender.Order(doneRecord("id-100", "FILL"))
	if got := len(client.calls()); got != 100 {
		t.Fatalf("active request count = %d, want 100", got)
	}
	if !strings.Contains(logs.String(), "id-100") {
		t.Fatalf("capacity warning does not name dropped id: %s", logs.String())
	}
	close(client.block)
	drainDone(t, sender)
}

func TestTossOrderDoneShutdownStopsRetryAndCancelsRunningRequest(t *testing.T) {
	client := &fakeOrderDoneClient{entered: make(chan string, 2), block: make(chan struct{})}
	var waitCalled bool
	logs := &strings.Builder{}
	sender := newTossOrderDoneSenderWithWait(client, slog.New(slog.NewTextHandler(logs, nil)), func(time.Duration, <-chan struct{}) bool {
		waitCalled = true
		return false
	})
	sender.Order(doneRecord("running", "FILL"))
	<-client.entered
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	sender.Drain(ctx)
	cancel()
	if waitCalled {
		t.Fatal("retry wait began while request was still running")
	}
	sender.Order(doneRecord("late", "FILL"))
	if got := client.calls(); len(got) != 1 || got[0] != "running:FILL" {
		t.Fatalf("calls after shutdown = %v", got)
	}
	if !strings.Contains(logs.String(), "running") {
		t.Fatalf("shutdown warning lacks active id: %s", logs.String())
	}
	if got := strings.Count(logs.String(), "종료 시한 안에 끝나지 않은 Toss 주문 부기 요청을 취소합니다"); got != 1 {
		t.Fatalf("unfinished-id warnings = %d, want one: %s", got, logs.String())
	}
	if len(client.calls()) != 1 {
		t.Fatal("cancelled request retried after shutdown")
	}
}

func TestTossOrderDoneRetryWaitEndsOnShutdown(t *testing.T) {
	client := &fakeOrderDoneClient{results: []error{&sink.HTTPStatusError{StatusCode: http.StatusServiceUnavailable}}}
	waitEntered := make(chan struct{})
	sender := newTossOrderDoneSenderWithWait(client, slog.New(slog.DiscardHandler), func(_ time.Duration, stop <-chan struct{}) bool {
		close(waitEntered)
		<-stop
		return false
	})
	sender.Order(doneRecord("retry", "FILL"))
	<-waitEntered
	start := time.Now()
	drainDone(t, sender)
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("retry shutdown took %v", elapsed)
	}
	if got := len(client.calls()); got != 1 {
		t.Fatalf("attempts = %d, want 1", got)
	}
}

func TestTossOrderDone404WarningIsRateLimitedAcrossOrders(t *testing.T) {
	client := &fakeOrderDoneClient{results: []error{
		&sink.HTTPStatusError{StatusCode: http.StatusNotFound},
		&sink.HTTPStatusError{StatusCode: http.StatusNotFound},
	}}
	logs := &strings.Builder{}
	sender := newTossOrderDoneSenderWithWait(client, slog.New(slog.NewTextHandler(logs, nil)), func(time.Duration, <-chan struct{}) bool { return true })
	sender.Order(doneRecord("missing-1", "FILL"))
	sender.Order(doneRecord("missing-2", "CANCELED"))
	drainDone(t, sender)
	if got := strings.Count(logs.String(), "status=404"); got != 1 {
		t.Fatalf("404 warnings = %d, want one: %s", got, logs.String())
	}
}

func TestAppendTossOrderOnlyBooksAfterSuccessfulAppendAndDoesNotWait(t *testing.T) {
	client := &fakeOrderDoneClient{entered: make(chan string, 1), block: make(chan struct{})}
	sender := newTossOrderDoneSender(client, slog.New(slog.DiscardHandler))
	settings := tossWSSettings{tossWSFileConfig: tossWSFileConfig{BookFinishedOrders: true}}
	deps := tossWSDeps{orderDone: sender}
	if err := appendTossOrder(context.Background(), settings, deps, doneRecord("failed", "FILL"), func() error {
		return errors.New("append fixture")
	}); err == nil {
		t.Fatal("append failure was ignored")
	}
	firstAppended := false
	if err := appendTossOrder(context.Background(), settings, deps, doneRecord("blocked", "FILL"), func() error {
		firstAppended = true
		return nil
	}); err != nil || !firstAppended {
		t.Fatalf("first append result = %v, appended=%v", err, firstAppended)
	}
	select {
	case <-client.entered:
	case <-time.After(time.Second):
		t.Fatal("booking request did not start")
	}
	secondAppended := false
	if err := appendTossOrder(context.Background(), settings, deps, doneRecord("later", "FILL"), func() error {
		secondAppended = true
		return nil
	}); err != nil || !secondAppended {
		t.Fatalf("reader waited for earlier request: err=%v appended=%v", err, secondAppended)
	}
	select {
	case <-client.entered:
	case <-time.After(time.Second):
		t.Fatal("later appended order did not start an independent request")
	}
	if got := client.calls(); len(got) != 2 {
		t.Fatalf("requests = %v, want the two successfully appended orders", got)
	}
	close(client.block)
	drainDone(t, sender)
	if got := client.calls(); len(got) != 2 || got[0] != "blocked:FILL" || got[1] != "later:FILL" {
		t.Fatalf("calls = %v", got)
	}
}

func TestAppendTossOrderSignalsAreIndependentAndBothCanRun(t *testing.T) {
	paths := make(chan string, 4)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		paths <- r.URL.Path
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()
	client, err := sink.NewClient(sink.HTTPConfig{URL: server.URL + "/ingest", Token: "fixture-token", Timeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	refresh := holdingsrefresh.New(client, slog.New(slog.DiscardHandler))
	done := newTossOrderDoneSender(client, slog.New(slog.DiscardHandler))
	record := doneRecord("combined", "FILL")
	appendOK := func() error { return nil }
	if err := appendTossOrder(context.Background(), tossWSSettings{tossWSFileConfig: tossWSFileConfig{RefreshHoldings: true}}, tossWSDeps{refresh: refresh, orderDone: done}, record, appendOK); err != nil {
		t.Fatal(err)
	}
	select {
	case path := <-paths:
		if path != "/trading/api/holdings/refresh" {
			t.Fatalf("default option unexpectedly requested %s", path)
		}
	case <-time.After(time.Second):
		t.Fatal("refresh_holdings default did not preserve its existing signal")
	}
	drainOrderSignals(refresh, done)
	select {
	case path := <-paths:
		t.Fatalf("default booking option sent unexpected route request %s", path)
	default:
	}
	refresh = holdingsrefresh.New(client, slog.New(slog.DiscardHandler))
	done = newTossOrderDoneSender(client, slog.New(slog.DiscardHandler))
	if err := appendTossOrder(context.Background(), tossWSSettings{tossWSFileConfig: tossWSFileConfig{RefreshHoldings: true, BookFinishedOrders: true}},
		tossWSDeps{refresh: refresh, orderDone: done}, record, appendOK); err != nil {
		t.Fatal(err)
	}
	drainOrderSignals(refresh, done)
	seen := map[string]int{}
	for range 2 {
		select {
		case path := <-paths:
			seen[path]++
		case <-time.After(time.Second):
			t.Fatal("both enabled signals did not finish")
		}
	}
	if seen["/trading/api/holdings/refresh"] != 1 || seen["/trading/api/execution-ledger/toss/orders/done"] != 1 {
		t.Fatalf("both-option request paths = %v", seen)
	}
}
