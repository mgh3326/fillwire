package sink_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mgh3326/fillwire/internal/decode"
	"github.com/mgh3326/fillwire/internal/sink"
	"github.com/mgh3326/fillwire/internal/stream"
	"github.com/mgh3326/fillwire/internal/testutil"
	"github.com/redis/go-redis/v9"
)

func TestT2Ingest5xxRetry(t *testing.T) {
	client, queue, counters := testQueue(t, "consumer", 1, 0)
	if _, err := queue.Enqueue(context.Background(), fixtureRecord(1)); err != nil {
		t.Fatal(err)
	}
	first := make(chan struct{}, 1)
	allowSuccess := make(chan struct{})
	var releaseSuccessOnce sync.Once
	releaseSuccess := func() { releaseSuccessOnce.Do(func() { close(allowSuccess) }) }
	t.Cleanup(releaseSuccess)
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if calls.Add(1) == 1 {
			w.WriteHeader(http.StatusInternalServerError)
			first <- struct{}{}
			return
		}
		<-allowSuccess
		_, _ = w.Write([]byte(`{"source":"fillwire","source_run_id":null,"received":1,"accepted":1,"rejected":0,"results":[{"status":"inserted","row_id":1,"reason":null}]}`))
	}))
	defer server.Close()
	runner := testRunner(t, queue, server.URL, counters)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- runner.Run(ctx) }()
	select {
	case <-first:
	case <-time.After(time.Second):
		t.Fatal("first ingest attempt did not return 500")
	}
	waitPending(t, client, 1)
	releaseSuccess()
	waitPending(t, client, 0)
	if got := calls.Load(); got < 2 {
		t.Fatalf("ingest calls = %d, want retry", got)
	}
	if got := counters.Snapshot().IngestFailures; got < 1 {
		t.Fatalf("ingest failure counter = %d, want at least 1", got)
	}
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("runner returned %v", err)
	}
}

func TestT3RestartAutoClaim(t *testing.T) {
	client, queueA, counters := testQueue(t, "consumer-a", 1, 0)
	if err := queueA.EnsureGroup(context.Background()); err != nil {
		t.Fatal(err)
	}
	if _, err := queueA.Enqueue(context.Background(), fixtureRecord(1)); err != nil {
		t.Fatal(err)
	}
	read, err := queueA.ReadNew(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(read) != 1 {
		t.Fatalf("consumer A read %d messages, want 1", len(read))
	}
	waitPending(t, client, 1)

	queueB, err := stream.New(client, stream.Config{
		Key: "fills:kis", MaxLen: 100, Group: "fillwire-ingest", Consumer: "consumer-b",
		BatchSize: 1, Block: time.Millisecond, ClaimMinIdle: 0, Counters: counters,
	})
	if err != nil {
		t.Fatal(err)
	}
	claimed := make(chan struct{}, 1)
	handlerFailure := &handlerFailure{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		body, err := io.ReadAll(request.Body)
		if err != nil {
			handlerFailure.set(err)
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		if !strings.Contains(string(body), "ORDER-001") {
			handlerFailure.set(fmt.Errorf("claimed request body does not contain pending order"))
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		_, _ = w.Write([]byte(`{"source":"fillwire","source_run_id":null,"received":1,"accepted":1,"rejected":0,"results":[{"status":"inserted","row_id":1,"reason":null}]}`))
		claimed <- struct{}{}
	}))
	defer server.Close()
	runner := testRunner(t, queueB, server.URL, counters)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- runner.Run(ctx) }()
	select {
	case <-claimed:
	case <-time.After(time.Second):
		t.Fatal("consumer B did not auto-claim consumer A pending message")
	}
	handlerFailure.assert(t)
	waitPending(t, client, 0)
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("runner returned %v", err)
	}
}

func TestT4DuplicateRedeliveryIdempotency(t *testing.T) {
	client, queue, counters := testQueue(t, "consumer", 1, 0)
	first := fixtureRecord(1)
	second := first
	second.DupSuspect = true
	second.DupObservationCount = 2
	second.RawPayloadJSON.DupSuspect = true
	second.RawPayloadJSON.DupObservationCount = 2
	if _, err := queue.Enqueue(context.Background(), first); err != nil {
		t.Fatal(err)
	}
	if _, err := queue.Enqueue(context.Background(), second); err != nil {
		t.Fatal(err)
	}
	var mu sync.Mutex
	var observed []struct {
		FillSeq       int64  `json:"fill_seq"`
		BrokerOrderID string `json:"broker_order_id"`
	}
	var call atomic.Int32
	handlerFailure := &handlerFailure{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		var envelope struct {
			Fills []struct {
				FillSeq       int64  `json:"fill_seq"`
				BrokerOrderID string `json:"broker_order_id"`
			} `json:"fills"`
		}
		if err := json.NewDecoder(request.Body).Decode(&envelope); err != nil {
			handlerFailure.set(err)
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		mu.Lock()
		observed = append(observed, envelope.Fills[0])
		mu.Unlock()
		status := "inserted"
		if call.Add(1) == 2 {
			status = "unchanged"
		}
		_, _ = w.Write([]byte(`{"source":"fillwire","source_run_id":null,"received":1,"accepted":1,"rejected":0,"results":[{"status":"` + status + `","row_id":1,"reason":null}]}`))
	}))
	defer server.Close()
	runner := testRunner(t, queue, server.URL, counters)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- runner.Run(ctx) }()
	deadline := time.Now().Add(time.Second)
	for call.Load() < 2 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	waitPending(t, client, 0)
	mu.Lock()
	got := append([]struct {
		FillSeq       int64  `json:"fill_seq"`
		BrokerOrderID string `json:"broker_order_id"`
	}{}, observed...)
	mu.Unlock()
	if len(got) != 2 || got[0] != got[1] {
		t.Fatalf("idempotency fields = %#v, want identical two requests", got)
	}
	handlerFailure.assert(t)
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("runner returned %v", err)
	}
}

func TestT5PartialRejectedLeavesOnlyRejectedPending(t *testing.T) {
	client, queue, counters := testQueue(t, "consumer", 3, 0)
	for index := 1; index <= 3; index++ {
		if _, err := queue.Enqueue(context.Background(), fixtureRecord(index)); err != nil {
			t.Fatal(err)
		}
	}
	entries, err := client.XRange(context.Background(), "fills:kis", "-", "+").Result()
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"source":"fillwire","source_run_id":null,"received":3,"accepted":2,"rejected":1,"results":[{"status":"inserted","row_id":1,"reason":null},{"status":"rejected","row_id":null,"reason":"invalid record"},{"status":"inserted","row_id":3,"reason":null}]}`))
	}))
	defer server.Close()
	runner := testRunner(t, queue, server.URL, counters)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- runner.Run(ctx) }()
	waitPending(t, client, 1)
	pending, err := client.XPendingExt(context.Background(), &redis.XPendingExtArgs{Stream: "fills:kis", Group: "fillwire-ingest", Start: "-", End: "+", Count: 10}).Result()
	if err != nil {
		t.Fatal(err)
	}
	if len(pending) != 1 || pending[0].ID != entries[1].ID {
		t.Fatalf("pending = %+v, want only second stream ID %s", pending, entries[1].ID)
	}
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("runner returned %v", err)
	}
}

func TestT6ResponseLengthMismatchAcksNothing(t *testing.T) {
	client, queue, counters := testQueue(t, "consumer", 3, 0)
	for index := 1; index <= 3; index++ {
		if _, err := queue.Enqueue(context.Background(), fixtureRecord(index)); err != nil {
			t.Fatal(err)
		}
	}
	first := make(chan struct{}, 1)
	allowCorrectResponse := make(chan struct{})
	var releaseCorrectResponseOnce sync.Once
	releaseCorrectResponse := func() { releaseCorrectResponseOnce.Do(func() { close(allowCorrectResponse) }) }
	t.Cleanup(releaseCorrectResponse)
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if calls.Add(1) == 1 {
			_, _ = w.Write([]byte(`{"source":"fillwire","source_run_id":null,"received":3,"accepted":2,"rejected":0,"results":[{"status":"inserted","row_id":1,"reason":null},{"status":"inserted","row_id":2,"reason":null}]}`))
			first <- struct{}{}
			return
		}
		<-allowCorrectResponse
		_, _ = w.Write([]byte(`{"source":"fillwire","source_run_id":null,"received":3,"accepted":3,"rejected":0,"results":[{"status":"inserted","row_id":1,"reason":null},{"status":"inserted","row_id":2,"reason":null},{"status":"inserted","row_id":3,"reason":null}]}`))
	}))
	defer server.Close()
	runner := testRunner(t, queue, server.URL, counters)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- runner.Run(ctx) }()
	select {
	case <-first:
	case <-time.After(time.Second):
		t.Fatal("mismatched response was not received")
	}
	waitPending(t, client, 3)
	releaseCorrectResponse()
	waitPending(t, client, 0)
	if got := counters.Snapshot().IngestFailures; got < 1 {
		t.Fatalf("ingest failure counter = %d, want mismatch counted", got)
	}
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("runner returned %v", err)
	}
}

func TestT23IngestStatusObservationCountsValidatedResponse(t *testing.T) {
	client, queue, counters := testQueue(t, "consumer", 4, 0)
	if err := queue.EnsureGroup(context.Background()); err != nil {
		t.Fatal(err)
	}
	for index := 1; index <= 4; index++ {
		if _, err := queue.Enqueue(context.Background(), fixtureRecord(index)); err != nil {
			t.Fatal(err)
		}
	}
	messages, err := queue.ReadNew(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(messages) != 4 {
		t.Fatalf("group messages = %d, want 4", len(messages))
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"source":"fillwire","source_run_id":null,"received":4,"accepted":3,"rejected":1,"results":[{"status":"inserted","row_id":101,"reason":null},{"status":"updated","row_id":102,"reason":null},{"status":"unchanged","row_id":103,"reason":null},{"status":"rejected","row_id":null,"reason":"synthetic validation"}]}`))
	}))
	defer server.Close()
	logger, logs := jsonTestLogger()
	runner := testRunnerWithLogger(t, queue, server.URL, counters, logger)
	if err := runner.DeliverOnce(context.Background(), messages); err != nil {
		t.Fatalf("DeliverOnce = %v, want nil", err)
	}
	waitPending(t, client, 1)

	records := jsonLogRecords(t, logs.String())
	if len(records) != 1 {
		t.Fatalf("status observation records = %d, want 1; logs=%q", len(records), logs.String())
	}
	record := records[0]
	wantKeys := map[string]bool{"time": true, "level": true, "msg": true, "batch_size": true, "inserted": true, "updated": true, "unchanged": true, "rejected": true}
	if len(record) != len(wantKeys) {
		t.Fatalf("status observation fields = %#v, want only standard fields plus five counts", record)
	}
	for key := range record {
		if !wantKeys[key] {
			t.Errorf("unexpected status observation field %q", key)
		}
	}
	if record["msg"] != "ingest response statuses observed" {
		t.Errorf("message = %v, want ingest response statuses observed", record["msg"])
	}
	for key, want := range map[string]float64{"batch_size": 4, "inserted": 1, "updated": 1, "unchanged": 1, "rejected": 1} {
		if got := record[key]; got != want {
			t.Errorf("%s = %v, want %v", key, got, want)
		}
	}
	for _, forbidden := range []string{"ORDER-", "test-token", "row_id", "reason", "results", "synthetic validation"} {
		if strings.Contains(logs.String(), forbidden) {
			t.Errorf("status observation log contains forbidden %q: %s", forbidden, logs.String())
		}
	}
}

func TestT24IngestStatusObservationFailsClosed(t *testing.T) {
	tests := []struct {
		name      string
		batchSize int64
		response  string
	}{
		{
			name:      "length mismatch",
			batchSize: 3,
			response:  `{"source":"fillwire","source_run_id":null,"received":3,"accepted":2,"rejected":0,"results":[{"status":"inserted","row_id":1,"reason":null},{"status":"updated","row_id":2,"reason":null}]}`,
		},
		{
			name:      "late unknown status",
			batchSize: 4,
			response:  `{"source":"fillwire","source_run_id":null,"received":4,"accepted":3,"rejected":0,"results":[{"status":"inserted","row_id":1,"reason":null},{"status":"updated","row_id":2,"reason":null},{"status":"unchanged","row_id":3,"reason":null},{"status":"unexpected","row_id":4,"reason":null}]}`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			client, queue, counters := testQueue(t, "consumer", test.batchSize, 0)
			if err := queue.EnsureGroup(context.Background()); err != nil {
				t.Fatal(err)
			}
			for index := 1; index <= int(test.batchSize); index++ {
				if _, err := queue.Enqueue(context.Background(), fixtureRecord(index)); err != nil {
					t.Fatal(err)
				}
			}
			messages, err := queue.ReadNew(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				_, _ = w.Write([]byte(test.response))
			}))
			defer server.Close()
			logger, logs := jsonTestLogger()
			runner := testRunnerWithLogger(t, queue, server.URL, counters, logger)
			if err := runner.DeliverOnce(context.Background(), messages); err == nil {
				t.Fatal("DeliverOnce = nil, want malformed response error")
			}
			waitPending(t, client, test.batchSize)
			if got := strings.TrimSpace(logs.String()); got != "" {
				t.Fatalf("malformed response emitted status observation: %s", got)
			}
		})
	}
}

func TestT21PartialXAckIsIdempotent(t *testing.T) {
	client, queue, counters := testQueue(t, "consumer", 2, 0)
	if err := queue.EnsureGroup(context.Background()); err != nil {
		t.Fatal(err)
	}
	for index := 1; index <= 2; index++ {
		if _, err := queue.Enqueue(context.Background(), fixtureRecord(index)); err != nil {
			t.Fatal(err)
		}
	}
	messages, err := queue.ReadNew(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(messages) != 2 {
		t.Fatalf("group messages = %d, want 2", len(messages))
	}
	if acked, err := client.XAck(context.Background(), "fills:kis", "fillwire-ingest", messages[0].ID).Result(); err != nil || acked != 1 {
		t.Fatalf("pre-ack = %d, %v; want 1, nil", acked, err)
	}

	var posts atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		posts.Add(1)
		_, _ = w.Write([]byte(`{"source":"fillwire","source_run_id":null,"received":2,"accepted":2,"rejected":0,"results":[{"status":"inserted","row_id":1,"reason":null},{"status":"inserted","row_id":2,"reason":null}]}`))
	}))
	defer server.Close()
	runner := testRunner(t, queue, server.URL, counters)
	if err := runner.DeliverOnce(context.Background(), messages); err != nil {
		t.Fatalf("DeliverOnce with one already-acknowledged ID = %v, want nil", err)
	}
	time.Sleep(3 * time.Millisecond)
	if got := posts.Load(); got != 1 {
		t.Fatalf("POST count = %d, want 1 without retry loop", got)
	}
	if got := counters.Snapshot().XAckShortfall; got != 1 {
		t.Fatalf("XACK shortfall counter = %d, want 1", got)
	}
	waitPending(t, client, 0)
}

func TestT12BatchNeverExceeds200(t *testing.T) {
	client, queue, counters := testQueue(t, "consumer", 200, 0)
	for index := 1; index <= 250; index++ {
		if _, err := queue.Enqueue(context.Background(), fixtureRecord(index)); err != nil {
			t.Fatal(err)
		}
	}
	var mu sync.Mutex
	var batchSizes []int
	handlerFailure := &handlerFailure{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		var envelope struct {
			Fills []json.RawMessage `json:"fills"`
		}
		if err := json.NewDecoder(request.Body).Decode(&envelope); err != nil {
			handlerFailure.set(err)
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		mu.Lock()
		batchSizes = append(batchSizes, len(envelope.Fills))
		mu.Unlock()
		results := make([]string, len(envelope.Fills))
		for index := range results {
			results[index] = fmt.Sprintf(`{"status":"inserted","row_id":%d,"reason":null}`, index+1)
		}
		_, _ = w.Write([]byte(`{"source":"fillwire","source_run_id":null,"received":` + fmt.Sprint(len(results)) + `,"accepted":` + fmt.Sprint(len(results)) + `,"rejected":0,"results":[` + join(results) + `]}`))
	}))
	defer server.Close()
	runner := testRunner(t, queue, server.URL, counters)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- runner.Run(ctx) }()
	deadline := time.Now().Add(time.Second)
	for {
		mu.Lock()
		count := len(batchSizes)
		mu.Unlock()
		if count >= 2 || time.Now().After(deadline) {
			break
		}
		time.Sleep(time.Millisecond)
	}
	waitPending(t, client, 0)
	mu.Lock()
	got := append([]int(nil), batchSizes...)
	mu.Unlock()
	if len(got) != 2 || got[0] != 200 || got[1] != 50 {
		t.Fatalf("batch sizes = %v, want [200 50]", got)
	}
	for _, size := range got {
		if size > 200 {
			t.Fatalf("POST fills length = %d, exceeds 200", size)
		}
	}
	handlerFailure.assert(t)
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("runner returned %v", err)
	}
}

func TestT16DupSuspectIsNotTopLevelIngestField(t *testing.T) {
	client, queue, counters := testQueue(t, "consumer", 1, 0)
	record := fixtureRecord(1)
	record.DupSuspect = true
	record.DupObservationCount = 2
	record.RawPayloadJSON.DupSuspect = true
	record.RawPayloadJSON.DupObservationCount = 2
	if _, err := queue.Enqueue(context.Background(), record); err != nil {
		t.Fatal(err)
	}
	checked := make(chan struct{}, 1)
	handlerFailure := &handlerFailure{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		var envelope struct {
			Fills []map[string]json.RawMessage `json:"fills"`
		}
		if err := json.NewDecoder(request.Body).Decode(&envelope); err != nil {
			handlerFailure.set(err)
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		if len(envelope.Fills) != 1 {
			handlerFailure.set(fmt.Errorf("fills length = %d", len(envelope.Fills)))
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		fill := envelope.Fills[0]
		if _, exists := fill["dup_suspect"]; exists {
			handlerFailure.set(errors.New("dup_suspect was sent as forbidden top-level ingest field"))
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		allowed := map[string]bool{
			"broker": true, "account_mode": true, "venue": true, "instrument_type": true, "symbol": true,
			"raw_symbol": true, "side": true, "broker_order_id": true, "fill_seq": true, "filled_qty": true,
			"filled_price": true, "filled_notional": true, "fee_amount": true, "fee_currency": true,
			"filled_at": true, "currency": true, "correlation_id": true, "raw_payload_json": true,
		}
		for key := range fill {
			if !allowed[key] {
				handlerFailure.set(fmt.Errorf("forbidden top-level field %q", key))
				w.WriteHeader(http.StatusInternalServerError)
				return
			}
		}
		var raw map[string]json.RawMessage
		if err := json.Unmarshal(fill["raw_payload_json"], &raw); err != nil {
			handlerFailure.set(err)
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		if _, exists := raw["dup_suspect"]; !exists {
			handlerFailure.set(errors.New("duplicate hint missing from raw_payload_json"))
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		_, _ = w.Write([]byte(`{"source":"fillwire","source_run_id":null,"received":1,"accepted":1,"rejected":0,"results":[{"status":"inserted","row_id":1,"reason":null}]}`))
		checked <- struct{}{}
	}))
	defer server.Close()
	runner := testRunner(t, queue, server.URL, counters)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- runner.Run(ctx) }()
	select {
	case <-checked:
	case <-time.After(time.Second):
		t.Fatal("ingest request was not checked")
	}
	handlerFailure.assert(t)
	waitPending(t, client, 0)
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("runner returned %v", err)
	}
}

// TestIngestAuthHeaderContract mimics the auto_trader ingest middleware: the
// token must arrive verbatim under X-Execution-Ledger-Ingest-Token (the
// auto_trader EXECUTION_LEDGER_INGEST_TOKEN_HEADER default), and no
// Authorization header may ride along. Mutants that send "Bearer <token>", a
// different default header name, or a prefixed value turn this RED through
// the 401 path.
func TestIngestAuthHeaderContract(t *testing.T) {
	const token = "test-token"
	var mu sync.Mutex
	var authValues, tokenValues []string
	tokenHeaders := map[string]int{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		mu.Lock()
		authValues = append(authValues, request.Header.Get("Authorization"))
		tokenValues = append(tokenValues, request.Header.Get("X-Execution-Ledger-Ingest-Token"))
		for name, values := range request.Header {
			for _, value := range values {
				if value == token {
					tokenHeaders[name]++
				}
			}
		}
		mu.Unlock()
		if request.Header.Get("X-Execution-Ledger-Ingest-Token") != token {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		_, _ = w.Write([]byte(`{"source":"fillwire","source_run_id":null,"received":1,"accepted":1,"rejected":0,"results":[{"status":"inserted","row_id":1,"reason":null}]}`))
	}))
	defer server.Close()

	// No TokenHeader: the client must default to the contract header.
	client, err := sink.NewClient(sink.HTTPConfig{URL: server.URL, Token: token, Timeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	response, err := client.Post(context.Background(), []decode.Record{fixtureRecord(1)})
	if err != nil {
		t.Fatalf("Post = %v, want the contract header to authenticate", err)
	}
	if response.Accepted != 1 {
		t.Fatalf("Accepted = %d, want 1", response.Accepted)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(tokenValues) != 1 || tokenValues[0] != token {
		t.Fatalf("X-Execution-Ledger-Ingest-Token values = %v, want exactly [%q]", tokenValues, token)
	}
	if authValues[0] != "" {
		t.Fatalf("Authorization header sent by default: %q", authValues[0])
	}
	if len(tokenHeaders) != 1 || tokenHeaders["X-Execution-Ledger-Ingest-Token"] != 1 {
		t.Fatalf("token carried under header names %v, want only X-Execution-Ledger-Ingest-Token", tokenHeaders)
	}
}

func TestBookTossOrderContract(t *testing.T) {
	const token = "private-fixture-token"
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		if r.Method != http.MethodPost || r.URL.Path != "/trading/api/execution-ledger/toss/orders/done" {
			t.Errorf("request = %s %s", r.Method, r.URL.Path)
		}
		if r.Header.Get("X-Execution-Ledger-Ingest-Token") != token || r.Header.Get("Content-Type") != "application/json" {
			t.Errorf("headers = %v", r.Header)
		}
		body, err := io.ReadAll(r.Body)
		if err != nil || string(body) != `{"order_id":"TOSS-1","event":"FILL"}` {
			t.Errorf("body = %q, err = %v", body, err)
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()
	client, err := sink.NewClient(sink.HTTPConfig{URL: server.URL + "/ingest", Token: token, Timeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	if err := client.BookTossOrder(context.Background(), sink.TossOrderDone{OrderID: "TOSS-1", Event: "FILL"}); err != nil {
		t.Fatal(err)
	}
	if got := requests.Load(); got != 1 {
		t.Fatalf("requests = %d, want 1", got)
	}
}

// TestIngestAuthHeaderRejected proves the contract mimic above actually
// enforces auth: a wrong token value is refused with 401 exactly as the
// auto_trader middleware does, and the client error exposes only the code.
func TestIngestAuthHeaderRejected(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		if request.Header.Get("X-Execution-Ledger-Ingest-Token") != "test-token" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		_, _ = w.Write([]byte(`{"source":"fillwire","source_run_id":null,"received":1,"accepted":1,"rejected":0,"results":[{"status":"inserted","row_id":1,"reason":null}]}`))
	}))
	defer server.Close()
	client, err := sink.NewClient(sink.HTTPConfig{URL: server.URL, Token: "wrong-token", Timeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	_, err = client.Post(context.Background(), []decode.Record{fixtureRecord(1)})
	var status *sink.HTTPStatusError
	if !errors.As(err, &status) || status.StatusCode != http.StatusUnauthorized {
		t.Fatalf("Post error = %v, want HTTPStatusError 401", err)
	}
	if strings.Contains(err.Error(), "wrong-token") {
		t.Fatalf("status error leaked token: %v", err)
	}
}

// TestIngestAuthHeaderOverride sends the token under a configured name —
// including the edge case where the name is literally Authorization, which
// must still carry the raw token with no Bearer prefix.
func TestIngestAuthHeaderOverride(t *testing.T) {
	const token = "test-token"
	for _, name := range []string{"X-Desk-Ingest-Token", "Authorization"} {
		t.Run(name, func(t *testing.T) {
			var seenValue, seenDefault, seenAuth string
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
				seenValue = request.Header.Get(name)
				seenDefault = request.Header.Get("X-Execution-Ledger-Ingest-Token")
				seenAuth = request.Header.Get("Authorization")
				if seenValue != token {
					w.WriteHeader(http.StatusUnauthorized)
					return
				}
				_, _ = w.Write([]byte(`{"source":"fillwire","source_run_id":null,"received":1,"accepted":1,"rejected":0,"results":[{"status":"inserted","row_id":1,"reason":null}]}`))
			}))
			defer server.Close()
			client, err := sink.NewClient(sink.HTTPConfig{URL: server.URL, Token: token, TokenHeader: name, Timeout: time.Second})
			if err != nil {
				t.Fatal(err)
			}
			if _, err := client.Post(context.Background(), []decode.Record{fixtureRecord(1)}); err != nil {
				t.Fatalf("Post = %v, want configured header to authenticate", err)
			}
			if seenValue != token {
				t.Fatalf("header %s value = %q, want verbatim %q", name, seenValue, token)
			}
			if name == "Authorization" {
				if seenAuth != token {
					t.Fatalf("configured Authorization value = %q, want raw %q", seenAuth, token)
				}
			} else {
				if seenAuth != "" {
					t.Fatalf("Authorization header sent while overridden: %q", seenAuth)
				}
				if seenDefault != "" {
					t.Fatalf("default header sent while overridden: %q", seenDefault)
				}
			}
		})
	}
}

func TestValidateIngestTokenHeader(t *testing.T) {
	for _, name := range []string{
		sink.DefaultIngestTokenHeader, "Authorization", "X-Custom_Token.1",
		"a!#$%&'*+-.^_`|~z09",
	} {
		if err := sink.ValidateIngestTokenHeader(name); err != nil {
			t.Fatalf("ValidateIngestTokenHeader(%q) = %v, want nil", name, err)
		}
	}
	for _, name := range []string{
		"", " ", "Bad Header", "X/Bad", "X:Bad", "X@Bad", "(x)", "x,", "헤더", "X-\xff",
	} {
		err := sink.ValidateIngestTokenHeader(name)
		if err == nil {
			t.Fatalf("ValidateIngestTokenHeader(%q) = nil, want error", name)
		}
		switch err.Error() {
		case "sink: ingest token header name is empty", "sink: ingest token header name is invalid":
		default:
			t.Fatalf("ValidateIngestTokenHeader(%q) error = %q, want a static message with no echo", name, err)
		}
	}
}

// TestNewClientRejectsInvalidTokenHeader keeps programmatic callers fail-closed
// even when they bypass config loading.
func TestNewClientRejectsInvalidTokenHeader(t *testing.T) {
	for _, name := range []string{"Bad Header", "X/Bad", " "} {
		if _, err := sink.NewClient(sink.HTTPConfig{URL: "https://example.invalid/ingest", Token: "test-token", TokenHeader: name, Timeout: time.Second}); err == nil {
			t.Fatalf("NewClient accepted TokenHeader %q", name)
		}
	}
}

func testQueue(t *testing.T, consumer string, batchSize int64, claimMinIdle time.Duration) (*redis.Client, *stream.Queue, *decode.Counters) {
	t.Helper()
	_, client := testutil.Redis(t)
	counters := decode.NewCounters()
	queue, err := stream.New(client, stream.Config{
		Key: "fills:kis", MaxLen: 1000, Group: "fillwire-ingest", Consumer: consumer,
		BatchSize: batchSize, Block: time.Millisecond, ClaimMinIdle: claimMinIdle, Counters: counters,
	})
	if err != nil {
		t.Fatal(err)
	}
	return client, queue, counters
}

func testRunner(t *testing.T, queue *stream.Queue, url string, counters *decode.Counters) *sink.Runner {
	return testRunnerWithLogger(t, queue, url, counters, nil)
}

func testRunnerWithLogger(t *testing.T, queue *stream.Queue, url string, counters *decode.Counters, logger *slog.Logger) *sink.Runner {
	t.Helper()
	client, err := sink.NewClient(sink.HTTPConfig{URL: url, Token: "test-token", Timeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	runner, err := sink.NewRunner(queue, client, sink.Config{RetryMin: time.Millisecond, RetryMax: 5 * time.Millisecond, Factor: 2, Logger: logger, Counters: counters})
	if err != nil {
		t.Fatal(err)
	}
	return runner
}

func jsonTestLogger() (*slog.Logger, *bytes.Buffer) {
	logs := &bytes.Buffer{}
	return slog.New(slog.NewJSONHandler(logs, nil)), logs
}

func jsonLogRecords(t *testing.T, raw string) []map[string]any {
	t.Helper()
	if strings.TrimSpace(raw) == "" {
		return nil
	}
	lines := strings.Split(strings.TrimSpace(raw), "\n")
	records := make([]map[string]any, 0, len(lines))
	for _, line := range lines {
		var record map[string]any
		if err := json.Unmarshal([]byte(line), &record); err != nil {
			t.Fatalf("invalid JSON log record %q: %v", line, err)
		}
		records = append(records, record)
	}
	return records
}

func fixtureRecord(index int) decode.Record {
	orderID := fmt.Sprintf("ORDER-%03d", index)
	fields := []string{"HTS_EXAMPLE", "00000000", orderID, "0000000000", "02", "0", "00", "0", "005930", "3", "71200", "093015", "0", "2", "2", "00000", "5", "", "0", "1", "Y", "", "10", "", "EXAMPLE", "71500"}
	return decode.Record{
		Broker: "kis", AccountMode: "live", Venue: "krx", InstrumentType: "equity_kr",
		Symbol: "005930", RawSymbol: "005930", Side: "buy", BrokerOrderID: orderID,
		FillSeq: int64(1000 + index), FilledQty: "3", FilledPrice: "71200", FeeCurrency: "KRW",
		FilledAt: time.Date(2026, time.September, 7, 9, 30, 15, 0, time.FixedZone("KST", 9*60*60)), Currency: "KRW",
		RawPayloadJSON: decode.RawPayload{TR: "H0STCNI0", Fields: fields, ReceivedAt: time.Date(2026, time.September, 7, 9, 30, 20, 0, time.FixedZone("KST", 9*60*60))},
	}
}

func waitPending(t *testing.T, client *redis.Client, want int64) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		pending, err := client.XPending(context.Background(), "fills:kis", "fillwire-ingest").Result()
		if err == nil && pending.Count == want {
			return
		}
		time.Sleep(time.Millisecond)
	}
	pending, err := client.XPending(context.Background(), "fills:kis", "fillwire-ingest").Result()
	t.Fatalf("pending = %+v, %v; want %d", pending, err, want)
}

func join(parts []string) string {
	if len(parts) == 0 {
		return ""
	}
	result := parts[0]
	for _, part := range parts[1:] {
		result += "," + part
	}
	return result
}

// handlerFailure moves assertions out of httptest handler goroutines. Calling
// Fatal there invokes Goexit only in the handler and can leave Server.Close
// waiting forever after an earlier assertion failure.
type handlerFailure struct {
	mu  sync.Mutex
	err error
}

func (f *handlerFailure) set(err error) {
	if err == nil {
		return
	}
	f.mu.Lock()
	if f.err == nil {
		f.err = err
	}
	f.mu.Unlock()
}

func (f *handlerFailure) assert(t *testing.T) {
	t.Helper()
	f.mu.Lock()
	err := f.err
	f.mu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
}
