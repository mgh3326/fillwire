package usminute

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/mgh3326/fillwire/internal/marketminute"
)

type fakeStore struct {
	present map[Key]bool
	fail    map[string]error // by symbol
	calls   [][]Row
}

func (s *fakeStore) Insert(_ context.Context, rows []Row) (int, error) {
	s.calls = append(s.calls, rows)
	if err := s.fail[rows[0].Symbol]; err != nil {
		return 0, err
	}
	inserted := 0
	for _, row := range rows {
		if !s.present[row.Key()] {
			s.present[row.Key()] = true
			inserted++
		}
	}
	return inserted, nil
}

func TestSinkModesAndConfig(t *testing.T) {
	if _, err := ParseMode("on"); err == nil {
		t.Fatal("unknown mode accepted")
	}
	if _, err := NewSink(Config{Mode: ModeOff}); err == nil {
		t.Fatal("off sink built")
	}
	if _, err := NewSink(Config{Mode: ModeShadow}); !errors.Is(err, ErrShadowRequired) {
		t.Fatalf("shadow without file: %v", err)
	}
	if _, err := NewSink(Config{Mode: ModeWrite}); !errors.Is(err, ErrStoreRequired) {
		t.Fatalf("write without store: %v", err)
	}
}

func writeBars(t *testing.T, sink *Sink, bars ...struct {
	symbol, venue string
	minute        int
}) {
	t.Helper()
	for _, item := range bars {
		bar := usBar(item.venue, SegmentRegular, start.Add(time.Duration(item.minute)*time.Minute))
		bar.Symbol = item.symbol
		bar.ReceivedAt = start.Add(time.Hour)
		if err := sink.Write(context.Background(), bar); err != nil {
			t.Fatal(err)
		}
	}
}

type spec = struct {
	symbol, venue string
	minute        int
}

func TestWriteModeInsertsOneGroupPerSymbolVenueAndCountsPresentRows(t *testing.T) {
	store := &fakeStore{present: map[Key]bool{}}
	sink, err := NewSink(Config{Mode: ModeWrite, Store: store, Clock: func() time.Time { return start }})
	if err != nil {
		t.Fatal(err)
	}
	writeBars(t, sink, spec{"NVDA", "NASD", 0}, spec{"IBM", "NYSE", 0}, spec{"NVDA", "NASD", 1})
	// A KR bar is dropped and counted.
	kr := usBar("KRX", "KRX_REGULAR", start)
	if err := sink.Write(context.Background(), kr); err != nil {
		t.Fatal(err)
	}
	if err := sink.Flush(); err != nil {
		t.Fatal(err)
	}
	if len(store.calls) != 2 || len(store.calls[0]) != 2 || store.calls[0][0].Symbol != "NVDA" || store.calls[1][0].Symbol != "IBM" {
		t.Fatalf("groups = %+v", store.calls)
	}
	// The same rows again: already present.
	writeBars(t, sink, spec{"NVDA", "NASD", 1})
	if err := sink.Flush(); err != nil {
		t.Fatal(err)
	}
	report := sink.Snapshot()
	if report.Inserted != 3 || report.AlreadyPresent != 1 || report.OtherMarket != 1 || report.Rows != 4 || report.ByVenue["NASD"] != 3 {
		t.Fatalf("report = %+v", report)
	}
	for _, call := range store.calls {
		for _, row := range call {
			if row.BatchID != report.BatchID || !row.RetrievedAt.Equal(start.Add(time.Hour)) {
				t.Fatalf("row %+v: batch or receipt", row)
			}
		}
	}
}

func TestFailedGroupIsReportedAndRetriedWithItsFirstReceipt(t *testing.T) {
	store := &fakeStore{present: map[Key]bool{}, fail: map[string]error{"IBM": &pgconn.PgError{Code: "42501", Message: "permission denied for table secret"}}}
	var logs []string
	sink, err := NewSink(Config{Mode: ModeWrite, Store: store, Logf: func(format string, args ...any) {
		logs = append(logs, format)
	}})
	if err != nil {
		t.Fatal(err)
	}
	writeBars(t, sink, spec{"IBM", "NYSE", 0}, spec{"NVDA", "NASD", 0})
	if err := sink.Flush(); err != nil {
		t.Fatal(err)
	}
	report := sink.Snapshot()
	if report.Inserted != 1 || len(report.WriteErrors) != 1 || report.WriteErrors[0].Class != "insufficient_privilege" || report.RetryPending != 1 {
		t.Fatalf("report = %+v", report)
	}
	for _, line := range logs {
		if strings.Contains(line, "secret") {
			t.Fatal("a driver message reached the log")
		}
	}
	// The store recovers: the next flush writes the kept row, though the
	// poller never re-emits it.
	delete(store.fail, "IBM")
	if err := sink.Flush(); err != nil {
		t.Fatal(err)
	}
	last := store.calls[len(store.calls)-1]
	if len(last) != 1 || last[0].Symbol != "IBM" || !last[0].RetrievedAt.Equal(start.Add(time.Hour)) {
		t.Fatalf("retry = %+v", last)
	}
	if report := sink.Snapshot(); report.Inserted != 2 || report.RetryPending != 0 {
		t.Fatalf("report after retry = %+v", report)
	}
}

func TestRetryQueueOverflowReportsDroppedRows(t *testing.T) {
	store := &fakeStore{present: map[Key]bool{}, fail: map[string]error{"NVDA": errors.New("store unavailable")}}
	sink, err := NewSink(Config{Mode: ModeWrite, Store: store})
	if err != nil {
		t.Fatal(err)
	}
	for minute := range maxRetryRows + 1 {
		at := start.Add(time.Duration(minute) * time.Minute)
		bar := usBar("NASD", SegmentRegular, at)
		bar.Symbol = "NVDA"
		bar.ReceivedAt = at.Add(time.Hour)
		if err := sink.Write(context.Background(), bar); err != nil {
			t.Fatal(err)
		}
	}
	report, err := sink.StartBatch(start.Add(time.Duration(maxRetryRows+2) * time.Minute))
	if err != nil || report.RetryDropped != 1 || report.RetryPending != maxRetryRows {
		t.Fatalf("report=%+v err=%v", report, err)
	}
}

func TestShadowModeWritesLinesAndStartBatchRotates(t *testing.T) {
	var out bytes.Buffer
	sink, err := NewSink(Config{Mode: ModeShadow, Shadow: &out})
	if err != nil {
		t.Fatal(err)
	}
	writeBars(t, sink, spec{"NVDA", "NASD", 0}, spec{"NVDA", "NASD", 1})
	refused := usBar("NASD", SegmentDay, start)
	refused.ReceivedAt = start.Add(time.Hour)
	_ = sink.Write(context.Background(), refused)
	first := sink.Snapshot().BatchID
	report, err := sink.StartBatch(start.Add(5 * time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	if report.Shadowed != 2 || report.Refused != 1 || report.BatchID != first || sink.Snapshot().BatchID == first {
		t.Fatalf("report = %+v next=%s", report, sink.Snapshot().BatchID)
	}
	rows, err := ReadRows(&out)
	if err != nil || len(rows) != 2 || rows[1].TimeUTC != start.Add(time.Minute) || rows[0].BatchID != first {
		t.Fatalf("rows = %+v err=%v", rows, err)
	}
}

func TestBackfillFailureLeavesLiveRetryQueueIntact(t *testing.T) {
	ctx := context.Background()
	store := &fakeStore{present: map[Key]bool{}, fail: map[string]error{
		"IBM": errors.New("fixture failure"), "NVDA": errors.New("fixture failure"),
	}}
	sink, err := NewSink(Config{Mode: ModeWrite, Store: store})
	if err != nil {
		t.Fatal(err)
	}
	writeBars(t, sink, spec{"IBM", "NYSE", 3})
	if err := sink.Flush(); err != nil {
		t.Fatal(err)
	}
	backfill := usBar("NASD", SegmentRegular, start)
	backfill.Symbol = "NVDA"
	backfill.ReceivedAt = start.Add(time.Hour)
	if err := sink.WriteBackfill(ctx, []marketminute.Bar{backfill}, nil); err == nil {
		t.Fatal("failed historical key was acknowledged")
	}
	if len(sink.retry) != 1 || sink.retry[0].Symbol != "IBM" || len(sink.pending) != 0 {
		t.Fatalf("backfill changed the live queues: retry=%v, pending=%v", sink.retry, sink.pending)
	}
	delete(store.fail, "IBM")
	if err := sink.Flush(); err != nil {
		t.Fatal(err)
	}
	if len(store.calls) != 3 || store.calls[2][0].Symbol != "IBM" || sink.Snapshot().RetryPending != 0 {
		t.Fatalf("only the live row should be retried at flush: %v", store.calls)
	}
	delete(store.fail, "NVDA")
	if err := sink.WriteBackfill(ctx, []marketminute.Bar{backfill}, nil); err != nil {
		t.Fatalf("full frame must reach the store even without fresh shadow rows: %v", err)
	}
	if len(store.calls) != 4 || store.calls[3][0].Symbol != "NVDA" {
		t.Fatalf("rewalk was not written: %v", store.calls)
	}
}

func TestRecoveryBatchCannotMasqueradeAsALiveReceipt(t *testing.T) {
	store := &fakeStore{present: map[Key]bool{}}
	sink, err := NewSink(Config{Mode: ModeWrite, Store: store})
	if err != nil {
		t.Fatal(err)
	}
	bar := usBar("NASD", SegmentRegular, start)
	bar.ReceivedAt = start.Add(time.Hour)
	if err := sink.WriteBackfill(context.Background(), []marketminute.Bar{bar}, nil); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(store.calls[0][0].BatchID, "backfill") {
		t.Fatalf("historical receipt has live batch ID %q", store.calls[0][0].BatchID)
	}
}

type shadowWriteCalls [][]byte

func (calls *shadowWriteCalls) Write(data []byte) (int, error) {
	*calls = append(*calls, bytes.Clone(data))
	return len(data), nil
}

func TestShadowWritesOneLinePerCallForLiveAndBackfill(t *testing.T) {
	var calls shadowWriteCalls
	sink, err := NewSink(Config{Mode: ModeShadow, Shadow: &calls})
	if err != nil {
		t.Fatal(err)
	}
	writeBars(t, sink, spec{"NVDA", "NASD", 2}, spec{"NVDA", "NASD", 3})
	if err := sink.Flush(); err != nil {
		t.Fatal(err)
	}
	backfill := []marketminute.Bar{
		usBar("NASD", SegmentRegular, start),
		usBar("NASD", SegmentRegular, start.Add(time.Minute)),
	}
	for i := range backfill {
		backfill[i].ReceivedAt = start.Add(time.Hour)
	}
	if err := sink.WriteBackfill(t.Context(), backfill, backfill); err != nil {
		t.Fatal(err)
	}

	if len(calls) != 4 {
		t.Fatalf("got %d writes for 4 rows", len(calls))
	}
	for i, line := range calls {
		rows, err := ReadRows(bytes.NewReader(line))
		if err != nil || !bytes.HasSuffix(line, []byte("\n")) || len(rows) != 1 {
			t.Fatalf("write %d: %q, err %v", i, line, err)
		}
		if strings.HasPrefix(rows[0].BatchID, "backfill-") != (i >= 2) {
			t.Fatalf("write %d: unexpected batch ID %q", i, rows[0].BatchID)
		}
	}
}
