package krtradingflags

import (
	"archive/zip"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"
)

var testObservedAt = time.Date(2026, 12, 21, 7, 0, 5, 0, time.UTC)

type fakeFetcher struct {
	zips         map[string][]byte
	zipErr       map[string]error
	naverPayload []byte
	naverErr     error
	zipCalls     []string
	naverCalls   []int
}

func (f *fakeFetcher) KISMasterZip(_ context.Context, zipName string) ([]byte, error) {
	f.zipCalls = append(f.zipCalls, zipName)
	if err := f.zipErr[zipName]; err != nil {
		return nil, err
	}
	return f.zips[zipName], nil
}

func (f *fakeFetcher) NaverStatus(_ context.Context, pageSize int) ([]byte, error) {
	f.naverCalls = append(f.naverCalls, pageSize)
	if f.naverErr != nil {
		return nil, f.naverErr
	}
	return f.naverPayload, nil
}

func fixtureFetcher(t *testing.T) *fakeFetcher {
	t.Helper()
	return &fakeFetcher{
		zips: map[string][]byte{
			KOSPIZipName:  readTestdata(t, KOSPIZipName),
			KOSDAQZipName: readTestdata(t, KOSDAQZipName),
		},
		naverPayload: readTestdata(t, "naver_management_sample.json"),
	}
}

type fakeWriter struct {
	rows   []Row
	stored map[RowKey]Row
	calls  int
	err    error
}

func newFakeWriter() *fakeWriter {
	return &fakeWriter{stored: map[RowKey]Row{}}
}

func (w *fakeWriter) Upsert(_ context.Context, rows []Row) (WriteStats, error) {
	w.calls++
	if w.err != nil {
		return WriteStats{}, w.err
	}
	w.rows = append(w.rows, rows...)
	for _, row := range rows {
		w.stored[rowKey(row)] = row
	}
	return WriteStats{Attempted: len(rows), Written: len(rows)}, nil
}

func goldenRows(t *testing.T, golden goldenFile, observedAt time.Time) []Row {
	t.Helper()
	rows := make([]Row, 0, len(golden.Observations))
	for _, obs := range golden.Observations {
		row := Row{
			Symbol:        obs.Symbol,
			Category:      obs.Category,
			State:         obs.State,
			ReasonCode:    obs.ReasonCode,
			EffectiveDate: obs.EffectiveDate,
			Source:        obs.Source,
			ObservedAt:    observedAt.UTC(),
		}
		if obs.RawCode != "" {
			raw := obs.RawCode
			row.RawCode = &raw
		}
		rows = append(rows, row)
	}
	return rows
}

func TestRefuseIfMostlyUnmapped(t *testing.T) {
	makeObs := func(i int, state string) Observation {
		return Observation{
			Symbol:   fmt.Sprintf("A%05d", i),
			Category: CategoryTradingHalt,
			State:    state,
			Source:   SourceKISMaster,
		}
	}
	unmapped := make([]Observation, 20)
	for i := range unmapped {
		unmapped[i] = makeObs(i, StateUnmapped)
	}
	err := RefuseIfMostlyUnmapped(unmapped)
	var flagErr *Error
	if !errors.As(err, &flagErr) || flagErr.Reason != "mostly_unmapped" || flagErr.Code() != "mostly_unmapped" {
		t.Fatalf("error %v", err)
	}
	if !strings.Contains(err.Error(), "refusing KIS master write: trading_halt unmapped 20/20") {
		t.Fatalf("message %q", err.Error())
	}

	mapped := make([]Observation, 19)
	for i := range mapped {
		mapped[i] = makeObs(i, "none")
	}
	mapped = append(mapped, makeObs(99, "halted"))
	if err := RefuseIfMostlyUnmapped(mapped); err != nil {
		t.Fatalf("mapped category refused: %v", err)
	}

	if err := RefuseIfMostlyUnmapped(unmapped[:5]); err != nil {
		t.Fatalf("small sample judged: %v", err)
	}

	half := make([]Observation, 20)
	for i := range half {
		state := "none"
		if i < 10 {
			state = StateUnmapped
		}
		half[i] = makeObs(i, state)
	}
	if err := RefuseIfMostlyUnmapped(half); err != nil {
		t.Fatalf("exactly half unmapped refused: %v", err)
	}
}

func TestRowsFromObservationsKeepsLastReadingAndSorts(t *testing.T) {
	reason := "6045"
	date := "2026-06-10"
	observations := []Observation{
		{Symbol: "005930", Category: CategoryTradingHalt, State: "none", Source: SourceKISMaster, RawCode: "N"},
		{Symbol: "005930", Category: CategoryTradingHalt, State: "halted", Source: SourceNaverIntraday, RawCode: "Y", ReasonCode: &reason, EffectiveDate: &date},
		{Symbol: "005930", Category: CategoryManagement, State: StateUnmapped, Source: SourceKISMaster, RawCode: ""},
	}
	rows := RowsFromObservations(observations, testObservedAt)
	if len(rows) != 2 {
		t.Fatalf("rows %+v", rows)
	}
	if rows[0].Category != CategoryManagement || rows[1].Category != CategoryTradingHalt {
		t.Fatalf("order %+v", rows)
	}
	if rows[0].RawCode != nil {
		t.Fatalf("empty raw_code should be nil: %+v", rows[0])
	}
	last := rows[1]
	if last.State != "halted" || last.Source != SourceNaverIntraday || last.RawCode == nil || *last.RawCode != "Y" ||
		last.ReasonCode == nil || *last.ReasonCode != "6045" || last.EffectiveDate == nil || *last.EffectiveDate != "2026-06-10" {
		t.Fatalf("last reading not kept: %+v", last)
	}
	if !last.ObservedAt.Equal(testObservedAt) {
		t.Fatalf("observed_at %v", last.ObservedAt)
	}
}

func TestValidateRowsRefusesInvalidRowsBeforeAnyDatabaseCall(t *testing.T) {
	long := strings.Repeat("x", 21)
	badDate := "2026-02-30"
	cases := map[string]Row{
		"bad symbol":   {Symbol: "12345", Category: CategoryTradingHalt, State: "none", Source: SourceKISMaster, ObservedAt: testObservedAt},
		"bad category": {Symbol: "005930", Category: "other", State: "none", Source: SourceKISMaster, ObservedAt: testObservedAt},
		"bad state":    {Symbol: "005930", Category: CategoryManagement, State: "halted", Source: SourceKISMaster, ObservedAt: testObservedAt},
		"bad source":   {Symbol: "005930", Category: CategoryTradingHalt, State: "none", Source: "scraper", ObservedAt: testObservedAt},
		"long raw":     {Symbol: "005930", Category: CategoryTradingHalt, State: "none", Source: SourceKISMaster, RawCode: &long, ObservedAt: testObservedAt},
		"bad date":     {Symbol: "005930", Category: CategoryTradingHalt, State: "none", Source: SourceKISMaster, EffectiveDate: &badDate, ObservedAt: testObservedAt},
		"no observed":  {Symbol: "005930", Category: CategoryTradingHalt, State: "none", Source: SourceKISMaster},
	}
	for name, row := range cases {
		err := ValidateRows([]Row{row})
		var flagErr *Error
		if !errors.As(err, &flagErr) || flagErr.Reason != "invalid_row" {
			t.Errorf("%s: error %v", name, err)
		}
		if _, err := (&PGStore{}).Upsert(context.Background(), []Row{row}); err == nil {
			t.Errorf("%s: PGStore accepted invalid row without a database", name)
		}
	}
}

func TestUpsertSQLCarriesTheWriteGuard(t *testing.T) {
	sql := UpsertSQL(2)
	if !strings.Contains(sql, "ON CONFLICT (symbol, category) DO UPDATE") {
		t.Fatalf("upsert sql %s", sql)
	}
	if !strings.Contains(sql, "public.kr_symbol_trading_flags.observed_at <= EXCLUDED.observed_at") {
		t.Fatalf("newer-only guard missing: %s", sql)
	}
	if !strings.Contains(sql, "EXCLUDED.state <> 'unmapped' OR public.kr_symbol_trading_flags.state = 'unmapped'") {
		t.Fatalf("unmapped guard missing: %s", sql)
	}
	if !strings.Contains(sql, "updated_at = now()") {
		t.Fatalf("updated_at not set: %s", sql)
	}
	if strings.Count(sql, "::text::date") != 2 || strings.Count(sql, "::timestamptz") != 2 {
		t.Fatalf("placeholder count wrong: %s", sql)
	}
	if strings.Contains(strings.ToUpper(sql), "DELETE") {
		t.Fatalf("upsert must never delete: %s", sql)
	}
}

func TestSyncKISMasterDryRunReturnsGoldenRowsAndWritesNothing(t *testing.T) {
	fetcher := fixtureFetcher(t)
	writer := newFakeWriter()
	summary, err := SyncKISMaster(context.Background(), fetcher, writer, testObservedAt, true)
	if err != nil {
		t.Fatal(err)
	}
	if writer.calls != 0 {
		t.Fatalf("dry run called the writer %d times", writer.calls)
	}
	if summary.Source != SourceKISMaster || !summary.DryRun || summary.Write != nil {
		t.Fatalf("summary %+v", summary)
	}
	if summary.Symbols != 5 || summary.Observations != 20 || summary.SkippedRows != 2 {
		t.Fatalf("counts %+v", summary)
	}
	golden := loadGolden(t, "kis_master_golden.json")
	want := goldenRows(t, golden, testObservedAt)
	if !reflect.DeepEqual(summary.Rows, want) {
		t.Fatalf("rows differ:\ngot  %+v\nwant %+v", summary.Rows, want)
	}
	if summary.ByState["market_alert:unmapped"] != 1 || summary.ByState["trading_halt:halted"] != 2 {
		t.Fatalf("by_state %+v", summary.ByState)
	}
}

func TestSyncKISMasterWritePassesGuardedRowsToWriter(t *testing.T) {
	fetcher := fixtureFetcher(t)
	writer := newFakeWriter()
	summary, err := SyncKISMaster(context.Background(), fetcher, writer, testObservedAt, false)
	if err != nil {
		t.Fatal(err)
	}
	if writer.calls != 1 || len(writer.rows) != 20 {
		t.Fatalf("writer calls=%d rows=%d", writer.calls, len(writer.rows))
	}
	if summary.Write == nil || summary.Write.Attempted != 20 || summary.Write.Written != 20 || summary.Write.Guarded != 0 {
		t.Fatalf("write stats %+v", summary.Write)
	}
	if len(summary.Rows) != 0 {
		t.Fatalf("write summary carries dry-run rows: %d", len(summary.Rows))
	}
}

func TestSyncKISMasterRefusesMostlyUnmappedBeforeWrite(t *testing.T) {
	var lines []string
	for i := 0; i < 20; i++ {
		lines = append(lines, string(buildMasterRow(fmt.Sprintf("A%05d", i), kospiWidths, kospiFieldIndex, map[string]string{})))
	}
	kospiZip := makeZip(t, "kospi_code.mst", strings.Join(lines, "\r\n")+"\r\n")
	// KOSDAQ has one usable row so the refusal is the unmapped guard, not an
	// empty exchange.
	kosdaqLine := string(buildMasterRow("068270", kosdaqWidths, kosdaqFieldIndex, map[string]string{
		"trading_halt": "N", "delisting_trade": "N", "management": "N", "market_alert": "00",
	}))
	kosdaqZip := makeZip(t, "kosdaq_code.mst", kosdaqLine+"\r\n")
	fetcher := &fakeFetcher{zips: map[string][]byte{KOSPIZipName: kospiZip, KOSDAQZipName: kosdaqZip}}
	writer := newFakeWriter()
	_, err := SyncKISMaster(context.Background(), fetcher, writer, testObservedAt, false)
	var flagErr *Error
	if !errors.As(err, &flagErr) || flagErr.Reason != "mostly_unmapped" {
		t.Fatalf("error %v", err)
	}
	if writer.calls != 0 {
		t.Fatalf("writer called %d times", writer.calls)
	}
	if len(fetcher.zipCalls) != 2 {
		t.Fatalf("fetches %v", fetcher.zipCalls)
	}
}

func TestSyncKISMasterRefusesArchiveWithNoUsableRows(t *testing.T) {
	validKosdaq := makeZip(t, "kosdaq_code.mst", string(buildMasterRow("068270", kosdaqWidths, kosdaqFieldIndex, map[string]string{
		"trading_halt": "N", "delisting_trade": "N", "management": "N", "market_alert": "00",
	}))+"\r\n")
	validKospi := readTestdata(t, KOSPIZipName)
	cases := []struct {
		name   string
		kospi  []byte
		kosdaq []byte
	}{
		{"empty KOSPI member", makeZip(t, "kospi_code.mst", ""), validKosdaq},
		{"all-skipped KOSPI rows", makeZip(t, "kospi_code.mst", "short\r\n"+string(buildMasterRow("12", kospiWidths, kospiFieldIndex, map[string]string{}))+"\r\n"), validKosdaq},
		{"empty KOSDAQ member", validKospi, makeZip(t, "kosdaq_code.mst", "")},
		{"all-skipped KOSDAQ rows", validKospi, makeZip(t, "kosdaq_code.mst", "short\r\n")},
	}
	for _, tc := range cases {
		fetcher := &fakeFetcher{zips: map[string][]byte{KOSPIZipName: tc.kospi, KOSDAQZipName: tc.kosdaq}}
		writer := newFakeWriter()
		_, err := SyncKISMaster(context.Background(), fetcher, writer, testObservedAt, false)
		var flagErr *Error
		if !errors.As(err, &flagErr) || flagErr.Reason != "bad_response" {
			t.Errorf("%s: error %v", tc.name, err)
		}
		if writer.calls != 0 {
			t.Errorf("%s: writer called %d times", tc.name, writer.calls)
		}
	}
}

func TestSyncKISMasterFetchFailureWritesNothing(t *testing.T) {
	fetcher := fixtureFetcher(t)
	fetcher.zipErr = map[string]error{KOSDAQZipName: httpError("http_5xx", "provider returned HTTP 503")}
	writer := newFakeWriter()
	_, err := SyncKISMaster(context.Background(), fetcher, writer, testObservedAt, false)
	var flagErr *Error
	if !errors.As(err, &flagErr) || flagErr.Code() != "http_5xx" {
		t.Fatalf("error %v", err)
	}
	if writer.calls != 0 {
		t.Fatalf("writer called %d times", writer.calls)
	}
}

func TestSyncNaverIntradayDryRunReturnsGoldenRowsAndWritesNothing(t *testing.T) {
	fetcher := fixtureFetcher(t)
	writer := newFakeWriter()
	summary, err := SyncNaverIntraday(context.Background(), fetcher, writer, testObservedAt, DefaultNaverPageSize, true)
	if err != nil {
		t.Fatal(err)
	}
	if writer.calls != 0 {
		t.Fatalf("dry run called the writer %d times", writer.calls)
	}
	if len(fetcher.naverCalls) != 1 || fetcher.naverCalls[0] != DefaultNaverPageSize {
		t.Fatalf("page size calls %v", fetcher.naverCalls)
	}
	if summary.Source != SourceNaverIntraday || !summary.DryRun || summary.Write != nil {
		t.Fatalf("summary %+v", summary)
	}
	if summary.Symbols != 5 || summary.Observations != 15 || summary.SkippedRows != 0 {
		t.Fatalf("counts %+v", summary)
	}
	golden := loadGolden(t, "naver_golden.json")
	want := goldenRows(t, golden, testObservedAt)
	if !reflect.DeepEqual(summary.Rows, want) {
		t.Fatalf("rows differ:\ngot  %+v\nwant %+v", summary.Rows, want)
	}
}

func TestSyncNaverIntradayEmptyListDryRunEmitsRowsArray(t *testing.T) {
	fetcher := fixtureFetcher(t)
	fetcher.naverPayload = []byte(`[]`)
	writer := newFakeWriter()
	summary, err := SyncNaverIntraday(context.Background(), fetcher, writer, testObservedAt, DefaultNaverPageSize, true)
	if err != nil {
		t.Fatal(err)
	}
	if writer.calls != 0 || summary.Write != nil {
		t.Fatalf("empty dry run wrote: calls=%d write=%+v", writer.calls, summary.Write)
	}
	if summary.Rows == nil || len(summary.Rows) != 0 {
		t.Fatalf("empty dry run rows must be an empty non-nil slice: %#v", summary.Rows)
	}
	encoded, err := json.Marshal(summary)
	if err != nil {
		t.Fatal(err)
	}
	var decoded map[string]json.RawMessage
	if err := json.Unmarshal(encoded, &decoded); err != nil {
		t.Fatal(err)
	}
	if string(decoded["rows"]) != "[]" {
		t.Fatalf("empty dry-run JSON rows = %s, want []", decoded["rows"])
	}
	if string(decoded["source"]) != `"naver_intraday"` {
		t.Fatalf("empty dry-run JSON source = %s", decoded["source"])
	}
}

func TestSyncSummaryRowsFieldIsNullForWrite(t *testing.T) {
	summary, err := SyncNaverIntraday(context.Background(), fixtureFetcher(t), newFakeWriter(), testObservedAt, DefaultNaverPageSize, false)
	if err != nil {
		t.Fatal(err)
	}
	encoded, err := json.Marshal(summary)
	if err != nil {
		t.Fatal(err)
	}
	var decoded map[string]json.RawMessage
	if err := json.Unmarshal(encoded, &decoded); err != nil {
		t.Fatal(err)
	}
	if string(decoded["rows"]) != "null" {
		t.Fatalf("write summary JSON rows = %s, want null", decoded["rows"])
	}
}

func TestSyncNaverIntradayDoesNotClearSymbolsAbsentFromTheList(t *testing.T) {
	fetcher := fixtureFetcher(t)
	writer := newFakeWriter()
	reason := "6045"
	existing := Row{
		Symbol: "005930", Category: CategoryManagement, State: "designated", Source: SourceKISMaster,
		RawCode: strPtr("Y"), ReasonCode: &reason, ObservedAt: testObservedAt.Add(-time.Hour),
	}
	writer.stored[rowKey(existing)] = existing
	writer.rows = append(writer.rows, existing)

	if _, err := SyncNaverIntraday(context.Background(), fetcher, writer, testObservedAt, DefaultNaverPageSize, false); err != nil {
		t.Fatal(err)
	}
	listed := map[string]bool{"724900": true, "724901": true, "724902": true, "724903": true, "724904": true}
	for _, row := range writer.rows[1:] {
		if !listed[row.Symbol] {
			t.Fatalf("wrote a symbol absent from the Naver list: %+v", row)
		}
	}
	if got, ok := writer.stored[rowKey(existing)]; !ok || got.State != "designated" || got.Source != SourceKISMaster {
		t.Fatalf("absent symbol was cleared or changed: %+v ok=%v", got, ok)
	}
	if len(writer.stored) != len(listed)*3+1 {
		t.Fatalf("stored rows %d", len(writer.stored))
	}
}

func TestSyncNaverIntradayShapeErrorWritesNothing(t *testing.T) {
	fetcher := fixtureFetcher(t)
	fetcher.naverPayload = []byte(`{"error":"x"}`)
	writer := newFakeWriter()
	_, err := SyncNaverIntraday(context.Background(), fetcher, writer, testObservedAt, DefaultNaverPageSize, false)
	var flagErr *Error
	if !errors.As(err, &flagErr) || flagErr.Reason != "shape" {
		t.Fatalf("error %v", err)
	}
	if writer.calls != 0 {
		t.Fatalf("writer called %d times", writer.calls)
	}
}

func TestSyncNaverIntradayPageSizeOutOfRange(t *testing.T) {
	for _, pageSize := range []int{0, -1, MaxNaverPageSize + 1} {
		fetcher := fixtureFetcher(t)
		_, err := SyncNaverIntraday(context.Background(), fetcher, nil, testObservedAt, pageSize, true)
		var flagErr *Error
		if !errors.As(err, &flagErr) || flagErr.Reason != "bad_request" {
			t.Fatalf("page size %d: error %v", pageSize, err)
		}
		if len(fetcher.naverCalls) != 0 {
			t.Fatalf("page size %d fetched anyway", pageSize)
		}
	}
}

func TestSyncWriteModeNeedsAWriter(t *testing.T) {
	_, err := SyncKISMaster(context.Background(), fixtureFetcher(t), nil, testObservedAt, false)
	var flagErr *Error
	if !errors.As(err, &flagErr) || flagErr.Code() != "store" {
		t.Fatalf("error %v", err)
	}
}

func strPtr(value string) *string { return &value }

func makeZip(t *testing.T, member, content string) []byte {
	t.Helper()
	var buffer bytes.Buffer
	archive := zip.NewWriter(&buffer)
	handle, err := archive.Create(member)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := handle.Write([]byte(content)); err != nil {
		t.Fatal(err)
	}
	if err := archive.Close(); err != nil {
		t.Fatal(err)
	}
	return buffer.Bytes()
}
