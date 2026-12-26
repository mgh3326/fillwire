package symboluniverse

import (
	"archive/zip"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/mgh3326/fillwire/internal/eventscheduler"
	"github.com/mgh3326/fillwire/internal/kst"
	"golang.org/x/text/encoding/korean"
)

func masterZip(t *testing.T, name, content string) []byte {
	t.Helper()
	var data bytes.Buffer
	w := zip.NewWriter(&data)
	member, err := w.Create(strings.TrimSuffix(name, ".zip"))
	if err != nil {
		t.Fatal(err)
	}
	raw, err := korean.EUCKR.NewEncoder().Bytes([]byte(content))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := member.Write(raw); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	return data.Bytes()
}

func masterFetcher(t *testing.T, files map[string]string) Fetch {
	t.Helper()
	archives := make(map[string][]byte)
	for name, content := range files {
		archives[name] = masterZip(t, name, content)
	}
	return func(_ context.Context, name, url string) ([]byte, error) {
		if url != masterURL+name {
			t.Fatalf("unexpected master URL %q", url)
		}
		data, ok := archives[name]
		if !ok {
			return nil, errors.New("missing provider response")
		}
		return data, nil
	}
}

func krLine(symbol, name string, suffix int) string {
	encoded, _ := korean.EUCKR.NewEncoder().Bytes([]byte(name))
	return fmt.Sprintf("%-9s%-12s%s%s%s\r\n", symbol, "STD000000000", name,
		strings.Repeat(" ", 40-len(encoded)), strings.Repeat("0", suffix))
}

func krFiles() map[string]string {
	return map[string]string{
		"kospi_code.mst.zip":      krLine("005930", "삼성전자", 227) + krLine("F70100022", "특수코드", 227),
		"kosdaq_code.mst.zip":     krLine("1234", "테스트", 221),
		"nxt_kospi_code.mst.zip":  krLine("005930", "삼성전자", 227),
		"nxt_kosdaq_code.mst.zip": krLine("1234", "테스트", 221),
	}
}

func usLine(symbol, nameKR, nameEN string) string {
	return strings.Join([]string{"0", "1", "2", "3", symbol, "5", nameKR, nameEN}, "\t") +
		strings.Repeat("\t0", 16) + "\r\n"
}

func usFiles() map[string]string {
	return map[string]string{
		"nasmst.cod.zip": usLine("aapl", "애플", "Apple"),
		"nysmst.cod.zip": usLine("brk-b", "버크셔", "Berkshire"),
		"amsmst.cod.zip": usLine("brk/b", "버크셔 B", "Berkshire B") + usLine("SPY", "", "SPDR"),
	}
}

func TestATFixtureParity(t *testing.T) {
	observed := time.Date(2026, 12, 21, 6, 15, 1, 0, kst.Zone)
	from := time.Date(2026, 12, 21, 0, 0, 0, 0, kst.Zone)
	to := from.AddDate(0, 0, 1)
	common := true
	t.Run("KR", func(t *testing.T) {
		snapshot, err := Snapshot(t.Context(), KR, masterFetcher(t, krFiles()), time.Now)
		if err != nil {
			t.Fatal(err)
		}
		before := map[string]Row{
			"005930": {Symbol: "005930", Exchange: "KOSPI", Name: "옛 이름"},
			"999999": {Symbol: "999999", Exchange: "KOSDAQ", Name: "이전종목", Active: true, NXTEligible: true},
			"888888": {Symbol: "888888", Exchange: "KOSDAQ", Name: "비활성"},
		}
		after := map[string]Row{
			"005930": {Symbol: "005930", Exchange: "KOSPI", Name: "삼성전자", Active: true, NXTEligible: true},
			"001234": {Symbol: "001234", Exchange: "KOSDAQ", Name: "테스트", Active: true, NXTEligible: true},
			"999999": {Symbol: "999999", Exchange: "KOSDAQ", Name: "이전종목", NXTEligible: true},
			"888888": before["888888"],
		}
		checkReplay(t, Replay(KR, snapshot, before, after, from, to), Counts{Total: 2, Inserted: 1, Updated: 1, Deactivated: 1})
	})
	t.Run("US", func(t *testing.T) {
		snapshot, err := Snapshot(t.Context(), US, masterFetcher(t, usFiles()), time.Now)
		if err != nil {
			t.Fatal(err)
		}
		before := map[string]Row{
			"AAPL":  {Symbol: "AAPL", Exchange: "NASD", NameKR: "애플", NameEN: "Apple", Active: true, CommonStock: &common},
			"BRK.B": {Symbol: "BRK.B", Exchange: "NYSE", NameKR: "버크셔", NameEN: "Berkshire", CommonStock: &common},
			"OLD":   {Symbol: "OLD", Exchange: "NASD", NameEN: "Old", Active: true, CommonStock: &common},
		}
		after := map[string]Row{
			"AAPL":  before["AAPL"],
			"BRK.B": {Symbol: "BRK.B", Exchange: "AMEX", NameKR: "버크셔 B", NameEN: "Berkshire B", Active: true, CommonStock: &common},
			"SPY":   {Symbol: "SPY", Exchange: "AMEX", NameEN: "SPDR", Active: true},
			"OLD":   {Symbol: "OLD", Exchange: "NASD", NameEN: "Old", CommonStock: &common},
		}
		checkReplay(t, Replay(US, snapshot, before, after, from, to), Counts{Total: 3, Inserted: 1, Updated: 1, Deactivated: 1})
	})
	t.Run("Upbit", func(t *testing.T) {
		snapshot, err := Snapshot(t.Context(), Upbit, func(_ context.Context, name, url string) ([]byte, error) {
			if url != upbitURL {
				t.Fatalf("unexpected Upbit URL %q", url)
			}
			return os.ReadFile(filepath.Join("testdata", name))
		}, func() time.Time { return observed })
		if err != nil {
			t.Fatal(err)
		}
		read := func(name string) map[string]Row {
			t.Helper()
			file, err := os.Open(filepath.Join("testdata", name))
			if err != nil {
				t.Fatal(err)
			}
			defer file.Close()
			rows, err := ReadRows(Upbit, file)
			if err != nil {
				t.Fatal(err)
			}
			return rows
		}
		before, after := read("upbit-before.json"), read("upbit-after.json")
		checkReplay(t, Replay(Upbit, snapshot, before, after, from, to), Counts{Total: 8, Inserted: 7, Updated: 1, Deactivated: 1})
		if changes := Plan(snapshot, after).Counts(len(snapshot)); changes != (Counts{Total: 8}) {
			t.Fatalf("identical replay changed rows: %+v", changes)
		}
	})
}

func checkReplay(t *testing.T, report ReplayResult, want Counts) {
	t.Helper()
	if report.Counts != want || report.Comparison.ATChanges != want || len(report.Comparison.Mismatches) != 0 {
		t.Fatalf("counts %+v comparison %+v", report.Counts, report.Comparison)
	}
	t.Logf("Go and AT counts %+v, rows %d/%d, mismatches %d",
		report.Counts, report.Comparison.GoRows, report.Comparison.ATRows, len(report.Comparison.Mismatches))
}

type recordingStore struct{ calls int }

func (s *recordingStore) Refresh(ctx context.Context, _ Market, prepare PrepareSnapshot) (Counts, error) {
	snapshot, _, err := prepare(ctx)
	if err != nil {
		return Counts{}, err
	}
	s.calls++
	return Counts{Total: len(snapshot)}, nil
}

func TestIncompleteSourceNeverCallsStore(t *testing.T) {
	validKR := krFiles()
	delete(validKR, "nxt_kosdaq_code.mst.zip")
	wrongNXT := krFiles()
	wrongNXT["nxt_kosdaq_code.mst.zip"] = krLine("777777", "누락", 221)
	badKR := krFiles()
	badKR["kosdaq_code.mst.zip"] += "truncated"
	badUS := usFiles()
	badUS["amsmst.cod.zip"] += "0\t1\ttruncated"
	emptyUS := usFiles()
	emptyUS["amsmst.cod.zip"] = ""
	for _, test := range []struct {
		name   string
		market Market
		fetch  Fetch
	}{
		{"KR missing fourth feed", KR, masterFetcher(t, validKR)},
		{"KR orphan NXT symbol", KR, masterFetcher(t, wrongNXT)},
		{"KR short record", KR, masterFetcher(t, badKR)},
		{"US malformed final feed", US, masterFetcher(t, badUS)},
		{"US empty exchange", US, masterFetcher(t, emptyUS)},
		{"Upbit malformed row after valid market", Upbit, func(context.Context, string, string) ([]byte, error) {
			return []byte(`[{"market":"KRW-BTC","korean_name":"비트코인","english_name":"Bitcoin"},{"market":"KRW-ETH"}]`), nil
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			store := &recordingStore{}
			source := Source{Market: test.market, Fetch: test.fetch, Store: store}
			_, _, err := source.Poll(t.Context(), nil)
			if err == nil || store.calls != 0 {
				t.Fatalf("incomplete snapshot error %v, store calls %d", err, store.calls)
			}
		})
	}
}

func TestDailySlots(t *testing.T) {
	for _, test := range []struct {
		market Market
		slot   string
	}{
		{KR, "2026-12-20T22:10:00Z"}, {US, "2026-12-21T12:30:00Z"}, {Upbit, "2026-12-20T21:15:00Z"},
	} {
		slot, err := time.Parse(time.RFC3339, test.slot)
		if err != nil {
			t.Fatal(err)
		}
		source := Source{Market: test.market}
		if got := source.NextPoll(slot.Add(-time.Second)); !got.Equal(slot) {
			t.Fatalf("%s before slot: got %s want %s", test.market, got, slot)
		}
		if got := source.NextPoll(slot); !got.Equal(slot.Add(24 * time.Hour)) {
			t.Fatalf("%s at slot: got %s want tomorrow", test.market, got)
		}
	}
}

func TestTruncatedMasterCannotReachStore(t *testing.T) {
	for _, test := range []struct {
		name    string
		market  Market
		file    string
		content string
	}{
		{"empty NXT archive", KR, "nxt_kosdaq_code.mst.zip", " \r\n"},
		{"one-byte-short KR record", KR, "kosdaq_code.mst.zip", strings.TrimSuffix(krLine("1234", "테스트", 221), "0\r\n") + "\r\n"},
		{"US row truncated during English name", US, "amsmst.cod.zip", "0\t1\t2\t3\tSPY\t5\t\tSPD"},
	} {
		t.Run(test.name, func(t *testing.T) {
			files := krFiles()
			if test.market == US {
				files = usFiles()
			}
			files[test.file] = test.content
			store := &recordingStore{}
			source := Source{Market: test.market, Fetch: masterFetcher(t, files), Store: store}
			if _, _, err := source.Poll(t.Context(), nil); err == nil || store.calls != 0 {
				t.Fatalf("truncated master error %v, store calls %d", err, store.calls)
			}
		})
	}
}

func TestKRMasterReadsAllFortyNameBytes(t *testing.T) {
	fullName := strings.Repeat("A", 38) + "한"
	files := krFiles()
	files["kospi_code.mst.zip"] = krLine("0008S0", fullName, 227)
	files["nxt_kospi_code.mst.zip"] = krLine("0008S0", fullName, 227)
	rows, err := Snapshot(t.Context(), KR, masterFetcher(t, files), time.Now)
	if err != nil {
		t.Fatal(err)
	}
	if got := rows["0008S0"]; got.Name != fullName || !got.NXTEligible {
		t.Fatalf("truncated KR name or missing eligibility: %+v", got)
	}
}

type approvalTestStore struct {
	rows  map[string]Row
	calls int
}

func (s *approvalTestStore) Refresh(ctx context.Context, market Market, prepare PrepareSnapshot) (Counts, error) {
	snapshot, approvedDigest, err := prepare(ctx)
	if err != nil {
		return Counts{}, err
	}
	s.calls++
	approved, err := ValidateApprovedSnapshot(market, snapshot, s.rows, approvedDigest)
	if err != nil {
		return Counts{}, err
	}
	counts := Plan(snapshot, s.rows).Counts(len(snapshot))
	if approved {
		counts.ApprovedSnapshotSHA256 = approvedDigest
	}
	s.rows = snapshot
	return counts, nil
}

func TestApprovalRecordedBeforeUniverseApplyAndRecoveredOnRestart(t *testing.T) {
	fetch := masterFetcher(t, krFiles())
	rows, err := Snapshot(t.Context(), KR, fetch, time.Now)
	if err != nil {
		t.Fatal(err)
	}
	digest, err := snapshotDigest(KR, rows)
	if err != nil {
		t.Fatal(err)
	}
	slot := time.Date(2026, 12, 22, 7, 10, 0, 0, kst.Zone)
	ctx := eventscheduler.WithScheduledSlot(t.Context(), slot)
	store := &approvalTestStore{rows: map[string]Row{
		"missing": {Exchange: "OLD_BOARD", Active: true},
	}}
	var coverage *CoverageError
	if _, err := ValidateApprovedSnapshot(KR, rows, store.rows, ""); !errors.As(err, &coverage) {
		t.Fatalf("fixture must require coverage approval: %v", err)
	}
	var recorded json.RawMessage
	var calls int
	source := Source{Market: KR, Fetch: fetch, Store: store, ApprovedSlot: slot, ApprovedDigest: digest}
	source.SaveApproval = func(_ context.Context, key string, cursor json.RawMessage, _ time.Time) error {
		calls++
		if key != "kr_symbol_universe:approval:"+slot.UTC().Format(time.RFC3339)+":"+digest {
			t.Fatalf("unexpected approval key %s", key)
		}
		if calls == 1 {
			return errors.New("checkpoint writes unavailable")
		}
		if store.calls != calls-2 {
			t.Fatalf("approval recorded after apply, applies=%d records=%d", store.calls, calls)
		}
		if recorded != nil && !bytes.Equal(recorded, cursor) {
			t.Fatalf("approval cursor changed: %s versus %s", recorded, cursor)
		}
		recorded = cursor
		return nil
	}
	if _, _, err := source.Poll(ctx, nil); !errors.Is(err, checkpointRetry("universe_approval_record")) || store.calls != 0 {
		t.Fatalf("approval write failure: applies=%d err=%v", store.calls, err)
	}
	for run := 1; run <= 2; run++ {
		// A fresh Source receives no prior scheduler cursor after a restart.
		restarted := source
		cursor, _, err := restarted.Poll(ctx, nil)
		if err != nil || recorded == nil || !bytes.Equal(cursor, recorded) || store.calls != run || calls != run+1 {
			t.Fatalf("run %d: cursor=%s approval=%s applies=%d records=%d err=%v", run, cursor, recorded, store.calls, calls, err)
		}
	}
	cursor, _, err := source.Poll(eventscheduler.WithScheduledSlot(t.Context(), slot.Add(24*time.Hour)), recorded)
	if err != nil || string(cursor) != "{}" || calls != 3 {
		t.Fatalf("later unapproved poll: cursor=%s records=%d err=%v", cursor, calls, err)
	}
}
