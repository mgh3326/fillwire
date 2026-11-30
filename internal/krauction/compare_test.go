package krauction

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func writeShadow(t *testing.T, batches ...[]Observation) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "auction.jsonl")
	file, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	shadow := NewShadowWriter(file)
	for _, batch := range batches {
		if _, err := shadow.Write(context.Background(), batch); err != nil {
			t.Fatal(err)
		}
	}
	return path
}

func TestCompareReportsShadowQuality(t *testing.T) {
	first := observations(t, kstAt(8, 59, 58, 0), testBatch)
	// A replay of the same records: the table would keep the first.
	path := writeShadow(t, first, observations(t, kstAt(8, 59, 59, 0), testBatch))
	var out, errOut bytes.Buffer
	code := RunCompare([]string{"-from", "2026-11-30", "-shadow", path}, &out, &errOut)
	if code != ExitReported {
		t.Fatalf("exit %d: %s", code, errOut.String())
	}
	var report CompareReport
	if err := json.Unmarshal(out.Bytes(), &report); err != nil {
		t.Fatal(err)
	}
	shadow := report.Sources["shadow"]
	if report.Verdict != "REPORTED" || shadow.Rows != 2*len(first) || shadow.Duplicates != len(first) {
		t.Fatalf("report %s", out.String())
	}
	// Open auction: KRX (3 symbols: 005930, 005935, 005385); the NXT record
	// was received in the opening window too.
	var krx *WindowReport
	for i := range shadow.Windows {
		if shadow.Windows[i].Venue == VenueKRX && shadow.Windows[i].Phase == PhaseOpen {
			krx = &shadow.Windows[i]
		}
	}
	if krx == nil || krx.Rows != 3 || krx.Symbols != 3 || krx.LastBeforeEnd != 3 || krx.MaxGapSeconds != 2 ||
		krx.NullReasons["expected_qty"]["unverified_semantics"] != 3 || krx.NullReasons["expected_price"]["zero_unverified"] != 1 {
		t.Fatalf("KRX window %+v", krx)
	}
	if !strings.Contains(strings.Join(report.Reasons, ";"), "replayed keys") {
		t.Fatalf("reasons %v", report.Reasons)
	}
}

func TestCompareRowsDiff(t *testing.T) {
	shadow := observations(t, kstAt(8, 59, 58, 0), testBatch)
	db := observations(t, kstAt(8, 59, 58, 250), "fillwire-auction-kr-20261129T2330Z-ffffffff")
	var shadowRows, dbRows []Row
	for _, obs := range shadow {
		shadowRows = append(shadowRows, obs.Row)
	}
	for _, obs := range db[1:] {
		dbRows = append(dbRows, obs.Row)
	}
	changed := "1"
	dbRows[0].BestBidQty = &changed
	diff := compareRows(shadowRows, dbRows)
	if diff.Matched != 3 || diff.OnlyShadow != 1 || diff.OnlyDB != 0 || diff.ValueMismatch != 1 || diff.ReceiptDeltaMaxMS != 250 {
		t.Fatalf("diff %+v", diff)
	}
}

// PR #82 review (r4736933920, r4736910380, CodeRabbit r4737007329): a
// replayed shadow line whose key the table lacks counts once in OnlyShadow.
func TestCompareRowsCountsReplayedMissingKeyOnce(t *testing.T) {
	shadow := observations(t, kstAt(8, 59, 58, 0), testBatch)
	replay := observations(t, kstAt(8, 59, 59, 0), testBatch)
	var shadowRows, dbRows []Row
	for i := range shadow {
		shadowRows = append(shadowRows, shadow[i].Row, replay[i].Row)
	}
	for _, obs := range shadow[1:] {
		dbRows = append(dbRows, obs.Row)
	}
	diff := compareRows(shadowRows, dbRows)
	if diff.OnlyShadow != 1 || diff.Matched != len(shadow)-1 || diff.OnlyDB != 0 {
		t.Fatalf("diff %+v, want the missing key counted once", diff)
	}
}

func TestCompareUsageAndInconclusive(t *testing.T) {
	path := writeShadow(t, observations(t, kstAt(8, 59, 58, 0), testBatch))
	for _, args := range [][]string{
		{"-shadow", path},
		{"-from", "2026-11-30"},
		{"-from", "2026-11-30", "-to", "2026-11-29", "-shadow", path},
		{"-from", "2026-11-30", "-db"},
	} {
		if code := RunCompare(args, &bytes.Buffer{}, &bytes.Buffer{}); code != ExitUsage {
			t.Errorf("%v: exit %d", args, code)
		}
	}
	var out bytes.Buffer
	if code := RunCompare([]string{"-from", "2026-12-01", "-shadow", path}, &out, &bytes.Buffer{}); code != ExitInconclusive || !strings.Contains(out.String(), "INCONCLUSIVE") {
		t.Fatalf("exit %d: %s", code, out.String())
	}
	if code := RunCompare([]string{"-from", "2026-11-30", "-shadow", filepath.Join(t.TempDir(), "none")}, &bytes.Buffer{}, &bytes.Buffer{}); code != ExitReadFailed {
		t.Fatalf("missing file exit %d", code)
	}
}
