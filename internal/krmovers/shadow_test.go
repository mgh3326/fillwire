package krmovers

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func shadowReport(snapshot time.Time, rows int) RunReport {
	surface := moverSurfaceRows(rows)
	return RunReport{
		Status: "collected", SnapshotAt: snapshot.UTC(), TradingDate: snapshot.In(kstTestZone).Format("2006-01-02"),
		RunID: RunIDFor(snapshot), Window: "regular", Surfaces: []SurfaceReport{surface},
	}
}

var kstTestZone = time.FixedZone("KST", 9*3600)

func TestShadowWriterAppendsExactRowsRotatesAndRepairs(t *testing.T) {
	root := t.TempDir()
	day1 := time.Date(2026, 11, 24, 1, 0, 0, 0, time.UTC)
	dayDir := filepath.Join(root, ShadowStream, "2026-11-24")
	if err := os.MkdirAll(dayDir, 0750); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dayDir, "surfaces.jsonl")
	partial := `{"run_id":"old","rows":[]}` + "\n" + `{"run_id":"torn"`
	if err := os.WriteFile(path, []byte(partial), 0640); err != nil {
		t.Fatal(err)
	}
	writer, err := NewShadowWriter(root, 3650*24*time.Hour, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	if err := writer.AppendRun(shadowReport(day1, 2)); err != nil {
		t.Fatal(err)
	}
	day2 := day1.Add(24 * time.Hour)
	if err := writer.AppendRun(shadowReport(day2, 1)); err != nil {
		t.Fatal(err)
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	compressed := filepath.Join(dayDir, "surfaces.jsonl.gz")
	if _, err := os.Stat(compressed); err != nil {
		t.Fatalf("rotated day was not compressed: %v", err)
	}
	records, err := ReadShadow(compressed)
	if err != nil {
		t.Fatal(err)
	}
	if len(records) != 2 || records[0].RunID != "old" || len(records[1].Rows) != 2 {
		t.Fatalf("records = %+v", records)
	}
	for _, record := range records {
		if strings.Contains(record.RunID, "torn") {
			t.Fatalf("torn suffix survived: %+v", record)
		}
	}
	info, err := os.Stat(filepath.Join(root, ShadowStream, "2026-11-25", "surfaces.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm()&0o137 != 0 {
		t.Fatalf("mode = %o, want no group-write or other access", info.Mode().Perm())
	}
	if records[1].Rows[0].Price == nil || *records[1].Rows[0].Price != "78500" || records[1].Rows[0].FirstReceivedAt == nil {
		t.Fatalf("shadow row did not preserve exact row fields: %+v", records[1].Rows[0])
	}
}

func TestShadowWriterByteCapIsEnforcedWithoutUnboundedGrowth(t *testing.T) {
	root := t.TempDir()
	writer, err := NewShadowWriter(root, 14*24*time.Hour, 100)
	if err != nil {
		t.Fatal(err)
	}
	defer writer.Close()
	err = writer.AppendRun(shadowReport(time.Date(2026, 11, 24, 1, 0, 0, 0, time.UTC), 1))
	if !errors.Is(err, ErrShadowFull) {
		t.Fatalf("append error = %v, want ErrShadowFull", err)
	}
	size := int64(0)
	_ = filepath.Walk(root, func(_ string, info os.FileInfo, err error) error {
		if err == nil && !info.IsDir() {
			size += info.Size()
		}
		return nil
	})
	if size > 100 {
		t.Fatalf("shadow size = %d above cap", size)
	}
}
