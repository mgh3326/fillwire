package krmovers

import (
	"bytes"
	"compress/gzip"
	"encoding/json"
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

func TestShadowWriterByteCapAccountsForRestoredCompressedPartitionAndKeepsTarget(t *testing.T) {
	root := t.TempDir()
	day1 := time.Date(2026, 6, 10, 1, 0, 0, 0, time.UTC)
	day2 := day1.Add(24 * time.Hour)
	now := day1.Add(48 * time.Hour)
	writer, err := NewShadowWriter(root, 3650*24*time.Hour, 1<<30)
	if err != nil {
		t.Fatal(err)
	}
	writer.now = func() time.Time { return now }
	if err := writer.AppendRun(shadowReport(day1, 200)); err != nil {
		t.Fatal(err)
	}
	if err := writer.AppendRun(shadowReport(day2, 1)); err != nil {
		t.Fatal(err)
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	compressed := filepath.Join(root, ShadowStream, "2026-06-10", "surfaces.jsonl.gz")
	info, err := os.Stat(compressed)
	if err != nil {
		t.Fatalf("day1 was not compressed: %v", err)
	}
	projector, err := NewShadowWriter(root, 3650*24*time.Hour, 1<<30)
	if err != nil {
		t.Fatal(err)
	}
	uncompressed, _, err := projector.gzipSizeAndHashLocked(compressed)
	if err != nil {
		t.Fatal(err)
	}
	size, err := projector.sizeLocked()
	if err != nil {
		t.Fatal(err)
	}
	if err := projector.Close(); err != nil {
		t.Fatal(err)
	}
	record := shadowReport(day1, 1)
	records := ShadowRecords(record)
	encoded, _ := json.Marshal(records[0])
	add := int64(len(encoded)) + 1
	delta := uncompressed - info.Size()
	if delta <= 10 {
		t.Fatalf("fixture partition did not expand enough: compressed=%d uncompressed=%d", info.Size(), uncompressed)
	}
	capBytes := size + add + delta/2
	probe, err := NewShadowWriter(root, 3650*24*time.Hour, capBytes)
	if err != nil {
		t.Fatal(err)
	}
	probe.now = func() time.Time { return now }
	defer probe.Close()
	if err := probe.Append(records[0]); !errors.Is(err, ErrShadowFull) {
		t.Fatalf("append error = %v, want ErrShadowFull", err)
	}
	if _, err := os.Stat(compressed); err != nil {
		t.Fatalf("target compressed partition was deleted: %v", err)
	}
	got, err := ReadShadow(compressed)
	if err != nil || len(got) != 1 {
		t.Fatalf("target partition = %d records, err=%v", len(got), err)
	}
}

func TestShadowRetentionUsesPartitionEndAndKeepsActivePartition(t *testing.T) {
	t.Run("end of day determines expiry", func(t *testing.T) {
		root := t.TempDir()
		for _, day := range []string{"2026-06-01", "2026-05-31"} {
			dir := filepath.Join(root, ShadowStream, day)
			if err := os.MkdirAll(dir, 0750); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(dir, "surfaces.jsonl"), []byte("{}\n"), 0640); err != nil {
				t.Fatal(err)
			}
		}
		writer, err := NewShadowWriter(root, 14*24*time.Hour, 1<<20)
		if err != nil {
			t.Fatal(err)
		}
		defer writer.Close()
		now := time.Date(2026, 6, 15, 12, 0, 0, 0, time.UTC)
		writer.now = func() time.Time { return now }
		if err := writer.AppendRun(shadowReport(now.Add(-1*time.Hour), 1)); err != nil {
			t.Fatal(err)
		}
		if _, err := os.Stat(filepath.Join(root, ShadowStream, "2026-06-01")); err != nil {
			t.Fatalf("unexpired day partition was pruned: %v", err)
		}
		if _, err := os.Stat(filepath.Join(root, ShadowStream, "2026-05-31")); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("expired day partition still exists: %v", err)
		}
	})
	t.Run("short retention keeps active partition", func(t *testing.T) {
		root := t.TempDir()
		writer, err := NewShadowWriter(root, time.Hour, 1<<20)
		if err != nil {
			t.Fatal(err)
		}
		defer writer.Close()
		now := time.Date(2026, 6, 15, 2, 0, 0, 0, time.UTC)
		writer.now = func() time.Time { return now }
		if err := writer.AppendRun(shadowReport(now.Add(-30*time.Minute), 1)); err != nil {
			t.Fatal(err)
		}
		path := filepath.Join(root, ShadowStream, now.Format("2006-01-02"), "surfaces.jsonl")
		if records, err := ReadShadow(path); err != nil || len(records) != 1 {
			t.Fatalf("active partition lost: records=%d err=%v", len(records), err)
		}
	})
}

func TestShadowWriterProtectsOpenPartitionAcrossDayRollover(t *testing.T) {
	root := t.TempDir()
	writer, err := NewShadowWriter(root, time.Hour, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	defer writer.Close()
	day1 := time.Date(2026, 6, 15, 23, 0, 0, 0, time.UTC)
	writer.now = func() time.Time { return day1 }
	if err := writer.AppendRun(shadowReport(day1, 1)); err != nil {
		t.Fatal(err)
	}
	day2 := day1.Add(3 * time.Hour)
	writer.now = func() time.Time { return day2 }
	if err := writer.AppendRun(shadowReport(day2, 1)); err != nil {
		t.Fatalf("rollover append failed: %v", err)
	}
	day1Path := filepath.Join(root, ShadowStream, "2026-06-15", "surfaces.jsonl.gz")
	records, err := ReadShadow(day1Path)
	if err != nil || len(records) != 1 {
		t.Fatalf("open partition lost across rollover: records=%d err=%v", len(records), err)
	}
	day2Path := filepath.Join(root, ShadowStream, day2.Format("2006-01-02"), "surfaces.jsonl")
	if records, err := ReadShadow(day2Path); err != nil || len(records) != 1 {
		t.Fatalf("new partition records=%d err=%v", len(records), err)
	}
}

func TestShadowCapRefusesWithoutDeletingRetainedDaysOnAppendFailure(t *testing.T) {
	root := t.TempDir()
	stream := filepath.Join(root, ShadowStream)
	day1Dir := filepath.Join(stream, "2026-06-10")
	day2Dir := filepath.Join(stream, "2026-06-11")
	for _, dir := range []string{day1Dir, day2Dir} {
		if err := os.MkdirAll(dir, 0750); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(filepath.Join(day1Dir, "surfaces.jsonl"), []byte(strings.Repeat("x", 500)+"\n"), 0640); err != nil {
		t.Fatal(err)
	}
	day2Path := filepath.Join(day2Dir, "surfaces.jsonl")
	if err := os.WriteFile(day2Path, []byte(strings.Repeat("y", 10)+"\n"), 0400); err != nil {
		t.Fatal(err)
	}
	day2 := time.Date(2026, 6, 11, 1, 0, 0, 0, time.UTC)
	records := ShadowRecords(shadowReport(day2, 1))
	encoded, _ := json.Marshal(records[0])
	capBytes := int64(len([]byte(strings.Repeat("y", 10)+"\n"))) + int64(len(encoded)) + 1 + 5
	writer, err := NewShadowWriter(root, 3650*24*time.Hour, capBytes)
	if err != nil {
		t.Fatal(err)
	}
	defer writer.Close()
	writer.now = func() time.Time { return day2.Add(24 * time.Hour) }
	if err := writer.Append(records[0]); !errors.Is(err, ErrShadowFull) {
		t.Fatalf("append error = %v, want ErrShadowFull", err)
	}
	if _, err := os.Stat(day1Dir); err != nil {
		t.Fatalf("retained day was deleted by failed admission: %v", err)
	}
}

func TestShadowWriterCapDeduplicatesRestoredDualPartitionFiles(t *testing.T) {
	root := t.TempDir()
	stream := filepath.Join(root, ShadowStream)
	dayDir := filepath.Join(stream, "2026-06-10")
	if err := os.MkdirAll(dayDir, 0750); err != nil {
		t.Fatal(err)
	}
	content := []byte(`{"run_id":"old","rows":[]}` + "\n")
	if err := os.WriteFile(filepath.Join(dayDir, "surfaces.jsonl"), content, 0640); err != nil {
		t.Fatal(err)
	}
	var compressed bytes.Buffer
	gz := gzip.NewWriter(&compressed)
	if _, err := gz.Write(content); err != nil {
		t.Fatal(err)
	}
	if err := gz.Close(); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dayDir, "surfaces.jsonl.gz"), compressed.Bytes(), 0640); err != nil {
		t.Fatal(err)
	}
	day := time.Date(2026, 6, 10, 1, 0, 0, 0, time.UTC)
	records := ShadowRecords(shadowReport(day, 1))
	encoded, _ := json.Marshal(records[0])
	capBytes := int64(len(content)) + int64(len(encoded)) + 1 + 10
	writer, err := NewShadowWriter(root, 3650*24*time.Hour, capBytes)
	if err != nil {
		t.Fatal(err)
	}
	defer writer.Close()
	writer.now = func() time.Time { return day }
	if err := writer.Append(records[0]); err != nil {
		t.Fatalf("dual-file restore append error = %v", err)
	}
	if _, err := os.Stat(filepath.Join(dayDir, "surfaces.jsonl.gz")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("compressed copy still exists after restore: %v", err)
	}
	got, err := ReadShadow(filepath.Join(dayDir, "surfaces.jsonl"))
	if err != nil || len(got) != 2 {
		t.Fatalf("restored records=%d err=%v", len(got), err)
	}
}
