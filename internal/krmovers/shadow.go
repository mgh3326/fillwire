package krmovers

import (
	"bytes"
	"compress/gzip"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"

	"github.com/mgh3326/fillwire/internal/recording"
)

const ShadowStream = "kr-movers"
const shadowName = "surfaces"

// ShadowRecord is one append-only surface record. Rows are the exact values
// write mode would offer to PostgreSQL.
type ShadowRecord struct {
	RunID           string    `json:"run_id"`
	SnapshotAt      time.Time `json:"snapshot_at"`
	TradingDate     string    `json:"trading_date"`
	Surface         string    `json:"surface"`
	Status          string    `json:"status"`
	Reason          *string   `json:"reason"`
	RowCount        int       `json:"row_count"`
	Source          string    `json:"source"`
	Venue           string    `json:"venue"`
	Session         string    `json:"session"`
	OrderType       string    `json:"order_type"`
	FirstReceivedAt time.Time `json:"first_received_at"`
	Rows            []Row     `json:"rows"`
}

func ShadowRecords(report RunReport) []ShadowRecord {
	out := make([]ShadowRecord, 0, len(report.Surfaces))
	for _, surface := range report.Surfaces {
		out = append(out, ShadowRecord{
			RunID: report.RunID.String(), SnapshotAt: report.SnapshotAt, TradingDate: report.TradingDate,
			Surface: surface.Surface, Status: surface.Status, Reason: surface.Reason,
			RowCount: surface.RowCount, Source: surface.Source, Venue: surface.Venue,
			Session: surface.Session, OrderType: surface.OrderType,
			FirstReceivedAt: surface.FirstReceivedAt, Rows: surface.Rows,
		})
	}
	return out
}

// ShadowWriter caps and retains UTC-day JSONL files. It serializes appends,
// repairs a torn final record before appending, and excludes concurrent
// processes through recording's stream lock.
type ShadowWriter struct {
	mu        sync.Mutex
	sink      *recording.Sink
	root      string
	retention time.Duration
	maxBytes  int64
	now       func() time.Time
	closed    bool
}

func NewShadowWriter(root string, retention time.Duration, maxBytes int64) (*ShadowWriter, error) {
	if retention <= 0 {
		return nil, errors.New("krmovers: shadow retention must be positive")
	}
	if maxBytes <= 0 {
		return nil, errors.New("krmovers: shadow byte cap must be positive")
	}
	sink, err := recording.NewSink(root, ShadowStream)
	if err != nil {
		return nil, err
	}
	return &ShadowWriter{sink: sink, root: root, retention: retention, maxBytes: maxBytes, now: time.Now}, nil
}

func (w *ShadowWriter) AppendRun(report RunReport) error {
	for _, record := range ShadowRecords(report) {
		if err := w.Append(record); err != nil {
			return err
		}
	}
	return nil
}

func (w *ShadowWriter) Append(record ShadowRecord) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return errors.New("krmovers: shadow writer is closed")
	}
	encoded, err := json.Marshal(record)
	if err != nil {
		return err
	}
	now := w.now().UTC()
	targetDay := record.SnapshotAt.UTC().Format("2006-01-02")
	if err := w.pruneExpiredLocked(now, targetDay); err != nil {
		return err
	}
	if err := w.fitCapLocked(now, targetDay, int64(len(encoded))+1); err != nil {
		return err
	}
	return w.sink.Append(ShadowStream, shadowName, record.SnapshotAt, record)
}

func (w *ShadowWriter) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return nil
	}
	w.closed = true
	return w.sink.Close()
}

func (w *ShadowWriter) streamRoot() string {
	return filepath.Join(w.root, ShadowStream)
}

func (w *ShadowWriter) sizeLocked() (int64, error) {
	var total int64
	err := filepath.WalkDir(w.streamRoot(), func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.IsDir() {
			return nil
		}
		info, err := entry.Info()
		if err != nil {
			return err
		}
		total += info.Size()
		return nil
	})
	if errors.Is(err, os.ErrNotExist) {
		return 0, nil
	}
	return total, err
}

type dayDir struct {
	name string
	day  time.Time
}

func (w *ShadowWriter) dayDirsLocked() ([]dayDir, error) {
	entries, err := os.ReadDir(w.streamRoot())
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	days := make([]dayDir, 0, len(entries))
	for _, entry := range entries {
		if !entry.IsDir() {
			continue
		}
		day, err := time.Parse("2006-01-02", entry.Name())
		if err == nil {
			days = append(days, dayDir{name: entry.Name(), day: day})
		}
	}
	sort.Slice(days, func(i, j int) bool { return days[i].day.Before(days[j].day) })
	return days, nil
}

func (w *ShadowWriter) pruneExpiredLocked(now time.Time, targetDay string) error {
	days, err := w.dayDirsLocked()
	if err != nil {
		return err
	}
	cutoff := now.Add(-w.retention)
	protected := map[string]bool{targetDay: true, now.Format("2006-01-02"): true}
	for _, dir := range days {
		if protected[dir.name] {
			continue
		}
		// A UTC day partition contains timestamps in [day, day+24h); keep it
		// while any record in it can still be inside the retention window.
		if dir.day.Add(24 * time.Hour).Before(cutoff) {
			if err := os.RemoveAll(filepath.Join(w.streamRoot(), dir.name)); err != nil {
				return fmt.Errorf("krmovers: shadow retention prune failed: %w", err)
			}
		}
	}
	return nil
}

func (w *ShadowWriter) dirSizeLocked(path string) (int64, error) {
	var total int64
	err := filepath.WalkDir(path, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				return nil
			}
			return err
		}
		if entry.IsDir() {
			return nil
		}
		info, err := entry.Info()
		if err != nil {
			return err
		}
		total += info.Size()
		return nil
	})
	if errors.Is(err, os.ErrNotExist) {
		return 0, nil
	}
	return total, err
}

func (w *ShadowWriter) gzipSizeLocked(path string) (int64, error) {
	file, err := os.Open(path)
	if err != nil {
		return 0, err
	}
	defer file.Close()
	reader, err := gzip.NewReader(file)
	if err != nil {
		return 0, err
	}
	n, copyErr := io.Copy(io.Discard, reader)
	closeErr := reader.Close()
	return n, errors.Join(copyErr, closeErr)
}

// restoreDeltaLocked returns how many extra bytes recording will expose on disk
// when it restores a compressed target-day partition before appending.
func (w *ShadowWriter) restoreDeltaLocked(day string) (int64, error) {
	dir := filepath.Join(w.streamRoot(), day)
	compressed := filepath.Join(dir, shadowName+".jsonl.gz")
	info, err := os.Stat(compressed)
	if errors.Is(err, os.ErrNotExist) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	uncompressed, err := w.gzipSizeLocked(compressed)
	if err != nil {
		return 0, err
	}
	delta := uncompressed - info.Size()
	if plain, err := os.Stat(filepath.Join(dir, shadowName+".jsonl")); err == nil {
		delta += plain.Size()
	} else if !errors.Is(err, os.ErrNotExist) {
		return 0, err
	}
	if delta < 0 {
		return 0, nil
	}
	return delta, nil
}

func (w *ShadowWriter) fitCapLocked(now time.Time, targetDay string, addBytes int64) error {
	size, err := w.sizeLocked()
	if err != nil {
		return err
	}
	delta, err := w.restoreDeltaLocked(targetDay)
	if err != nil {
		return err
	}
	total := size + delta + addBytes
	if total <= w.maxBytes {
		return nil
	}
	days, err := w.dayDirsLocked()
	if err != nil {
		return err
	}
	protected := map[string]bool{targetDay: true, now.Format("2006-01-02"): true}
	type candidate struct {
		name string
		size int64
	}
	candidates := make([]candidate, 0, len(days))
	remaining := total
	for _, dir := range days {
		if protected[dir.name] {
			continue
		}
		size, err := w.dirSizeLocked(filepath.Join(w.streamRoot(), dir.name))
		if err != nil {
			return err
		}
		candidates = append(candidates, candidate{name: dir.name, size: size})
	}
	remove := 0
	for remove < len(candidates) && remaining > w.maxBytes {
		remaining -= candidates[remove].size
		remove++
	}
	if remaining > w.maxBytes {
		return ErrShadowFull
	}
	for _, victim := range candidates[:remove] {
		if err := os.RemoveAll(filepath.Join(w.streamRoot(), victim.name)); err != nil {
			return fmt.Errorf("krmovers: shadow cap prune failed: %w", err)
		}
	}
	return nil
}

// ReadShadow reads one plain or gzip JSONL file. It is used by compare and by
// tests; corrupt or partial lines are errors, not silently ignored rows.
func ReadShadow(path string) ([]ShadowRecord, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	if filepath.Ext(path) == ".gz" || bytes.HasPrefix(data, []byte{0x1f, 0x8b}) {
		reader, err := gzip.NewReader(bytes.NewReader(data))
		if err != nil {
			return nil, err
		}
		data, err = io.ReadAll(reader)
		closeErr := reader.Close()
		if err == nil {
			err = closeErr
		}
		if err != nil {
			return nil, err
		}
	}
	lines := bytes.Split(bytes.TrimSuffix(data, []byte("\n")), []byte("\n"))
	records := make([]ShadowRecord, 0, len(lines))
	for number, line := range lines {
		if len(line) == 0 {
			continue
		}
		var record ShadowRecord
		if err := json.Unmarshal(line, &record); err != nil {
			return nil, fmt.Errorf("krmovers: shadow line %d is invalid: %w", number+1, err)
		}
		records = append(records, record)
	}
	return records, nil
}
