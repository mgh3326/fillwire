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
	return &ShadowWriter{sink: sink, root: root, retention: retention, maxBytes: maxBytes}, nil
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
	if err := w.pruneLocked(time.Now().UTC()); err != nil {
		return err
	}
	size, err := w.sizeLocked()
	if err != nil {
		return err
	}
	if size+int64(len(encoded))+1 > w.maxBytes {
		return ErrShadowFull
	}
	if err := w.sink.Append(ShadowStream, shadowName, record.SnapshotAt, record); err != nil {
		return err
	}
	return w.pruneLocked(time.Now().UTC())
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

func (w *ShadowWriter) pruneLocked(now time.Time) error {
	root := w.streamRoot()
	entries, err := os.ReadDir(root)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	type dayDir struct {
		name string
		day  time.Time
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
	cutoff := now.UTC().Add(-w.retention)
	for _, dir := range days {
		if dir.day.Before(cutoff) {
			if err := os.RemoveAll(filepath.Join(root, dir.name)); err != nil {
				return fmt.Errorf("krmovers: shadow retention prune failed: %w", err)
			}
		}
	}
	for len(days) > 1 {
		size, err := w.sizeLocked()
		if err != nil || size <= w.maxBytes {
			return err
		}
		if err := os.RemoveAll(filepath.Join(root, days[0].name)); err != nil {
			return fmt.Errorf("krmovers: shadow cap prune failed: %w", err)
		}
		days = days[1:]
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
