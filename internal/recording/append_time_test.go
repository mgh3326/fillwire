package recording

import (
	"encoding/json"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

type blockingSyncFile struct {
	dailyFile
	started chan struct{}
	release <-chan struct{}
}

func (f blockingSyncFile) Sync() error {
	close(f.started)
	<-f.release
	return f.dailyFile.Sync()
}

type sampledRecord struct {
	mu        sync.Mutex
	at        time.Time
	connected bool
	snapshot  struct {
		At        time.Time `json:"at"`
		Connected bool      `json:"connected"`
	}
}

func (r *sampledRecord) RecordingAppendTime() time.Time {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.at
}
func (r *sampledRecord) PrepareRecordingAppend() (time.Time, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.snapshot.At, r.snapshot.Connected = r.at, r.connected
	return r.at, nil
}
func (r *sampledRecord) MarshalJSON() ([]byte, error) { return json.Marshal(r.snapshot) }
func (r *sampledRecord) update(at time.Time, connected bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.at, r.connected = at, connected
}

func TestAppendSamplesAfterRotationStall(t *testing.T) {
	root := t.TempDir()
	first := time.Date(2026, 1, 1, 23, 59, 59, 0, time.UTC)
	w, err := NewDailyWriter(root, "book", "kr")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = w.Close() })
	if err := w.Append(first, map[string]string{"kind": "book"}); err != nil {
		t.Fatal(err)
	}
	started, release := make(chan struct{}), make(chan struct{})
	var releaseOnce sync.Once
	defer releaseOnce.Do(func() { close(release) })
	w.file = blockingSyncFile{dailyFile: w.file, started: started, release: release}
	record := &sampledRecord{at: first.Add(time.Second), connected: true}
	done := make(chan error, 1)
	go func() { done <- w.Append(record.RecordingAppendTime(), record) }()
	<-started
	want := first.Add(21 * time.Second)
	record.update(want, false)
	releaseOnce.Do(func() { close(release) })
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(filepath.Join(root, "book", want.Format(time.DateOnly), "kr.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	var got struct {
		At        time.Time `json:"at"`
		Connected bool      `json:"connected"`
	}
	if err := json.Unmarshal(data, &got); err != nil {
		t.Fatal(err)
	}
	if got.Connected || !got.At.Equal(want) {
		t.Fatalf("record after rotation stall = %+v, want disconnected at %v", got, want)
	}
}
