// Package recording writes append-only market evidence into UTC day partitions.
package recording

import (
	"bytes"
	"compress/gzip"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"sync"
	"syscall"
	"time"
)

var (
	safeName     = regexp.MustCompile(`^[A-Za-z0-9_-]{1,32}$`)
	safeFileName = regexp.MustCompile(`^[A-Za-z0-9_.-]{1,32}$`)
)

// SafeName reports whether name is safe as one path component.
func SafeName(name string) bool {
	return name != "." && name != ".." && safeFileName.MatchString(name)
}

// StreamLock excludes another process from writing the same stream under a root.
type StreamLock struct{ file *os.File }

func AcquireStreamLock(root, stream string) (*StreamLock, error) {
	if root == "" || !safeName.MatchString(stream) {
		return nil, errors.New("recording: 잘못된 루트 또는 스트림 이름")
	}
	if err := os.MkdirAll(root, 0750); err != nil {
		return nil, fmt.Errorf("recording: 루트 디렉터리 생성 실패: %w", err)
	}
	file, err := os.OpenFile(filepath.Join(root, ".fillwire-"+stream+".lock"), os.O_CREATE|os.O_RDWR, 0640)
	if err != nil {
		return nil, fmt.Errorf("recording: 스트림 잠금 파일 열기 실패: %w", err)
	}
	if err := syscall.Flock(int(file.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		_ = file.Close()
		return nil, fmt.Errorf("recording: %s 스트림이 이미 다른 프로세스에서 기록 중입니다", stream)
	}
	return &StreamLock{file: file}, nil
}

func (l *StreamLock) Close() error {
	if l == nil || l.file == nil {
		return nil
	}
	err := syscall.Flock(int(l.file.Fd()), syscall.LOCK_UN)
	closeErr := l.file.Close()
	l.file = nil
	return errors.Join(err, closeErr)
}

// DailyWriter serializes records into <root>/<stream>/<UTC day>/<name>.jsonl.
// Closed days are synced and gzip-compressed; existing files are appended.
type DailyWriter struct {
	mu     sync.Mutex
	root   string
	stream string
	name   string
	day    string
	file   dailyFile
	late   *DailyWriter // receipt-day writes to a closed partition, guarded by mu
	closed bool
	dirty  bool
}

type dailyFile interface {
	io.Writer
	Sync() error
	Close() error
	Name() string
	Seek(int64, int) (int64, error)
	Truncate(int64) error
}

func NewDailyWriter(root, stream, name string) (*DailyWriter, error) {
	if root == "" || !safeName.MatchString(stream) || !SafeName(name) {
		return nil, errors.New("recording: 루트, 스트림 또는 이름이 잘못되었습니다")
	}
	return &DailyWriter{root: root, stream: stream, name: name}, nil
}

func (w *DailyWriter) Append(at time.Time, value any) error {
	return w.append(at, value, false)
}

func (w *DailyWriter) append(at time.Time, value any, receiptDay bool) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return errors.New("recording: 기록기가 닫혔습니다")
	}
	day := at.UTC().Format(time.DateOnly)
	if w.day != "" && day < w.day {
		if receiptDay {
			// Keep the live partition open while appending a late batch to
			// its original day. Reuse one late writer for consecutive rows.
			if w.late == nil {
				w.late = &DailyWriter{root: w.root, stream: w.stream, name: w.name}
			}
			return w.late.appendDay(day, value)
		}
		// Clock corrections on ordinary appends stay in the active day.
		day = w.day
	}
	if w.late != nil {
		if err := w.late.closeDay(); err != nil {
			return err
		}
		w.late = nil
	}
	return w.appendDay(day, value)
}

func (w *DailyWriter) appendDay(day string, value any) error {
	if w.dirty {
		if err := w.repairActiveTail(); err != nil {
			return err
		}
	}
	if w.file == nil || day != w.day {
		if err := w.rotate(day); err != nil {
			return err
		}
	}
	encoded, err := json.Marshal(value)
	if err != nil {
		return fmt.Errorf("recording: 인코딩 실패: %w", err)
	}
	data := append(encoded, '\n')
	start, err := w.file.Seek(0, io.SeekEnd)
	if err != nil {
		return fmt.Errorf("recording: 추가 위치 확인 실패: %w", err)
	}
	n, writeErr := w.file.Write(data)
	if writeErr != nil || n != len(data) {
		truncateErr := w.file.Truncate(start)
		_, seekErr := w.file.Seek(0, io.SeekEnd)
		if truncateErr != nil {
			w.dirty = true
		}
		return fmt.Errorf("recording: 추가 기록 실패: %w", errors.Join(writeErr, io.ErrShortWrite, truncateErr, seekErr))
	}
	return nil
}

func (w *DailyWriter) repairActiveTail() error {
	old := w.file
	if old == nil {
		w.dirty = false
		return nil
	}
	path := old.Name()
	w.file = nil
	closeErr := old.Close()
	repairErr := repairTrailingLine(path)
	var f *os.File
	var openErr error
	if repairErr == nil {
		f, openErr = os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0640)
	}
	if f != nil {
		w.file = f
		w.dirty = false
	}
	return errors.Join(wrapError("recording: 불완전한 레코드 복구 중 닫기 실패", closeErr), wrapError("recording: 불완전한 레코드 복구 실패", repairErr), wrapError("recording: 파일 다시 열기 실패", openErr))
}

func (w *DailyWriter) rotate(day string) error {
	if w.file != nil {
		if err := w.closeDay(); err != nil {
			return err
		}
	}
	dir := filepath.Join(w.root, w.stream, day)
	if err := os.MkdirAll(dir, 0750); err != nil {
		return fmt.Errorf("recording: 날짜 디렉터리 생성 실패: %w", err)
	}
	path := filepath.Join(dir, w.name+".jsonl")
	if err := restoreCompressed(path); err != nil {
		return err
	}
	if err := repairTrailingLine(path); err != nil {
		return fmt.Errorf("recording: 마지막 불완전 레코드 정리 실패: %w", err)
	}
	file, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0640)
	if err != nil {
		return fmt.Errorf("recording: 파일 열기 실패: %w", err)
	}
	w.file, w.day = file, day
	return nil
}

// restoreCompressed makes a previously closed partition appendable after a
// clock rollback or a restart configured against an older date.
func restoreCompressed(path string) error {
	compressed := path + ".gz"
	if _, err := os.Stat(compressed); errors.Is(err, os.ErrNotExist) {
		return nil
	} else if err != nil {
		return err
	}
	tmp, err := os.CreateTemp(filepath.Dir(path), ".fillwire-restore-*.tmp")
	if err != nil {
		return err
	}
	if err := tmp.Chmod(0640); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmp.Name())
		return err
	}
	cleanup := func() { _ = tmp.Close(); _ = os.Remove(tmp.Name()) }
	f, err := os.Open(compressed)
	if err != nil {
		cleanup()
		return err
	}
	gz, err := gzip.NewReader(f)
	if err != nil {
		_ = f.Close()
		cleanup()
		return err
	}
	existingHash := sha256.New()
	existingSize, copyErr := io.Copy(io.MultiWriter(tmp, existingHash), gz)
	closeGZErr := gz.Close()
	closeInErr := f.Close()
	if copyErr != nil || closeGZErr != nil || closeInErr != nil {
		cleanup()
		return errors.Join(copyErr, closeGZErr, closeInErr)
	}
	if raw, err := os.Open(path); err == nil {
		rawHash := sha256.New()
		var rawSize int64
		rawSize, copyErr = io.Copy(rawHash, raw)
		if copyErr == nil {
			prefixMatches := false
			if rawSize >= existingSize {
				prefixHash := sha256.New()
				_, copyErr = io.CopyN(prefixHash, io.NewSectionReader(raw, 0, existingSize), existingSize)
				prefixMatches = copyErr == nil && bytes.Equal(existingHash.Sum(nil), prefixHash.Sum(nil))
			}
			if copyErr == nil {
				if prefixMatches {
					_, copyErr = raw.Seek(existingSize, io.SeekStart)
				} else if bytes.Equal(existingHash.Sum(nil), rawHash.Sum(nil)) {
					_, copyErr = raw.Seek(0, io.SeekEnd)
				} else {
					_, copyErr = raw.Seek(0, io.SeekStart)
				}
			}
			if copyErr == nil {
				_, copyErr = io.Copy(tmp, raw)
			}
		}
		closeInErr = raw.Close()
		if copyErr != nil || closeInErr != nil {
			cleanup()
			return errors.Join(copyErr, closeInErr)
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		cleanup()
		return err
	}
	if err := tmp.Sync(); err != nil {
		cleanup()
		return err
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmp.Name())
		return err
	}
	if err := os.Rename(tmp.Name(), path); err != nil {
		_ = os.Remove(tmp.Name())
		return err
	}
	if err := os.Remove(compressed); err != nil {
		return err
	}
	return nil
}

// repairTrailingLine discards only an incomplete final JSONL record. A process
// killed mid-write can leave bytes without a newline; appending must not join
// the next record to that fragment.
func repairTrailingLine(path string) error {
	f, err := os.OpenFile(path, os.O_RDWR, 0640)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil || info.Size() == 0 {
		return err
	}
	var last [1]byte
	if _, err := f.ReadAt(last[:], info.Size()-1); err != nil {
		return err
	}
	if last[0] == '\n' {
		return nil
	}
	const blockSize = 4096
	end := info.Size()
	buffer := make([]byte, blockSize)
	for end > 0 {
		start := end - blockSize
		if start < 0 {
			start = 0
		}
		n, err := f.ReadAt(buffer[:end-start], start)
		if err != nil && !errors.Is(err, io.EOF) {
			return err
		}
		if i := bytes.LastIndexByte(buffer[:n], '\n'); i >= 0 {
			return f.Truncate(start + int64(i) + 1)
		}
		end = start
	}
	return f.Truncate(0)
}

func (w *DailyWriter) closeDay() error {
	old := w.file
	w.file = nil
	if old == nil {
		return nil
	}
	syncErr := old.Sync()
	closeErr := old.Close()
	gzipErr := gzipFile(old.Name())
	return errors.Join(wrapError("recording: sync", syncErr), wrapError("recording: close", closeErr), gzipErr)
}

func wrapError(operation string, err error) error {
	if err == nil {
		return nil
	}
	return fmt.Errorf("%s: %w", operation, err)
}

func gzipFile(path string) error {
	in, err := os.Open(path)
	if err != nil {
		return err
	}
	defer in.Close()
	out, err := os.CreateTemp(filepath.Dir(path), ".fillwire-gzip-*.tmp")
	if err != nil {
		return fmt.Errorf("recording: gzip 파일 생성 실패: %w", err)
	}
	if err := out.Chmod(0640); err != nil {
		_ = out.Close()
		_ = os.Remove(out.Name())
		return err
	}
	gz := gzip.NewWriter(out)
	_, copyErr := io.Copy(gz, in)
	closeGZErr := gz.Close()
	syncErr := out.Sync()
	closeErr := out.Close()
	if copyErr != nil || closeGZErr != nil || syncErr != nil || closeErr != nil {
		_ = os.Remove(out.Name())
		return errors.Join(copyErr, closeGZErr, syncErr, closeErr)
	}
	if err := os.Rename(out.Name(), path+".gz"); err != nil {
		_ = os.Remove(out.Name())
		return fmt.Errorf("recording: gzip 파일 교체 실패: %w", err)
	}
	if err := os.Remove(path); err != nil {
		return err
	}
	return nil
}

func (w *DailyWriter) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return nil
	}
	w.closed = true
	var lateErr error
	if w.late != nil {
		lateErr = w.late.closeDay()
		w.late = nil
	}
	if w.file == nil {
		return lateErr
	}
	old := w.file
	w.file = nil
	return errors.Join(lateErr, old.Sync(), old.Close())
}

// Sink manages independent per-stream and per-name day writers.
type Sink struct {
	mu      sync.Mutex
	pending sync.WaitGroup
	root    string
	writers map[string]*DailyWriter
	locks   map[string]*StreamLock
	closed  bool
	shut    bool
}

// ErrCloseTimeout reports that CloseWithin stopped waiting for accepted appends.
// The writers and stream locks stay open until the process exits.
var ErrCloseTimeout = errors.New("recording: 기록 쓰기가 끝나기 전에 싱크 닫기 시간이 초과되었습니다")

func NewSink(root string, streams ...string) (*Sink, error) {
	if root == "" {
		return nil, errors.New("recording: 루트 디렉터리가 필요합니다")
	}
	s := &Sink{root: root, writers: map[string]*DailyWriter{}, locks: map[string]*StreamLock{}}
	for _, stream := range streams {
		if err := s.lockStream(stream); err != nil {
			_ = s.Close()
			return nil, err
		}
	}
	return s, nil
}

func (s *Sink) lockStream(stream string) error {
	if s.locks[stream] != nil {
		return nil
	}
	lock, err := AcquireStreamLock(s.root, stream)
	if err != nil {
		return err
	}
	s.locks[stream] = lock
	return nil
}

func (s *Sink) Append(stream, name string, at time.Time, value any) error {
	return s.append(stream, name, at, value, false)
}

// AppendReceiptDay keeps late evidence in its UTC receipt-day partition,
// even if the live partition has already advanced.
func (s *Sink) AppendReceiptDay(stream, name string, at time.Time, value any) error {
	return s.append(stream, name, at, value, true)
}

func (s *Sink) append(stream, name string, at time.Time, value any, receiptDay bool) error {
	w, err := s.beginAppend(stream, name)
	if err != nil {
		return err
	}
	defer s.pending.Done()
	return w.append(at, value, receiptDay)
}

func (s *Sink) beginAppend(stream, name string) (*DailyWriter, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil, errors.New("recording: 싱크가 닫혔습니다")
	}
	if err := s.lockStream(stream); err != nil {
		return nil, err
	}
	key := stream + "/" + name
	w := s.writers[key]
	if w == nil {
		var err error
		w, err = NewDailyWriter(s.root, stream, name)
		if err != nil {
			return nil, err
		}
		s.writers[key] = w
	}
	s.pending.Add(1)
	return w, nil
}

// Close refuses new appends, waits for accepted ones, and closes every writer
// and lock.
func (s *Sink) Close() error { return s.CloseWithin(0) }

// CloseWithin is Close with a bound on the wait for accepted appends. A timeout
// above zero returns ErrCloseTimeout when the wait expires; a later call waits
// again. A timeout of zero or less waits without a bound.
func (s *Sink) CloseWithin(timeout time.Duration) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	// Appends register under mu and finish without it. Refusing new appends
	// first stops the pending count from growing during the wait.
	s.closed = true
	if s.shut {
		return nil
	}
	// Keep the process locks until all accepted writes and writer closes have
	// completed, or until the bound expires.
	if err := s.waitPending(timeout); err != nil {
		return err
	}
	s.shut = true
	var errs []error
	for _, w := range s.writers {
		if err := w.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	for _, lock := range s.locks {
		if err := lock.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// waitPending waits for accepted appends. It is called with s.mu held and only
// after closed is set, so no new append can add to the pending count.
func (s *Sink) waitPending(timeout time.Duration) error {
	if timeout <= 0 {
		s.pending.Wait()
		return nil
	}
	drained := make(chan struct{})
	go func() {
		s.pending.Wait()
		close(drained)
	}()
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case <-drained:
		return nil
	case <-timer.C:
		return ErrCloseTimeout
	}
}
