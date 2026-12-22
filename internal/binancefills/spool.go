package binancefills

import (
	"bufio"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"syscall"
	"time"
)

const batchSize = 200

var errSpool = errors.New("Binance fills spool unavailable")

type batch struct {
	SourceRunID string `json:"source_run_id"`
	Fills       []fill `json:"fills"`
}

type spoolEntry struct {
	SourceRunID string `json:"source_run_id"`
	Fill        fill   `json:"fill"`
}

type gap struct {
	AccountFingerprint string     `json:"account_fingerprint"`
	Product            product    `json:"product,omitempty"`
	From               *time.Time `json:"from"` // null when the start is unknown.
	To                 *time.Time `json:"to"`
	Reason             string     `json:"reason"`
}

type spool struct {
	dir         string
	fingerprint string
	journal     *os.File
	mu          sync.Mutex // Excludes reads of an unsynced journal tail.
	offset      int64      // Owned by the delivery goroutine.
}

func openSpool(dir, fingerprint string) (*spool, error) {
	root := dir
	dir = filepath.Join(root, fingerprint)
	if os.MkdirAll(dir, 0700) != nil || syncDir(root) != nil {
		return nil, errSpool
	}
	file, err := os.OpenFile(filepath.Join(dir, "fills.jsonl"), os.O_CREATE|os.O_RDWR|os.O_APPEND, 0600)
	if err != nil {
		return nil, errSpool
	}
	s := &spool{dir: dir, fingerprint: fingerprint, journal: file}
	if syscall.Flock(int(file.Fd()), syscall.LOCK_EX|syscall.LOCK_NB) != nil || s.restore() != nil {
		file.Close()
		return nil, errSpool
	}
	return s, nil
}

func (s *spool) restore() error {
	info, err := s.journal.Stat()
	if err != nil {
		return errSpool
	}
	var badCursor bool
	if raw, err := os.ReadFile(filepath.Join(s.dir, "cursor")); err == nil {
		s.offset, err = strconv.ParseInt(string(raw), 10, 64)
		badCursor = err != nil || s.offset < 0 || s.offset > info.Size()
		if !badCursor && s.offset > 0 {
			var boundary [1]byte
			if _, err := s.journal.ReadAt(boundary[:], s.offset-1); err != nil {
				return errSpool
			}
			badCursor = boundary[0] != '\n'
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return errSpool
	}
	if badCursor {
		if err := s.recordGap("", time.Unix(0, 0), time.Now(), "spool_cursor"); err != nil {
			return err
		}
		if err := s.ack(0); err != nil {
			return err
		}
	}
	if info.Size() > 0 {
		var tail [1]byte
		if _, err := s.journal.ReadAt(tail[:], info.Size()-1); err != nil {
			return errSpool
		}
		if tail[0] != '\n' {
			// Preserve the partial bytes. An invalid entry is accounted for
			// before the delivery cursor can advance past it.
			if _, err := s.journal.Write([]byte("\n")); err != nil || s.journal.Sync() != nil {
				return errSpool
			}
		}
	}
	return syncDir(s.dir)
}

func (s *spool) append(runID string, f fill) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return appendJSON(s.journal, spoolEntry{SourceRunID: runID, Fill: f})
}

func (s *spool) recordGap(p product, from, to time.Time, reason string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	file, err := os.OpenFile(filepath.Join(s.dir, "gaps.jsonl"), os.O_CREATE|os.O_RDWR|os.O_APPEND, 0600)
	if err != nil {
		return errSpool
	}
	defer file.Close()
	// An interrupted write can leave a partial last line. Finish that
	// line before appending so the next complete gap stays readable.
	info, err := file.Stat()
	if err != nil {
		return errSpool
	}
	if info.Size() == 0 {
		if syncDir(s.dir) != nil {
			return errSpool
		}
	} else {
		var tail [1]byte
		if _, err := file.ReadAt(tail[:], info.Size()-1); err != nil {
			return errSpool
		}
		if tail[0] != '\n' {
			if _, err := file.Write([]byte("\n")); err != nil {
				return errSpool
			}
		}
	}
	var lower, upper *time.Time
	if !from.IsZero() {
		utc := from.UTC()
		lower = &utc
	}
	if !to.IsZero() {
		if to.Before(from) {
			to = from
		}
		utc := to.UTC()
		upper = &utc
	}
	return appendJSON(file, gap{s.fingerprint, p, lower, upper, reason})
}

func appendJSON(file *os.File, value any) error {
	if json.NewEncoder(file).Encode(value) != nil || file.Sync() != nil {
		return errSpool
	}
	return nil
}

// next returns a single source run's batch and its following byte offset.
// A corrupt entry is reported separately and can advance only after a gap is recorded.
func (s *spool) next() (batch, int64, bool, error) {
	s.mu.Lock()
	info, err := s.journal.Stat()
	s.mu.Unlock()
	if err != nil || info.Size() < s.offset {
		return batch{}, 0, false, errSpool
	}
	reader := bufio.NewReader(io.NewSectionReader(s.journal, s.offset, info.Size()-s.offset))
	var b batch
	end := s.offset
	for len(b.Fills) < batchSize {
		line, err := reader.ReadBytes('\n')
		if err == io.EOF && len(line) == 0 {
			break
		}
		if err != nil {
			return batch{}, 0, false, errSpool
		}
		var entry spoolEntry
		if json.Unmarshal(line, &entry) != nil || entry.SourceRunID == "" ||
			entry.Fill.AccountFingerprint != s.fingerprint || entry.Fill.RawSHA256 == "" {
			if len(b.Fills) == 0 {
				return b, end + int64(len(line)), true, nil
			}
			break
		}
		if len(b.Fills) > 0 && entry.SourceRunID != b.SourceRunID {
			break
		}
		b.SourceRunID = entry.SourceRunID
		b.Fills = append(b.Fills, entry.Fill)
		end += int64(len(line))
	}
	return b, end, false, nil
}

func (s *spool) ack(end int64) error {
	if err := writeState(s.dir, "cursor", strconv.FormatInt(end, 10)); err != nil {
		return err
	}
	s.offset = end
	return nil
}

func writeState(dir, name, value string) error {
	file, err := os.CreateTemp(dir, "."+name+"-")
	if err != nil {
		return errSpool
	}
	defer os.Remove(file.Name())
	_, writeErr := file.WriteString(value)
	syncErr := file.Sync()
	closeErr := file.Close()
	if writeErr != nil || syncErr != nil || closeErr != nil ||
		os.Rename(file.Name(), filepath.Join(dir, name)) != nil {
		return errSpool
	}
	return syncDir(dir)
}

func syncDir(dir string) error {
	file, err := os.Open(dir)
	if err != nil {
		return errSpool
	}
	defer file.Close()
	if file.Sync() != nil {
		return errSpool
	}
	return nil
}
