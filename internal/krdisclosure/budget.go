package krdisclosure

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"syscall"
	"time"
)

// memBudget is a process-local KST-day allowance (tests).
type memBudget struct {
	limit int
	day   string
	calls int
}

func (b *memBudget) reserve(now time.Time) (int, error) {
	if day := now.In(kst).Format("2006-01-02"); day != b.day {
		b.day, b.calls = day, 0
	}
	if b.calls >= b.limit {
		return b.calls, errBudget
	}
	b.calls++
	return b.calls, nil
}

// fileBudget keeps the KST-day count of keyed attempts in a file, so a
// restart on the same day continues the count and every fillwire process
// pointed at the same file shares one allowance. Each reservation takes an
// exclusive flock on <path>.lock, reads, increments and atomically replaces
// the file. Counts are keyed by a fingerprint of the key, never the key. Any
// failure to read or write the file refuses the call (fails closed).
type fileBudget struct {
	path        string
	fingerprint string
	limit       int
}

type budgetEntry struct {
	Day   string `json:"day"`
	Calls int    `json:"calls"`
}

func keyFingerprint(key string) string {
	sum := sha256.Sum256([]byte("fillwire kr-disclosures OpenDART budget\x00" + key))
	return hex.EncodeToString(sum[:8])
}

func newFileBudget(path, key string, limit int) *fileBudget {
	return &fileBudget{path: path, fingerprint: keyFingerprint(key), limit: limit}
}

func (b *fileBudget) reserve(now time.Time) (int, error) {
	lock, err := os.OpenFile(b.path+".lock", os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return 0, fmt.Errorf("%w: budget lock unavailable", errBudget)
	}
	defer lock.Close()
	if err := syscall.Flock(int(lock.Fd()), syscall.LOCK_EX); err != nil {
		return 0, fmt.Errorf("%w: budget lock unavailable", errBudget)
	}
	defer syscall.Flock(int(lock.Fd()), syscall.LOCK_UN)

	state := map[string]budgetEntry{}
	data, err := os.ReadFile(b.path)
	switch {
	case errors.Is(err, fs.ErrNotExist):
	case err != nil:
		return 0, fmt.Errorf("%w: budget file unreadable", errBudget)
	default:
		if err := json.Unmarshal(data, &state); err != nil {
			return 0, fmt.Errorf("%w: budget file unreadable", errBudget)
		}
	}
	day := now.In(kst).Format("2006-01-02")
	entry := state[b.fingerprint]
	if entry.Day != day {
		entry = budgetEntry{Day: day}
	}
	if entry.Calls >= b.limit {
		return entry.Calls, errBudget
	}
	entry.Calls++
	next := map[string]budgetEntry{b.fingerprint: entry}
	for fp, e := range state {
		if fp != b.fingerprint && e.Day == day {
			next[fp] = e
		}
	}
	if err := writeAtomic(b.path, next); err != nil {
		return 0, fmt.Errorf("%w: budget file not written", errBudget)
	}
	return entry.Calls, nil
}

func writeAtomic(path string, v any) error {
	data, err := json.Marshal(v)
	if err != nil {
		return err
	}
	tmp, err := os.CreateTemp(filepath.Dir(path), ".kr-disclosures-budget-*")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name())
	if _, err := tmp.Write(data); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	return os.Rename(tmp.Name(), path)
}
