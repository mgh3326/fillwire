package krdisclosure

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"syscall"
	"time"

	"github.com/mgh3326/fillwire/internal/kst"
)

// memBudget is a process-local KST-day allowance (tests).
type memBudget struct {
	limit int
	now   func() time.Time
	day   string
	calls int
}

func (b *memBudget) reserve() (int, error) {
	if day := b.now().In(kst.Zone).Format("2006-01-02"); day != b.day {
		b.day, b.calls = day, 0
	}
	if b.calls >= b.limit {
		return b.calls, errBudget
	}
	b.calls++
	return b.calls, nil
}

// budgetFormat names the -budget-file format. A file that is not exactly this
// format (another program's JSON, an empty file, unknown fields) is refused and
// left as it is: the budget never replaces a file it did not write.
const budgetFormat = "fillwire-kr-disclosures-budget/1"

type budgetState struct {
	Format string                 `json:"format"`
	Keys   map[string]budgetEntry `json:"keys"`
}

type budgetEntry struct {
	Day   string `json:"day"`
	Calls int    `json:"calls"`
}

// budgetKeepDays is how long another key's entry is kept: it is dropped once
// its day is more than this many days before the clock's KST day.
const budgetKeepDays = 7

// fileBudget keeps the KST-day count of keyed attempts in a file, so a
// restart on the same day continues the count and every fillwire process
// pointed at the same file shares one allowance. Each reservation takes an
// exclusive flock on <path>.lock, reads the clock under that lock, then reads,
// increments and atomically replaces the file. Counts are keyed by a
// fingerprint of the key, never the key. Any failure to read, validate or
// write the file refuses the call (fails closed).
type fileBudget struct {
	path        string
	fingerprint string
	limit       int
	clock       func() time.Time
}

func keyFingerprint(key string) string {
	sum := sha256.Sum256([]byte("fillwire kr-disclosures OpenDART budget\x00" + key))
	return hex.EncodeToString(sum[:8])
}

func newFileBudget(path, key string, limit int) *fileBudget {
	return &fileBudget{path: path, fingerprint: keyFingerprint(key), limit: limit, clock: time.Now}
}

func readBudget(path string) (budgetState, error) {
	data, err := os.ReadFile(path)
	if errors.Is(err, fs.ErrNotExist) {
		return budgetState{Format: budgetFormat, Keys: map[string]budgetEntry{}}, nil
	}
	if err != nil {
		return budgetState{}, err
	}
	var state budgetState
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	// The second decode must find the end of the file: only white space may
	// follow the object.
	if err := dec.Decode(&state); err != nil || dec.Decode(new(json.RawMessage)) != io.EOF || state.Format != budgetFormat || state.Keys == nil {
		return budgetState{}, errors.New("not a kr-disclosures budget file")
	}
	for _, e := range state.Keys {
		if _, err := time.Parse("2006-01-02", e.Day); err != nil || e.Calls < 0 {
			return budgetState{}, errors.New("not a kr-disclosures budget file")
		}
	}
	return state, nil
}

func (b *fileBudget) reserve() (int, error) {
	lock, err := os.OpenFile(b.path+".lock", os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return 0, fmt.Errorf("%w: budget lock unavailable", errBudget)
	}
	defer lock.Close()
	if err := syscall.Flock(int(lock.Fd()), syscall.LOCK_EX); err != nil {
		return 0, fmt.Errorf("%w: budget lock unavailable", errBudget)
	}
	defer syscall.Flock(int(lock.Fd()), syscall.LOCK_UN)

	state, err := readBudget(b.path)
	if err != nil {
		return 0, fmt.Errorf("%w: budget file refused", errBudget)
	}
	now := b.clock().In(kst.Zone)
	day := now.Format("2006-01-02")
	oldest := now.AddDate(0, 0, -budgetKeepDays).Format("2006-01-02")
	entry := state.Keys[b.fingerprint]
	switch {
	case entry.Day > day:
		// Another process already counts a later KST day (clock skew between
		// processes): count against that day, never reset it to an earlier one.
		day = entry.Day
	case entry.Day < day:
		entry = budgetEntry{Day: day}
	}
	if entry.Calls >= b.limit {
		return entry.Calls, errBudget
	}
	entry.Calls++
	next := budgetState{Format: budgetFormat, Keys: map[string]budgetEntry{b.fingerprint: entry}}
	for fp, e := range state.Keys {
		// Judged by the clock's day, not by the day this key counts against:
		// that one may lie ahead and must not expire another key's count.
		if fp != b.fingerprint && e.Day >= oldest {
			next.Keys[fp] = e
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
