package krdiscovery

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"

	"github.com/mgh3326/fillwire/internal/jsonx"
)

// State is the promoted set as the state file carries it to
// fillwire serve's book tape. The runner rewrites it after every pass.
type State struct {
	GeneratedAt time.Time  `json:"generated_at"`
	Day         string     `json:"day"`
	Window      string     `json:"window"`
	Threshold   float64    `json:"threshold"`
	Promoted    []Promoted `json:"promoted"`
}

// DefaultStateMaxAge is how old a state file may be before a reader treats
// the promoted set as empty: the discovery loop stopped, so its promotions
// lapse instead of holding budget forever.
const DefaultStateMaxAge = 5 * time.Minute

// maxStateBytes bounds a state file read.
const maxStateBytes = 1 << 20

// ErrStateStale reports a state file older than the reader's maximum age.
var ErrStateStale = errors.New("krdiscovery: state file is stale")

// WriteState replaces path atomically: a reader sees the previous file or
// the new one, never a partial write.
func WriteState(path string, state State) error {
	if state.Promoted == nil {
		state.Promoted = []Promoted{}
	}
	data, err := json.Marshal(state)
	if err != nil {
		return err
	}
	tmp, err := os.CreateTemp(filepath.Dir(path), ".kr-discovery-*.tmp")
	if err != nil {
		return fmt.Errorf("krdiscovery: state directory is not writable: %w", err)
	}
	name := tmp.Name()
	defer os.Remove(name)
	if _, err := tmp.Write(append(data, '\n')); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Chmod(0o644); err != nil {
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
	return os.Rename(name, path)
}

// ReadState reads a state file. A file older than maxAge (by generated_at)
// returns ErrStateStale with the decoded state, so the caller can log it and
// drop the promotions.
func ReadState(path string, now time.Time, maxAge time.Duration) (State, error) {
	file, err := os.Open(path)
	if err != nil {
		return State{}, err
	}
	defer file.Close()
	data, err := io.ReadAll(io.LimitReader(file, maxStateBytes+1))
	if err != nil {
		return State{}, err
	}
	if len(data) > maxStateBytes {
		return State{}, errors.New("krdiscovery: state file too large")
	}
	var state State
	if err := jsonx.DecodeStrict(data, &state); err != nil {
		return State{}, errors.New("krdiscovery: state file is not valid JSON")
	}
	if state.GeneratedAt.IsZero() {
		return State{}, errors.New("krdiscovery: state file has no generated_at")
	}
	for _, p := range state.Promoted {
		if _, ok := shortCode(p.Symbol); !ok {
			return State{}, fmt.Errorf("krdiscovery: state file symbol %q is not a KRX short code", p.Symbol)
		}
	}
	if maxAge > 0 && now.Sub(state.GeneratedAt) > maxAge {
		return state, ErrStateStale
	}
	return state, nil
}
