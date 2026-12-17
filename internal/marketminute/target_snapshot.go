package marketminute

import (
	"crypto/sha256"
	"encoding/hex"
	"sort"
	"strings"
	"time"
)

// TargetSnapshot identifies the auto_trader targets answer one poll used.
// computed_at/age_seconds are the endpoint's cache metadata when present. An
// endpoint without them is identified by the hash of the symbol list and the
// time fillwire fetched it.
type TargetSnapshot struct {
	ComputedAt    *time.Time `json:"computed_at,omitempty"`
	AgeSeconds    *float64   `json:"age_seconds,omitempty"`
	SymbolsSHA256 string     `json:"symbols_sha256,omitempty"`
	FetchedAt     *time.Time `json:"fetched_at,omitempty"`
}

// NewTargetSnapshot builds the reported snapshot. The symbol hash is canonical:
// the normalized symbols are sorted and joined one per line.
func NewTargetSnapshot(computedAt *time.Time, ageSeconds *float64, symbols []string, fetchedAt time.Time) *TargetSnapshot {
	snapshot := &TargetSnapshot{}
	if computedAt != nil {
		computed := computedAt.UTC()
		snapshot.ComputedAt = &computed
		if ageSeconds != nil {
			age := *ageSeconds
			snapshot.AgeSeconds = &age
		}
		return snapshot
	}
	canonical := append([]string(nil), symbols...)
	sort.Strings(canonical)
	sum := sha256.Sum256([]byte(strings.Join(canonical, "\n")))
	snapshot.SymbolsSHA256 = hex.EncodeToString(sum[:])
	fetched := fetchedAt.UTC()
	snapshot.FetchedAt = &fetched
	return snapshot
}

func cloneTargetSnapshot(snapshot *TargetSnapshot) *TargetSnapshot {
	if snapshot == nil {
		return nil
	}
	copied := *snapshot
	if snapshot.ComputedAt != nil {
		computed := *snapshot.ComputedAt
		copied.ComputedAt = &computed
	}
	if snapshot.AgeSeconds != nil {
		age := *snapshot.AgeSeconds
		copied.AgeSeconds = &age
	}
	if snapshot.FetchedAt != nil {
		fetched := *snapshot.FetchedAt
		copied.FetchedAt = &fetched
	}
	return &copied
}
