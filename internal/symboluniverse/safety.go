package symboluniverse

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"slices"
	"time"
)

type CoverageError struct {
	Group   string `json:"cohort"`
	Missing int    `json:"missing"`
	Active  int    `json:"previous_active"`
	Digest  string `json:"snapshot_sha256"`
}

func (e *CoverageError) Error() string {
	return fmt.Sprintf("%s: %s lost %d of %d active keys (snapshot SHA-256 %s)", e.Code(), e.Group, e.Missing, e.Active, e.Digest)
}

func (e *CoverageError) Code() string { return "universe_coverage_drop" }

// ValidateApprovedSnapshot accepts an independently confirmed snapshot by its
// exact digest. It quarantines a disappeared group or a loss of at least
// five and 10% of the previous active keys. Freshness is always required.
func ValidateApprovedSnapshot(market Market, snapshot, existing map[string]Row, approvedDigest string) (bool, error) {
	if len(snapshot) == 0 {
		return false, failure("universe_empty")
	}
	type counts struct{ active, missing, incoming int }
	groups := make(map[string]counts)
	cohort := func(row Row) string {
		if market == Upbit {
			return row.QuoteCurrency
		}
		return row.Exchange
	}
	var observation, latest time.Time
	for _, row := range snapshot {
		if market == Upbit {
			if row.ObservedAt == nil || (!observation.IsZero() && !observation.Equal(*row.ObservedAt)) {
				return false, failure("universe_invalid_observation")
			}
			observation = *row.ObservedAt
		}
		group := cohort(row)
		count := groups[group]
		count.incoming++
		groups[group] = count
		if market == KR && row.NXTEligible {
			count := groups[group+" NXT"]
			count.incoming++
			groups[group+" NXT"] = count
		}
	}
	for key, row := range existing {
		incoming, listed := snapshot[key]
		// Inactive observations also protect against a stale refresh after a
		// newer run deactivated the only copy of an observed market.
		if market == Upbit && row.ObservedAt != nil && row.ObservedAt.After(latest) {
			latest = *row.ObservedAt
		}
		if !row.Active {
			continue
		}
		group := cohort(row)
		count := groups[group]
		count.active++
		if !listed {
			count.missing++
		}
		groups[group] = count
		if market == KR && row.NXTEligible {
			count := groups[group+" NXT"]
			count.active++
			if !listed || !incoming.NXTEligible {
				count.missing++
			}
			groups[group+" NXT"] = count
		}
	}
	if market == Upbit && observation.Before(latest) {
		return false, failure("universe_stale_observation")
	}
	if approvedDigest != "" {
		digest, err := snapshotDigest(market, snapshot)
		if err != nil {
			return false, err
		}
		if digest == approvedDigest {
			return true, nil
		}
	}
	names := make([]string, 0, len(groups))
	for group := range groups {
		names = append(names, group)
	}
	slices.Sort(names)
	for _, group := range names {
		count := groups[group]
		if (count.active != 0 && count.incoming == 0 && count.missing != 0) ||
			(count.missing >= 5 && count.missing*10 >= count.active) {
			digest, err := snapshotDigest(market, snapshot)
			if err != nil {
				return false, err
			}
			return false, &CoverageError{Group: group, Missing: count.missing, Active: count.active, Digest: digest}
		}
	}
	return false, nil
}

// snapshotDigest commits to every normalized provider row and market. The
// local receipt time is excluded so a new capture of the same facts can match.
func snapshotDigest(market Market, snapshot map[string]Row) (string, error) {
	rows := make([]Row, 0, len(snapshot))
	for _, key := range sortedKeys(snapshot) {
		row := snapshot[key]
		row.ObservedAt = nil
		rows = append(rows, row)
	}
	encoded, err := json.Marshal(struct {
		Market Market `json:"market"`
		Rows   []Row  `json:"rows"`
	}{Market: market, Rows: rows})
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(encoded)
	return hex.EncodeToString(sum[:]), nil
}
