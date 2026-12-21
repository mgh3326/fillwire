package symboluniverse

import (
	"fmt"
	"time"
)

// ValidateSnapshot quarantines an entire refresh before any writes when the
// response drops a cohort or loses at least five and 10% of its active keys.
// The count floor keeps routine turnover in small cohorts eligible.
func ValidateSnapshot(market Market, snapshot, existing map[string]Row) error {
	if len(snapshot) == 0 {
		return failure("universe_empty")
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
				return failure("universe_invalid_observation")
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
		return failure("universe_stale_observation")
	}
	for group, count := range groups {
		if (count.active != 0 && count.incoming == 0 && count.missing != 0) ||
			(count.missing >= 5 && count.missing*10 >= count.active) {
			return fmt.Errorf("%w: %s lost %d of %d active keys", failure("universe_coverage_drop"), group, count.missing, count.active)
		}
	}
	return nil
}
