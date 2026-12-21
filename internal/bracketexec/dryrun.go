package bracketexec

import (
	"encoding/json"
	"errors"
	"time"

	"github.com/google/uuid"
	"github.com/mgh3326/fillwire/internal/bracketjournal"
	"github.com/mgh3326/fillwire/internal/bracketplan"
)

// Decision is the dry-run result for one listed plan. Refusal is nil when the
// plan may wait for its entry. Plan and SHA256 also describe a claimed
// version eligible for an exit preview; its entry refusal still applies.
type Decision struct {
	Source           bracketplan.Plan
	Plan             Plan
	SHA256           string
	Refusal          error
	Claimed          bool // this recorded version may need an exit preview
	EntryBlock       bool
	BackfillSnapshot bool // claimed version reconstructed from a verified listed body
	Orders           []Order
}

// MaxClockSkew is how far the clock that filtered the list may be from now.
// Closer than this to its deadline, a plan's expiry is not certain.
const MaxClockSkew = 2 * time.Minute

// End is a recorded version that will never enter.
type End struct {
	Plan bracketjournal.PlanKey
	Kind bracketjournal.EventKind
}

// Evaluate judges the complete list of approved plans against the recorded
// ones. A partial list must not be passed with a journal: a version missing
// from the list was cancelled, or had expired by the list's own clock, which
// the caller has checked to be within MaxClockSkew of now. An end cannot be
// taken back, so it is left to a later run while the clocks could disagree.
func Evaluate(listed []bracketplan.Plan, recorded []bracketjournal.PlanRecord, now time.Time) ([]Decision, []End) {
	newest := map[uuid.UUID]int64{} // listed or recorded
	bodies := map[bracketjournal.PlanKey]map[string]bool{}
	listedCount := map[bracketjournal.PlanKey]int{}
	for _, p := range listed {
		id, err := uuid.Parse(p.ID)
		if err != nil {
			continue
		}
		newest[id] = max(newest[id], p.Version)
		key := bracketjournal.PlanKey{ID: id, Version: p.Version}
		listedCount[key]++
		if bodies[key] == nil {
			bodies[key] = map[string]bool{}
		}
		sha, _ := p.SHA256() // "" is one more body; its row is refused below
		bodies[key][sha] = true
	}
	known := map[bracketjournal.PlanKey]bracketjournal.PlanRecord{}
	claimed := map[uuid.UUID]bool{}
	for _, r := range recorded {
		known[r.Key] = r
		newest[r.Key.ID] = max(newest[r.Key.ID], r.Key.Version)
		claimed[r.Key.ID] = claimed[r.Key.ID] || r.Claimed
	}

	firstIndex := map[bracketjournal.PlanKey]int{}
	var decisions []Decision
	for _, p := range listed {
		d := Decision{Source: p}
		plan, parseErr := ParsePlan(p)
		sha, hashErr := p.SHA256()
		refusal := p.Refusal(now)
		if parseErr == nil && hashErr == nil {
			_, repeated := firstIndex[plan.Key]
			if !repeated {
				firstIndex[plan.Key] = len(decisions)
			}
			record, seen := known[plan.Key]
			same := len(bodies[plan.Key]) == 1 && (!seen || sha == record.SHA256)
			switch {
			case refusal != nil:
			case !same:
				refusal = errors.New("같은 버전의 계획 내용이 기록된 해시 또는 목록의 다른 행과 다릅니다")
			case repeated:
				refusal = errors.New("같은 계획 버전이 목록에 두 번 있습니다")
			case plan.Key.Version != newest[plan.Key.ID]:
				refusal = errors.New("더 새로운 버전이 있습니다")
			case claimed[plan.Key.ID]:
				refusal = errors.New("이 계획의 주문 클레임이 이미 있습니다")
			case record.Ended:
				refusal = errors.New("진입 없이 끝난 것으로 기록된 버전입니다")
			}
		}
		for _, err := range []error{parseErr, hashErr} {
			if refusal == nil {
				refusal = err
			}
		}
		if refusal == nil {
			d.Plan, d.SHA256 = plan, sha
		}
		d.Refusal = refusal
		decisions = append(decisions, d)
	}

	// Exit eligibility comes from the exact journal version. The live list
	// can block a working entry, but cannot replace its protective prices.
	for _, record := range recorded {
		if !record.Claimed {
			continue
		}
		index, listed := firstIndex[record.Key]
		exit := Decision{
			Plan: Plan{Key: record.Key}, SHA256: record.SHA256, Claimed: true, EntryBlock: true,
			Source:  bracketplan.Plan{ID: record.Key.ID.String(), Version: record.Key.Version, Account: bracketplan.MockAccount},
			Refusal: errors.New("이 계획의 주문 클레임이 이미 있습니다"),
		}
		var snapshot bracketplan.Plan
		if json.Unmarshal([]byte(record.Snapshot), &snapshot) == nil {
			if plan, ok := exactRecordedPlan(snapshot, record); ok {
				exit.Plan, exit.Source = plan, snapshot
			}
		}
		if listed {
			current := decisions[index]
			if plan, ok := exactRecordedPlan(current.Source, record); ok {
				if exit.Plan.Symbol == "" {
					exit.Plan, exit.Source = plan, current.Source
					exit.BackfillSnapshot = true
				}
				exit.EntryBlock = record.Ended || newest[record.Key.ID] > record.Key.Version ||
					listedCount[record.Key] != 1 || current.Source.Refusal(now) != nil
			}
			exit.Refusal = current.Refusal
			decisions[index] = exit
		} else {
			decisions = append(decisions, exit)
		}
	}

	var ends []End
	for _, r := range recorded {
		switch {
		case r.Claimed || r.Ended:
		case newest[r.Key.ID] > r.Key.Version:
			ends = append(ends, End{r.Key, bracketjournal.EntrySuperseded})
		case r.ValidUntil.IsZero():
		case !now.Before(r.ValidUntil.Add(MaxClockSkew)):
			ends = append(ends, End{r.Key, bracketjournal.EntryExpired})
		case bodies[r.Key] == nil && now.Before(r.ValidUntil.Add(-MaxClockSkew)):
			ends = append(ends, End{r.Key, bracketjournal.EntryCancelled})
		}
	}
	return decisions, ends
}

// exactRecordedPlan checks the original plan's armability just before its
// deadline. Current expiry is an entry gate, never a restriction on exits.
func exactRecordedPlan(source bracketplan.Plan, record bracketjournal.PlanRecord) (Plan, bool) {
	plan, err := ParsePlan(source)
	if err != nil || plan.Key != record.Key || source.Refusal(plan.ValidUntil.Add(-time.Nanosecond)) != nil {
		return Plan{}, false
	}
	sha, err := source.SHA256()
	return plan, err == nil && sha == record.SHA256
}
