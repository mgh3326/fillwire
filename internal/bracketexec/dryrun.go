package bracketexec

import (
	"errors"
	"time"

	"github.com/google/uuid"
	"github.com/mgh3326/fillwire/internal/bracketjournal"
	"github.com/mgh3326/fillwire/internal/bracketplan"
)

// Decision is the dry-run result for one listed plan. Refusal is nil when the
// plan may wait for its entry. Claimed rows only carry the recorded key; they
// are reported as skipped without interpreting the listed body.
type Decision struct {
	Source  bracketplan.Plan
	Plan    Plan
	SHA256  string
	Refusal error
	Claimed bool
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
	known := map[bracketjournal.PlanKey]bracketjournal.PlanRecord{}
	claimed := map[uuid.UUID]bool{}
	for _, r := range recorded {
		known[r.Key] = r
		newest[r.Key.ID] = max(newest[r.Key.ID], r.Key.Version)
		claimed[r.Key.ID] = claimed[r.Key.ID] || r.Claimed
	}

	bodies := map[bracketjournal.PlanKey]map[string]bool{}
	for _, p := range listed {
		id, err := uuid.Parse(p.ID)
		if err != nil {
			continue
		}
		newest[id] = max(newest[id], p.Version)
		key := bracketjournal.PlanKey{ID: id, Version: p.Version}
		if known[key].Claimed {
			continue
		}
		if bodies[key] == nil {
			bodies[key] = map[string]bool{}
		}
		sha, _ := p.SHA256() // "" is one more body; its row is refused below
		bodies[key][sha] = true
	}

	judged := map[bracketjournal.PlanKey]bool{}
	var decisions []Decision
	for _, p := range listed {
		if id, err := uuid.Parse(p.ID); err == nil {
			key := bracketjournal.PlanKey{ID: id, Version: p.Version}
			if known[key].Claimed {
				if !judged[key] {
					decisions = append(decisions, Decision{
						Plan: Plan{Key: key}, Claimed: true, Refusal: errors.New("이 계획의 주문 클레임이 이미 있습니다"),
					})
					judged[key] = true
				}
				continue
			}
		}
		d := Decision{Source: p}
		plan, parseErr := ParsePlan(p)
		sha, hashErr := p.SHA256()
		refusal := p.Refusal(now)
		if parseErr == nil && hashErr == nil {
			repeated := judged[plan.Key]
			judged[plan.Key] = true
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
