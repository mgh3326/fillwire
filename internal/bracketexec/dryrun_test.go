package bracketexec

import (
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/mgh3326/fillwire/internal/bracketjournal"
	"github.com/mgh3326/fillwire/internal/bracketplan"
)

var (
	noon  = time.Date(2026, 12, 21, 3, 0, 0, 0, time.UTC)
	first = uuid.MustParse("6f8656e0-9960-4541-a719-d3696f5994bf")
)

func wire(version int64, change func(*bracketplan.Plan)) bracketplan.Plan {
	p := bracketplan.Plan{ID: first.String(), Version: version, Account: bracketplan.MockAccount, CreatedBy: "pickle",
		CreatedAt: "2026-12-21T00:00:00Z", ValidUntil: "2026-12-21T06:00:00Z", State: "approved",
		Market: "kr", Venue: "KRX", Symbol: "005930", Side: "buy", Quantity: "10", StopPrice: "69000", TargetPrice: "75000"}
	p.Entry.Type, p.Entry.Trigger, p.Entry.Price = "limit", "ask_at_or_below", "71000"
	if change != nil {
		change(&p)
	}
	return p
}

func TestEvaluate(t *testing.T) {
	deadline := noon.Add(3 * time.Hour)
	key := func(version int64) bracketjournal.PlanKey {
		return bracketjournal.PlanKey{ID: first, Version: version}
	}
	hash := func(p bracketplan.Plan) string {
		sha, err := p.SHA256()
		if err != nil {
			t.Fatal(err)
		}
		return sha
	}
	v1, v2 := wire(1, nil), wire(2, nil)
	changed := wire(1, func(p *bracketplan.Plan) { p.Quantity = "20" })
	recorded := func(p bracketplan.Plan) bracketjournal.PlanRecord {
		return bracketjournal.PlanRecord{Key: key(p.Version), SHA256: hash(p), ValidUntil: deadline}
	}
	ended, claimed := recorded(v1), recorded(v1)
	ended.Ended, claimed.Claimed = true, true
	undated := recorded(v1)
	undated.ValidUntil = time.Time{}
	late := deadline.Add(MaxClockSkew)
	for _, test := range []struct {
		name     string
		listed   []bracketplan.Plan
		recorded []bracketjournal.PlanRecord
		now      time.Time
		want     []string // "" armed, else part of the refusal
		ends     []End
	}{
		{name: "new plan", listed: []bracketplan.Plan{v1}, want: []string{""}},
		{name: "recorded plan stays armed", listed: []bracketplan.Plan{v1}, recorded: []bracketjournal.PlanRecord{recorded(v1)}, want: []string{""}},
		{name: "recorded version with another body", listed: []bracketplan.Plan{changed}, recorded: []bracketjournal.PlanRecord{recorded(v1)}, want: []string{"기록된 해시"}},
		{name: "one version with two bodies", listed: []bracketplan.Plan{v1, changed}, want: []string{"다른 행과", "다른 행과"}},
		{name: "one version listed twice", listed: []bracketplan.Plan{v1, v1}, want: []string{"", "두 번"}},
		{name: "superseded", listed: []bracketplan.Plan{v1, v2}, recorded: []bracketjournal.PlanRecord{recorded(v1)},
			want: []string{"더 새로운 버전", ""}, ends: []End{{key(1), bracketjournal.EntrySuperseded}}},
		{name: "older version listed after a newer one was recorded", listed: []bracketplan.Plan{v1}, recorded: []bracketjournal.PlanRecord{recorded(v2)},
			want: []string{"더 새로운 버전"}, ends: []End{{key(2), bracketjournal.EntryCancelled}}},
		{name: "cancelled", recorded: []bracketjournal.PlanRecord{recorded(v1)}, ends: []End{{key(1), bracketjournal.EntryCancelled}}},
		{name: "expired", listed: []bracketplan.Plan{v1}, recorded: []bracketjournal.PlanRecord{recorded(v1)}, now: late,
			want: []string{"만료"}, ends: []End{{key(1), bracketjournal.EntryExpired}}},
		{name: "record without a deadline", listed: []bracketplan.Plan{changed}, recorded: []bracketjournal.PlanRecord{undated}, now: late, want: []string{"만료"}},
		{name: "missing just before the skew margin", recorded: []bracketjournal.PlanRecord{recorded(v1)}, now: deadline.Add(-MaxClockSkew - time.Second),
			ends: []End{{key(1), bracketjournal.EntryCancelled}}},
		{name: "missing while its expiry is uncertain", recorded: []bracketjournal.PlanRecord{recorded(v1)}, now: deadline.Add(-time.Minute)},
		{name: "listed while its expiry is uncertain", listed: []bracketplan.Plan{v1}, recorded: []bracketjournal.PlanRecord{recorded(v1)},
			now: deadline.Add(MaxClockSkew - time.Second), want: []string{"만료"}},
		{name: "missing after its deadline", recorded: []bracketjournal.PlanRecord{recorded(v1)}, now: late, ends: []End{{key(1), bracketjournal.EntryExpired}}},
		{name: "ended version listed again", listed: []bracketplan.Plan{v1}, recorded: []bracketjournal.PlanRecord{ended}, want: []string{"끝난 것으로"}},
		{name: "claimed version is not ended", recorded: []bracketjournal.PlanRecord{claimed}, want: []string{"클레임이 이미"}},
		{name: "new version of a claimed plan", listed: []bracketplan.Plan{v2}, recorded: []bracketjournal.PlanRecord{claimed}, want: []string{"클레임이 이미", "클레임이 이미"}},
		{name: "refused plan", listed: []bracketplan.Plan{wire(1, func(p *bracketplan.Plan) { p.StopPrice = "72000" })}, want: []string{"손절가"}},
	} {
		t.Run(test.name, func(t *testing.T) {
			if test.now.IsZero() {
				test.now = noon
			}
			decisions, ends := Evaluate(test.listed, test.recorded, test.now)
			if len(decisions) != len(test.want) || !reflect.DeepEqual(ends, test.ends) {
				t.Fatalf("decisions %+v ends %+v", decisions, ends)
			}
			for i, d := range decisions {
				if (d.Refusal == nil) != (test.want[i] == "") || d.Refusal != nil && !strings.Contains(d.Refusal.Error(), test.want[i]) {
					t.Errorf("plan %d: refusal %v, want %q", i, d.Refusal, test.want[i])
				}
				if d.Refusal == nil && d.SHA256 != hash(test.listed[i]) {
					t.Errorf("plan %d: hash %q", i, d.SHA256)
				}
			}
		})
	}
}

func TestParsePlanRounding(t *testing.T) {
	plan, err := ParsePlan(wire(1, func(p *bracketplan.Plan) { p.StopPrice, p.TargetPrice = "69000.9", "75000.1" }))
	if err != nil || plan.Entry != 71000 || plan.Stop != 69000 || plan.Target != 75100 || plan.Quantity != 10 {
		t.Fatalf("%+v: %v", plan, err)
	}
	if _, err := ParsePlan(wire(1, func(p *bracketplan.Plan) { p.Quantity = "0.5" })); err == nil {
		t.Fatal("a fraction of a share was accepted")
	}
}

func TestClaimedExitSurvivesExpiryAndSupersession(t *testing.T) {
	p := wire(1, nil)
	plan, err := ParsePlan(p)
	if err != nil {
		t.Fatal(err)
	}
	sha, err := p.SHA256()
	if err != nil {
		t.Fatal(err)
	}
	body, err := p.CanonicalJSON()
	if err != nil {
		t.Fatal(err)
	}
	record := bracketjournal.PlanRecord{Key: plan.Key, SHA256: sha, Claimed: true, Snapshot: string(body)}
	for _, tc := range []struct {
		name string
		list []bracketplan.Plan
		at   time.Time
	}{
		{"expired", []bracketplan.Plan{p}, plan.ValidUntil},
		{"superseded", []bracketplan.Plan{p, wire(2, nil)}, noon},
		{"missing", nil, noon},
		{"body changed", []bracketplan.Plan{wire(1, func(p *bracketplan.Plan) { p.StopPrice = "66000" })}, noon},
	} {
		t.Run(tc.name, func(t *testing.T) {
			decisions, ends := Evaluate(tc.list, []bracketjournal.PlanRecord{record}, tc.at)
			if len(decisions) == 0 || !decisions[0].Claimed || !decisions[0].EntryBlock || decisions[0].Plan != plan || decisions[0].Refusal == nil || len(ends) != 0 {
				t.Fatalf("claimed exit candidate lost: %+v, terminal events %+v", decisions, ends)
			}
		})
	}
}

func TestDuplicateClaimedPlanBlocksWorkingEntry(t *testing.T) {
	p := wire(1, nil)
	plan, err := ParsePlan(p)
	if err != nil {
		t.Fatal(err)
	}
	sha, err := p.SHA256()
	if err != nil {
		t.Fatal(err)
	}
	record := bracketjournal.PlanRecord{Key: plan.Key, SHA256: sha, Claimed: true}
	for _, tc := range []struct {
		list    []bracketplan.Plan
		blocked bool
	}{
		{[]bracketplan.Plan{p}, false},
		{[]bracketplan.Plan{p, p}, true},
	} {
		decisions, ends := Evaluate(tc.list, []bracketjournal.PlanRecord{record}, noon)
		if len(decisions) != len(tc.list) || !decisions[0].Claimed || decisions[0].EntryBlock != tc.blocked || len(ends) != 0 {
			t.Fatalf("with %d listed rows, wanted working entry blocked=%t, got %+v, ends %+v",
				len(tc.list), tc.blocked, decisions, ends)
		}
	}
}
