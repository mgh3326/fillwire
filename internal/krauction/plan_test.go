package krauction

import (
	"slices"
	"testing"
)

func planned(result PlanResult) []string {
	var out []string
	for _, reg := range result.Registrations {
		out = append(out, reg.TR+":"+reg.Symbol)
	}
	return out
}

var universe = []UniverseRow{
	{Symbol: "005930", Name: "삼성전자", NXTEligible: true},
	{Symbol: "005935", Name: "삼성전자우", NXTEligible: true},
	{Symbol: "005380", Name: "현대차", NXTEligible: true},
	{Symbol: "005385", Name: "현대차우"},
	{Symbol: "005387", Name: "현대차2우B"},
	{Symbol: "005389", Name: "현대차3우B"},
	{Symbol: "000660", Name: "SK하이닉스", NXTEligible: true},
	// Same prefix, not a preferred share.
	{Symbol: "000661", Name: "SK하이닉스신주"},
}

func TestPlanAddsPreferredSharesThenNXT(t *testing.T) {
	result := Plan([]string{"005380", "005930", "000660"}, universe, true, 40)
	want := []string{
		"H0STANC0:005380", "H0STANC0:005385", "H0STANC0:005387", "H0STANC0:005389",
		"H0STANC0:005930", "H0STANC0:005935",
		"H0STANC0:000660",
		"H0NXANC0:005380", "H0NXANC0:005930", "H0NXANC0:005935", "H0NXANC0:000660",
	}
	if got := planned(result); !slices.Equal(got, want) {
		t.Fatalf("plan %v\nwant %v", got, want)
	}
	if result.Preferred != 4 || result.Capped != 0 || !result.UniverseKnown {
		t.Fatalf("result %+v", result)
	}
}

func TestPlanEdges(t *testing.T) {
	// A preferred target is itself only; a target listed twice (directly
	// and as a preferred share) is planned once.
	result := Plan([]string{"005935", "005930"}, universe, true, 40)
	if got := planned(result); !slices.Equal(got, []string{"H0STANC0:005935", "H0STANC0:005930", "H0NXANC0:005935", "H0NXANC0:005930"}) {
		t.Fatalf("plan %v", got)
	}
	// No universe: the targets' KRX feeds only.
	result = Plan([]string{"005930", "005380"}, nil, false, 40)
	if got := planned(result); !slices.Equal(got, []string{"H0STANC0:005930", "H0STANC0:005380"}) || result.UniverseKnown {
		t.Fatalf("plan without universe %v", got)
	}
	// A target missing from the universe gets no preferred shares or NXT.
	result = Plan([]string{"123450"}, universe, true, 40)
	if got := planned(result); !slices.Equal(got, []string{"H0STANC0:123450"}) {
		t.Fatalf("plan %v", got)
	}
	// The cap drops NXT before KRX.
	result = Plan([]string{"005380", "005930"}, universe, true, 7)
	if got := planned(result); len(got) != 7 || got[6] != "H0NXANC0:005380" || result.Capped != 2 {
		t.Fatalf("capped plan %v (%d capped)", got, result.Capped)
	}
	if got := Prefixes([]string{"005930", "005935", "000660"}); !slices.Equal(got, []string{"00593", "00066"}) {
		t.Fatalf("prefixes %v", got)
	}
}

func TestIsPreferredName(t *testing.T) {
	for name, want := range map[string]bool{
		"삼성전자우": true, "현대차2우B": true, "한화3우B": true, "대한제당우": true, "XX우선주": true,
		"삼성전자": false, "우리금융지주": false, "우진": false, "SK하이닉스": false,
	} {
		if IsPreferredName(name) != want {
			t.Errorf("%s: %v", name, !want)
		}
	}
}
