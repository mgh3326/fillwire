package fnguide

import (
	"reflect"
	"testing"
)

func TestParseExpectedUniverse(t *testing.T) {
	got, err := ParseExpectedUniverse([]byte(`{"2026-12-21":["005930","000660"],"2026-12-22":["005930"]}`))
	if err != nil {
		t.Fatal(err)
	}
	want := map[string][]string{"2026-12-21": {"005930", "000660"}, "2026-12-22": {"005930"}}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %v", got)
	}
}

func TestParseExpectedUniverseRejectsAmbiguousManifests(t *testing.T) {
	for name, input := range map[string]string{
		"duplicate date":   `{"2026-12-21":["005930","000660"],"2026-12-21":["005930"]}`,
		"bad date":         `{"2026-13-21":["005930"]}`,
		"non-iso date":     `{"21/12/2026":["005930"]}`,
		"short symbol":     `{"2026-12-21":["5930"]}`,
		"non-digit symbol": `{"2026-12-21":["00593A"]}`,
		"duplicate symbol": `{"2026-12-21":["005930","005930"]}`,
		"non-list value":   `{"2026-12-21":"005930"}`,
		"not an object":    `["005930"]`,
		"trailing content": `{"2026-12-21":["005930"]} {}`,
		"truncated":        `{"2026-12-21":["005930"]`,
		"empty input":      ``,
	} {
		if got, err := ParseExpectedUniverse([]byte(input)); err == nil {
			t.Errorf("%s: accepted %v", name, got)
		}
	}
}
