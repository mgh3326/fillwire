package krtradingflags

import (
	"encoding/json"
	"os"
	"path/filepath"
	"sort"
	"testing"
)

func readTestdata(t *testing.T, name string) []byte {
	t.Helper()
	data, err := os.ReadFile(filepath.Join("testdata", name))
	if err != nil {
		t.Fatal(err)
	}
	return data
}

type goldenObservation struct {
	Symbol        string  `json:"symbol"`
	Category      string  `json:"category"`
	State         string  `json:"state"`
	Source        string  `json:"source"`
	RawCode       string  `json:"raw_code"`
	ReasonCode    *string `json:"reason_code"`
	EffectiveDate *string `json:"effective_date"`
}

type goldenFile struct {
	SkippedRows  int                 `json:"skipped_rows"`
	SkippedItems int                 `json:"skipped_items"`
	Observations []goldenObservation `json:"observations"`
}

func loadGolden(t *testing.T, name string) goldenFile {
	t.Helper()
	var golden goldenFile
	if err := json.Unmarshal(readTestdata(t, name), &golden); err != nil {
		t.Fatal(err)
	}
	return golden
}

func toGolden(observations []Observation) []goldenObservation {
	out := make([]goldenObservation, 0, len(observations))
	for _, obs := range observations {
		out = append(out, goldenObservation{
			Symbol:        obs.Symbol,
			Category:      obs.Category,
			State:         obs.State,
			Source:        obs.Source,
			RawCode:       obs.RawCode,
			ReasonCode:    obs.ReasonCode,
			EffectiveDate: obs.EffectiveDate,
		})
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Symbol != out[j].Symbol {
			return out[i].Symbol < out[j].Symbol
		}
		return out[i].Category < out[j].Category
	})
	return out
}
