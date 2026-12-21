package symboluniverse

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"time"
)

func ReadRows(market Market, reader io.Reader) (map[string]Row, error) {
	data, err := readPayload(reader)
	if err != nil {
		return nil, err
	}
	var rows []Row
	if err := json.Unmarshal(data, &rows); err != nil || rows == nil {
		return nil, errors.New("expected an array of table rows")
	}
	result := make(map[string]Row, len(rows))
	for _, row := range rows {
		key := row.key()
		if key == "" || (market == Upbit && (row.Market == "" || row.Symbol != "")) ||
			(market != Upbit && row.Market != "") {
			return nil, errors.New("invalid table row key")
		}
		if _, exists := result[key]; exists {
			return nil, fmt.Errorf("duplicate table row: %s", key)
		}
		result[key] = row
	}
	return result, nil
}

type Mismatch struct {
	Key string `json:"key"`
	Go  *Row   `json:"go"`
	AT  *Row   `json:"at"`
}

type ReplayResult struct {
	Market     Market         `json:"market"`
	Counts     Counts         `json:"counts"`
	Changes    Changes        `json:"changes"`
	Comparison *Comparison    `json:"comparison,omitempty"`
	Quarantine *CoverageError `json:"quarantine,omitempty"`
}

type Comparison struct {
	From       time.Time  `json:"from"`
	To         time.Time  `json:"to"`
	GoRows     int        `json:"go_rows"`
	ATRows     int        `json:"at_rows"`
	ATChanges  Counts     `json:"at_changes"`
	Mismatches []Mismatch `json:"mismatches"`
}

func Replay(market Market, snapshot, before, after map[string]Row, from, to time.Time) ReplayResult {
	changes := Plan(snapshot, before)
	result := ReplayResult{Market: market, Counts: changes.Counts(len(snapshot)), Changes: changes}
	if after == nil {
		return result
	}
	projected := maps.Clone(before)
	for _, group := range [][]Row{changes.Insert, changes.Update, changes.Deactivate} {
		for _, row := range group {
			projected[row.key()] = row
		}
	}
	comparison := &Comparison{
		From: from, To: to, GoRows: len(projected), ATRows: len(after), Mismatches: []Mismatch{},
	}
	for _, key := range sortedKeys(projected) {
		got := projected[key]
		want, exists := after[key]
		if !exists {
			comparison.Mismatches = append(comparison.Mismatches, Mismatch{Key: key, Go: &got})
		} else if !got.equal(want) {
			comparison.Mismatches = append(comparison.Mismatches, Mismatch{Key: key, Go: &got, AT: &want})
		}
	}
	for _, key := range sortedKeys(after) {
		row := after[key]
		if _, exists := projected[key]; !exists {
			comparison.Mismatches = append(comparison.Mismatches, Mismatch{Key: key, AT: &row})
		}
		old, exists := before[key]
		if row.Active {
			comparison.ATChanges.Total++
		}
		switch {
		case !exists:
			comparison.ATChanges.Inserted++
		case old.Active && !row.Active:
			comparison.ATChanges.Deactivated++
		case !old.equal(row):
			comparison.ATChanges.Updated++
		}
	}
	result.Comparison = comparison
	return result
}
