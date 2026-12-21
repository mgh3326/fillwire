package krtradingflags

import (
	"fmt"
	"sort"
	"time"
)

// Row is one public.kr_symbol_trading_flags row as it is written and as the
// dry-run prints it. RawCode is nil when the source value is empty (auto_trader
// stores “obs.raw_code or None“).
type Row struct {
	Symbol        string    `json:"symbol"`
	Category      string    `json:"category"`
	State         string    `json:"state"`
	RawCode       *string   `json:"raw_code"`
	ReasonCode    *string   `json:"reason_code"`
	EffectiveDate *string   `json:"effective_date"`
	Source        string    `json:"source"`
	ObservedAt    time.Time `json:"observed_at"`
}

// RowsFromObservations dedupes by (symbol, category) keeping the last reading
// in source order (auto_trader store._dedupe_last) and returns rows sorted by
// symbol, category for a deterministic dry-run output.
func RowsFromObservations(observations []Observation, observedAt time.Time) []Row {
	latest := make(map[[2]string]Row, len(observations))
	for _, obs := range observations {
		row := Row{
			Symbol:        obs.Symbol,
			Category:      obs.Category,
			State:         obs.State,
			ReasonCode:    obs.ReasonCode,
			EffectiveDate: obs.EffectiveDate,
			Source:        obs.Source,
			ObservedAt:    observedAt.UTC(),
		}
		if obs.RawCode != "" {
			raw := obs.RawCode
			row.RawCode = &raw
		}
		latest[[2]string{obs.Symbol, obs.Category}] = row
	}
	rows := make([]Row, 0, len(latest))
	for _, row := range latest {
		rows = append(rows, row)
	}
	sort.Slice(rows, func(i, j int) bool {
		if rows[i].Symbol != rows[j].Symbol {
			return rows[i].Symbol < rows[j].Symbol
		}
		return rows[i].Category < rows[j].Category
	})
	return rows
}

// ValidateRows refuses a row that violates the table's closed vocabulary or
// column shape before any database call.
func ValidateRows(rows []Row) error {
	for _, row := range rows {
		if !validSymbol(row.Symbol) {
			return contractError("invalid_row", fmt.Sprintf("symbol %q is not six upper-case alphanumerics", row.Symbol))
		}
		if !ValidCategory(row.Category) {
			return contractError("invalid_row", fmt.Sprintf("unknown category %q", row.Category))
		}
		if !ValidState(row.Category, row.State) {
			return contractError("invalid_row", fmt.Sprintf("state %q is not valid for %s", row.State, row.Category))
		}
		if !ValidSource(row.Source) {
			return contractError("invalid_row", fmt.Sprintf("unknown source %q", row.Source))
		}
		if row.RawCode != nil && len(*row.RawCode) > 20 {
			return contractError("invalid_row", "raw_code is longer than 20 characters")
		}
		if row.ReasonCode != nil && len(*row.ReasonCode) > 20 {
			return contractError("invalid_row", "reason_code is longer than 20 characters")
		}
		if row.EffectiveDate != nil {
			if _, err := time.Parse("2006-01-02", *row.EffectiveDate); err != nil {
				return contractError("invalid_row", fmt.Sprintf("effective_date %q is not YYYY-MM-DD", *row.EffectiveDate))
			}
		}
		if row.ObservedAt.IsZero() {
			return contractError("invalid_row", "observed_at is missing")
		}
	}
	return nil
}
