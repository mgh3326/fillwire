package investorflow

import (
	"context"
	"encoding/json"
	"errors"
	"sort"
	"time"

	"github.com/mgh3326/fillwire/internal/eventscheduler"
	"github.com/mgh3326/fillwire/internal/kst"
)

const SnapshotDays = 5
const RecoveryWindow = 6 * time.Hour
const SymbolBatchSize = 100

func CheckpointName(write bool) string {
	if write {
		return SourceName + "_write"
	}
	return SourceName + "_dry_run"
}

// Store reads the active KR symbol universe and persists the successful rows.
type Store interface {
	ActiveSymbols(context.Context) ([]string, error)
	WriteRows(context.Context, []Row) error
}

// Source polls once per weekday at 18:10 KST. Write must be set explicitly.
type Source struct {
	Store   Store
	Fetcher Fetcher
	Write   bool
}

func (*Source) RecoveryWindow() time.Duration { return RecoveryWindow }
func (*Source) NextPoll(after time.Time) time.Time {
	local := after.In(kst.Zone)
	for offset := 0; offset < 10; offset++ {
		day := time.Date(local.Year(), local.Month(), local.Day()+offset, 0, 0, 0, 0, kst.Zone)
		if day.Weekday() == time.Saturday || day.Weekday() == time.Sunday {
			continue
		}
		slot := time.Date(day.Year(), day.Month(), day.Day(), 18, 10, 0, 0, kst.Zone)
		if slot.After(after) {
			return slot
		}
	}
	return after.Add(24 * time.Hour)
}

type Summary struct {
	Slot     time.Time `json:"slot"`
	Symbols  int       `json:"symbols"`
	Rows     int       `json:"rows"`
	Missing  []string  `json:"missing_symbols,omitempty"`
	Warnings []string  `json:"warnings,omitempty"`
	Written  bool      `json:"written"`
}

func (s *Source) Poll(ctx context.Context, _ json.RawMessage) (json.RawMessage, any, error) {
	slot, ok := eventscheduler.ScheduledSlot(ctx)
	if !ok {
		return nil, nil, errors.New("investorflow: scheduled slot missing")
	}
	if s.Store == nil || s.Fetcher == nil {
		return nil, nil, errors.New("investorflow: source unavailable")
	}
	symbols, err := s.Store.ActiveSymbols(ctx)
	if err != nil {
		return nil, nil, errors.New("investorflow: universe read failed")
	}
	sort.Strings(symbols)
	rows, warnings := BuildBatches(ctx, symbols, s.Fetcher, SnapshotDays, time.Now().UTC(), 4, SymbolBatchSize)
	missing := missingSymbols(symbols, rows)
	summary := Summary{Slot: slot.UTC(), Symbols: len(symbols), Rows: len(rows), Missing: missing, Warnings: warnings, Written: false}
	if len(rows) == 0 {
		return nil, summary, errors.New("investorflow: no snapshot rows built")
	}
	if s.Write {
		if err := s.Store.WriteRows(ctx, rows); err != nil {
			return nil, summary, errors.New("investorflow: snapshot write failed")
		}
		summary.Written = true
	}
	return nil, summary, nil
}

func missingSymbols(symbols []string, rows []Row) []string {
	got := map[string]bool{}
	for _, row := range rows {
		got[row.Symbol] = true
	}
	var missing []string
	for _, symbol := range symbols {
		if !got[normalize(symbol)] {
			missing = append(missing, normalize(symbol))
		}
	}
	sort.Strings(missing)
	return missing
}
