package marketevents

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/mgh3326/fillwire/internal/eventscheduler"
)

const benzingaPremarket = "earnings,analyst_rating,guidance,dividend,economic,conference,split,merger_acquisition,offering,fda,ipo,option_activity,insider_trade,congress_trade,analyst_insight"
const benzingaIntraday = "earnings,analyst_rating,wiim,conference,split,merger_acquisition,offering,fda,ipo,option_activity,insider_trade,congress_trade,analyst_insight"

type BenzingaStore interface {
	BenzingaSucceeded(context.Context, string, string, string) (map[string]bool, error)
	Save(context.Context, string, Partition, bool) error
}

type BenzingaSource struct {
	Fetch     func(context.Context, string, time.Time, time.Time, string) ([]map[string]any, error)
	Clock     func() time.Time
	Writer    BenzingaStore
	Reference BenzingaStore
}

func (*BenzingaSource) NextPoll(after time.Time) time.Time {
	et := after.In(benzingaET)
	day := time.Date(et.Year(), et.Month(), et.Day(), 0, 0, 0, 0, benzingaET)
	for ; ; day = day.AddDate(0, 0, 1) {
		if day.Weekday() == time.Saturday || day.Weekday() == time.Sunday {
			continue
		}
		if slot := day.Add(7*time.Hour + 30*time.Minute); slot.After(after) {
			return slot
		}
		for minute := 9 * 60; minute <= 16*60+30; minute += 30 {
			if slot := day.Add(time.Duration(minute) * time.Minute); slot.After(after) {
				return slot
			}
		}
	}
}

func (*BenzingaSource) RecoveryWindow() time.Duration { return 15 * time.Minute }

type BenzingaCapture struct {
	Slot       time.Time   `json:"slot"`
	From       string      `json:"from"`
	To         string      `json:"to"`
	Partitions []Partition `json:"partitions"`
}

type BenzingaOptions struct {
	Force      bool
	Categories string
	Symbols    string
}

func (s *BenzingaSource) Poll(ctx context.Context, _ json.RawMessage) (json.RawMessage, any, error) {
	slot, ok := eventscheduler.ScheduledSlot(ctx)
	if !ok {
		return nil, nil, errors.New("missing Benzinga slot")
	}
	capture, err := s.Collect(ctx, slot, BenzingaOptions{Force: true})
	summary := map[string]int{"succeeded": 0, "pending": 0, "failed": 0, "events": 0}
	for _, p := range capture.Partitions {
		summary[p.Status]++
		summary["events"] += p.EventCount()
	}
	return nil, summary, err
}

func (s *BenzingaSource) Collect(ctx context.Context, slot time.Time, options BenzingaOptions) (BenzingaCapture, error) {
	if !s.NextPoll(slot.Add(-time.Nanosecond)).Equal(slot) {
		return BenzingaCapture{}, errors.New("invalid Benzinga scheduled slot")
	}
	slot = slot.In(benzingaET)
	day := time.Date(slot.Year(), slot.Month(), slot.Day(), 0, 0, 0, 0, benzingaET)
	from, to := day, day
	categories := benzingaIntraday
	if slot.Hour() == 7 {
		from, to = day.AddDate(0, 0, -3), day.AddDate(0, 0, 7)
		categories = benzingaPremarket
	}
	if options.Categories != "" {
		categories = options.Categories
	}
	selected := strings.Split(categories, ",")
	for i, category := range selected {
		category = strings.TrimSpace(category)
		if _, ok := benzingaEndpoints[category]; !ok {
			return BenzingaCapture{}, errors.New("invalid Benzinga category")
		}
		selected[i] = category
	}
	var symbols []string
	for _, token := range strings.Split(options.Symbols, ",") {
		if symbol := strings.ToUpper(strings.TrimSpace(token)); symbol != "" {
			symbols = append(symbols, symbol)
		}
	}
	capture := BenzingaCapture{Slot: slot, From: from.Format(time.DateOnly), To: to.Format(time.DateOnly), Partitions: []Partition{}}
	var runErr error
	for _, category := range selected {
		if ctx.Err() != nil {
			return capture, ctx.Err()
		}
		partitions, err := s.collectCategory(ctx, category, from, to, strings.Join(symbols, ","), options.Force)
		capture.Partitions = append(capture.Partitions, partitions...)
		if err != nil {
			runErr = errors.Join(runErr, fmt.Errorf("Benzinga %s: %w", category, err))
		}
	}
	return capture, runErr
}

func (s *BenzingaSource) collectCategory(ctx context.Context, category string, from, to time.Time, symbols string, force bool) ([]Partition, error) {
	endpoint := benzingaEndpoints[category]
	from = from.AddDate(0, 0, -endpoint.lookback)
	reference := s.Reference
	if s.Writer != nil {
		reference = s.Writer
	}
	var done map[string]bool
	if reference != nil && !force {
		var err error
		done, err = reference.BenzingaSucceeded(ctx, category, from.Format(time.DateOnly), to.Format(time.DateOnly))
		if err != nil {
			return nil, err
		}
	}
	var days []time.Time
	buckets := map[string][]BenzingaEvent{}
	for day := from; !day.After(to); day = day.AddDate(0, 0, 1) {
		date := day.Format(time.DateOnly)
		if !done[date] {
			days = append(days, day)
			buckets[date] = nil
		}
	}
	if len(days) == 0 {
		return nil, nil
	}
	status := "succeeded"
	if symbols != "" || endpoint.requiresSymbols {
		status = "pending"
	}
	missingSymbols := endpoint.requiresSymbols && symbols == ""
	var fetchErr error
	if !missingSymbols {
		var rows []map[string]any
		rows, fetchErr = s.Fetch(ctx, category, days[0], days[len(days)-1], symbols)
		if fetchErr != nil {
			status = "failed"
		} else {
			now := time.Now
			if s.Clock != nil {
				now = s.Clock
			}
			observed := now()
			for _, row := range rows {
				if e := normalizeBenzinga(category, row, observed); e != nil {
					if bucket, ok := buckets[e.Date]; ok {
						buckets[e.Date] = append(bucket, *e)
					}
				}
			}
		}
	}
	var runErr error
	if fetchErr != nil {
		runErr = errors.New("Benzinga fetch failed: " + safeBenzingaFailure(fetchErr))
	}
	var partitions []Partition
	for _, day := range days {
		if ctx.Err() != nil {
			return partitions, ctx.Err()
		}
		date := day.Format(time.DateOnly)
		p := Partition{Date: date, Category: category, Status: status, Started: !missingSymbols && fetchErr == nil, BenzingaEvents: buckets[date]}
		if fetchErr != nil {
			p.Error = safeBenzingaFailure(fetchErr)
		}
		if s.Writer != nil {
			if err := s.Writer.Save(ctx, Benzinga, p, !force); err != nil {
				runErr = errors.Join(runErr, err)
				p.Status, p.Error, p.BenzingaEvents = "failed", "bad_response", nil
			}
		}
		partitions = append(partitions, p)
	}
	return partitions, runErr
}

func safeBenzingaFailure(err error) string {
	// Production errors carry only fixed text and numeric HTTP status. Keep
	// the persisted failure vocabulary closed even when a fetcher is injected.
	switch err.Error() {
	case "Benzinga page cap reached":
		return "pagination_cap"
	case "Benzinga request failed":
		return "transport"
	}
	if strings.HasPrefix(err.Error(), "Benzinga HTTP 4") {
		return "http_4xx"
	}
	if strings.HasPrefix(err.Error(), "Benzinga HTTP 5") {
		return "http_5xx"
	}
	return "bad_response"
}
