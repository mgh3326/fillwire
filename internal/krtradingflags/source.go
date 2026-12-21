package krtradingflags

import (
	"context"
	"encoding/json"
	"log/slog"
	"time"

	"github.com/mgh3326/fillwire/internal/kst"
)

// Event-scheduler source names. Both are default-off in the configuration.
const (
	SourceNameKISMaster     = "kr_trading_flags_kis_master"
	SourceNameNaverIntraday = "kr_trading_flags_naver_intraday"
)

// Schedule windows in KST (auto_trader deploy/dagu/at-kr-trading-flags):
//
//	kis-master      weekdays 07:00-07:59 KST daily baseline
//	naver-intraday  weekdays 09:00-15:59 KST every 10 minutes
//
// The baseline window ends before the Naver window starts: a baseline retry
// at 07:xx is still older than every intraday observation, so the write guard
// never lets a morning baseline replace a same-day intraday state.
const (
	kisMasterRunHour   = 7
	naverWindowStart   = 9
	naverWindowEndHour = 16 // exclusive
)

// SkipSummary is the summary of a poll that made no provider request. It
// implements eventscheduler.Skip (SkipReason), so the scheduler records the
// attempt and summary without advancing last_success_at or clearing the last
// error and failure count.
type SkipSummary struct {
	Source    string `json:"source"`
	Skipped   string `json:"skipped"`
	LocalTime string `json:"local_time"`
}

// SkipReason is the schedule skip reason (eventscheduler.Skip).
func (s SkipSummary) SkipReason() string { return s.Skipped }

var _ interface{ SkipReason() string } = SkipSummary{}

type sourceCursor struct {
	LastSuccessDate string `json:"last_success_date,omitempty"`
	LastSuccessAt   string `json:"last_success_at,omitempty"`
}

// Source is one KR trading flags event-scheduler source (kis_master or
// naver_intraday). It implements eventscheduler.Source.
type Source struct {
	name     string
	kind     string
	fetcher  Fetcher
	writer   Writer
	pageSize int
	clock    func() time.Time
	logger   *slog.Logger
}

// NewKISMasterSource builds the daily KIS master baseline source. The
// interval is the poll cadence; Poll acts once per weekday inside the 07:00
// KST hour (see Poll).
func NewKISMasterSource(fetcher Fetcher, writer Writer, clock func() time.Time, logger *slog.Logger) *Source {
	return newSource(SourceNameKISMaster, SourceKISMaster, fetcher, writer, 0, clock, logger)
}

// NewNaverIntradaySource builds the Naver status-list overlay source.
func NewNaverIntradaySource(fetcher Fetcher, writer Writer, pageSize int, clock func() time.Time, logger *slog.Logger) *Source {
	if pageSize == 0 {
		pageSize = DefaultNaverPageSize
	}
	return newSource(SourceNameNaverIntraday, SourceNaverIntraday, fetcher, writer, pageSize, clock, logger)
}

func newSource(name, kind string, fetcher Fetcher, writer Writer, pageSize int, clock func() time.Time, logger *slog.Logger) *Source {
	if clock == nil {
		clock = time.Now
	}
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}
	return &Source{name: name, kind: kind, fetcher: fetcher, writer: writer, pageSize: pageSize, clock: clock, logger: logger}
}

// Name returns the checkpoint source name.
func (s *Source) Name() string { return s.name }

func isWeekday(local time.Time) bool {
	return local.Weekday() != time.Saturday && local.Weekday() != time.Sunday
}

func decodeCursor(previous json.RawMessage) (sourceCursor, error) {
	var cursor sourceCursor
	if len(previous) == 0 || string(previous) == "null" {
		return cursor, nil
	}
	if err := json.Unmarshal(previous, &cursor); err != nil {
		return sourceCursor{}, contractError("bad_cursor", "checkpoint cursor is invalid")
	}
	return cursor, nil
}

func skipSummary(source, reason string, local time.Time) SkipSummary {
	return SkipSummary{Source: source, Skipped: reason, LocalTime: local.Format(time.RFC3339)}
}

// Poll runs one scheduled cycle.
//
// kis-master: on a weekday inside 07:00-07:59 KST, once per KST date. The
// receipt timestamp is taken at the start of the poll, before the download, so
// a slow download keeps its morning ordering. A poll before 07:00 skips
// (before_window). Inside the hour a failed run leaves the cursor's date
// untouched, so the next poll (the config clamps the cadence to at most five
// minutes) retries; after success the same date skips (already_ran_today).
// After 07:59 no provider request is made: a completed day skips (after_window)
// and a missed day reports a baseline_missed failure so the gap stays visible.
// A catch-up can therefore never stamp a morning baseline with an afternoon
// observed_at over the same day's Naver overlay.
//
// naver-intraday: on a weekday inside 09:00-15:59 KST only; outside the window
// no provider request is made.
func (s *Source) Poll(ctx context.Context, previous json.RawMessage) (json.RawMessage, any, error) {
	cursor, err := decodeCursor(previous)
	if err != nil {
		return nil, nil, err
	}
	now := s.clock().UTC()
	local := now.In(kst.Zone)

	switch s.kind {
	case SourceKISMaster:
		if !isWeekday(local) {
			return previous, skipSummary(SourceKISMaster, "non_trading_day", local), nil
		}
		if local.Hour() < kisMasterRunHour {
			return previous, skipSummary(SourceKISMaster, "before_window", local), nil
		}
		if local.Hour() > kisMasterRunHour {
			if cursor.LastSuccessDate == local.Format("2006-01-02") {
				return previous, skipSummary(SourceKISMaster, "after_window", local), nil
			}
			return nil, nil, guardError("baseline_missed", "KIS master baseline was not completed in the 07:00 KST window")
		}
		if cursor.LastSuccessDate == local.Format("2006-01-02") {
			return previous, skipSummary(SourceKISMaster, "already_ran_today", local), nil
		}
		summary, err := SyncKISMaster(ctx, s.fetcher, s.writer, now, false)
		if err != nil {
			return nil, nil, err
		}
		cursor.LastSuccessDate = local.Format("2006-01-02")
		cursor.LastSuccessAt = now.Format(time.RFC3339)
		encoded, err := json.Marshal(cursor)
		if err != nil {
			return nil, nil, storeError("encode cursor failed")
		}
		return encoded, summary, nil

	case SourceNaverIntraday:
		if !isWeekday(local) {
			return previous, skipSummary(SourceNaverIntraday, "non_trading_day", local), nil
		}
		if local.Hour() < naverWindowStart || local.Hour() >= naverWindowEndHour {
			return previous, skipSummary(SourceNaverIntraday, "outside_window", local), nil
		}
		summary, err := SyncNaverIntraday(ctx, s.fetcher, s.writer, now, s.pageSize, false)
		if err != nil {
			return nil, nil, err
		}
		cursor.LastSuccessAt = now.Format(time.RFC3339)
		encoded, err := json.Marshal(cursor)
		if err != nil {
			return nil, nil, storeError("encode cursor failed")
		}
		return encoded, summary, nil
	}
	return nil, nil, contractError("not_configured", "unknown KR trading flags source kind")
}
