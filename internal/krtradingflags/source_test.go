package krtradingflags

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/mgh3326/fillwire/internal/kst"
)

func kstTime(year int, month time.Month, day, hour, minute int) time.Time {
	return time.Date(year, month, day, hour, minute, 0, 0, kst.Zone)
}

func fixedClock(at time.Time) func() time.Time {
	return func() time.Time { return at }
}

func TestKISMasterSourceSkipsOutsideWindowWithoutFetching(t *testing.T) {
	cases := []struct {
		name string
		at   time.Time
		want string
	}{
		{"saturday", kstTime(2026, 12, 19, 7, 30), "non_trading_day"},
		{"sunday", kstTime(2026, 12, 20, 7, 30), "non_trading_day"},
		{"before 07:00", kstTime(2026, 12, 21, 6, 59), "before_window"},
		{"after 07:59", kstTime(2026, 12, 21, 8, 0), "after_window"},
		{"after the Naver window", kstTime(2026, 12, 21, 16, 30), "after_window"},
	}
	for _, tc := range cases {
		fetcher := fixtureFetcher(t)
		writer := newFakeWriter()
		source := NewKISMasterSource(fetcher, writer, fixedClock(tc.at), nil)
		previous := json.RawMessage(`{"last_success_date":"2026-12-18"}`)
		cursor, summary, err := source.Poll(context.Background(), previous)
		if err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		if string(cursor) != string(previous) {
			t.Fatalf("%s: cursor changed %s", tc.name, cursor)
		}
		skip, ok := summary.(SkipSummary)
		if !ok || skip.Skipped != tc.want || skip.Source != SourceKISMaster || skip.SkipReason() != tc.want {
			t.Fatalf("%s: summary %+v", tc.name, summary)
		}
		if len(fetcher.zipCalls) != 0 || writer.calls != 0 {
			t.Fatalf("%s: fetched %v writer %d", tc.name, fetcher.zipCalls, writer.calls)
		}
	}
}

func TestKISMasterSourceRunsOncePerKSTDateInsideThe0700Hour(t *testing.T) {
	fetcher := fixtureFetcher(t)
	writer := newFakeWriter()
	at := kstTime(2026, 12, 21, 7, 0)
	source := NewKISMasterSource(fetcher, writer, fixedClock(at), nil)
	cursor, summary, err := source.Poll(context.Background(), json.RawMessage(`{}`))
	if err != nil {
		t.Fatal(err)
	}
	if writer.calls != 1 || len(fetcher.zipCalls) != 2 {
		t.Fatalf("writer=%d fetches=%v", writer.calls, fetcher.zipCalls)
	}
	result, ok := summary.(Summary)
	if !ok || result.Source != SourceKISMaster || result.Write == nil || result.Write.Written != 20 {
		t.Fatalf("summary %+v", summary)
	}
	var decoded sourceCursor
	if err := json.Unmarshal(cursor, &decoded); err != nil {
		t.Fatal(err)
	}
	if decoded.LastSuccessDate != "2026-12-21" || decoded.LastSuccessAt != at.UTC().Format(time.RFC3339) {
		t.Fatalf("cursor %+v", decoded)
	}

	later := NewKISMasterSource(fetcher, writer, fixedClock(kstTime(2026, 12, 21, 7, 10)), nil)
	next, summary, err := later.Poll(context.Background(), cursor)
	if err != nil {
		t.Fatal(err)
	}
	if string(next) != string(cursor) {
		t.Fatalf("cursor changed %s", next)
	}
	skip, ok := summary.(SkipSummary)
	if !ok || skip.Skipped != "already_ran_today" {
		t.Fatalf("summary %+v", summary)
	}
	if writer.calls != 1 || len(fetcher.zipCalls) != 2 {
		t.Fatalf("second poll fetched %v writer %d", fetcher.zipCalls, writer.calls)
	}
}

func TestKISMasterSourceDoesNotCatchUpAfterTheWindow(t *testing.T) {
	// A missed 07:00 baseline must not run at 10:30: a later observed_at would
	// let the morning baseline replace the same day's Naver overlay.
	fetcher := fixtureFetcher(t)
	writer := newFakeWriter()
	source := NewKISMasterSource(fetcher, writer, fixedClock(kstTime(2026, 12, 21, 10, 30)), nil)
	cursor, summary, err := source.Poll(context.Background(), json.RawMessage(`{"last_success_date":"2026-12-18"}`))
	if err != nil {
		t.Fatal(err)
	}
	skip, ok := summary.(SkipSummary)
	if !ok || skip.Skipped != "after_window" {
		t.Fatalf("summary %+v", summary)
	}
	if len(cursor) == 0 || writer.calls != 0 || len(fetcher.zipCalls) != 0 {
		t.Fatalf("cursor=%s writer=%d fetches=%v", cursor, writer.calls, fetcher.zipCalls)
	}
}

func TestKISMasterSourceRetriesAfterFailure(t *testing.T) {
	fetcher := fixtureFetcher(t)
	fetcher.zipErr = map[string]error{KOSPIZipName: httpError("timeout", "KIS master request timed out")}
	writer := newFakeWriter()
	source := NewKISMasterSource(fetcher, writer, fixedClock(kstTime(2026, 12, 21, 7, 0)), nil)
	cursor, _, err := source.Poll(context.Background(), json.RawMessage(`{}`))
	if err == nil || cursor != nil {
		t.Fatalf("cursor=%s err=%v", cursor, err)
	}
	if writer.calls != 0 {
		t.Fatalf("writer called %d times", writer.calls)
	}

	healthy := fixtureFetcher(t)
	retry := NewKISMasterSource(healthy, writer, fixedClock(kstTime(2026, 12, 21, 7, 10)), nil)
	next, summary, err := retry.Poll(context.Background(), json.RawMessage(`{}`))
	if err != nil {
		t.Fatal(err)
	}
	if writer.calls != 1 || len(next) == 0 {
		t.Fatalf("retry summary %+v cursor %s", summary, next)
	}
}

func TestNaverIntradaySourceWindow(t *testing.T) {
	cases := []struct {
		name     string
		at       time.Time
		wantRun  bool
		wantSkip string
	}{
		{"saturday", kstTime(2026, 12, 19, 10, 0), false, "non_trading_day"},
		{"before 09:00", kstTime(2026, 12, 21, 8, 59), false, "outside_window"},
		{"09:00", kstTime(2026, 12, 21, 9, 0), true, ""},
		{"15:59", kstTime(2026, 12, 21, 15, 59), true, ""},
		{"16:00", kstTime(2026, 12, 21, 16, 0), false, "outside_window"},
	}
	for _, tc := range cases {
		fetcher := fixtureFetcher(t)
		writer := newFakeWriter()
		source := NewNaverIntradaySource(fetcher, writer, 0, fixedClock(tc.at), nil)
		previous := json.RawMessage(`{"last_success_at":"2026-12-21T00:00:00Z"}`)
		cursor, summary, err := source.Poll(context.Background(), previous)
		if err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		if !tc.wantRun {
			skip, ok := summary.(SkipSummary)
			if !ok || skip.Skipped != tc.wantSkip || skip.Source != SourceNaverIntraday {
				t.Fatalf("%s: summary %+v", tc.name, summary)
			}
			if string(cursor) != string(previous) || len(fetcher.naverCalls) != 0 || writer.calls != 0 {
				t.Fatalf("%s: cursor=%s fetches=%v writer=%d", tc.name, cursor, fetcher.naverCalls, writer.calls)
			}
			continue
		}
		result, ok := summary.(Summary)
		if !ok || result.Source != SourceNaverIntraday || result.Write == nil || result.Write.Written != 15 {
			t.Fatalf("%s: summary %+v", tc.name, summary)
		}
		if len(fetcher.naverCalls) != 1 || fetcher.naverCalls[0] != DefaultNaverPageSize || writer.calls != 1 {
			t.Fatalf("%s: fetches=%v writer=%d", tc.name, fetcher.naverCalls, writer.calls)
		}
		var decoded sourceCursor
		if err := json.Unmarshal(cursor, &decoded); err != nil {
			t.Fatal(err)
		}
		if decoded.LastSuccessAt != tc.at.UTC().Format(time.RFC3339) {
			t.Fatalf("%s: cursor %+v", tc.name, decoded)
		}
	}
}

func TestNaverIntradaySourceUsesConfiguredPageSize(t *testing.T) {
	fetcher := fixtureFetcher(t)
	writer := newFakeWriter()
	source := NewNaverIntradaySource(fetcher, writer, 123, fixedClock(kstTime(2026, 12, 21, 10, 0)), nil)
	if _, _, err := source.Poll(context.Background(), nil); err != nil {
		t.Fatal(err)
	}
	if len(fetcher.naverCalls) != 1 || fetcher.naverCalls[0] != 123 {
		t.Fatalf("page size calls %v", fetcher.naverCalls)
	}
}

func TestSourceRefusesInvalidCursor(t *testing.T) {
	source := NewNaverIntradaySource(fixtureFetcher(t), newFakeWriter(), 0, fixedClock(kstTime(2026, 12, 21, 10, 0)), nil)
	_, _, err := source.Poll(context.Background(), json.RawMessage(`[]`))
	var flagErr *Error
	if !errors.As(err, &flagErr) || flagErr.Reason != "bad_cursor" {
		t.Fatalf("error %v", err)
	}
}
