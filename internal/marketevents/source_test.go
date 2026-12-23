package marketevents

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/mgh3326/fillwire/internal/eventscheduler"
	"github.com/mgh3326/fillwire/internal/krdisclosure"
	"github.com/mgh3326/fillwire/internal/kst"
)

type fakeDART struct {
	rows      []map[string]any
	times     map[string]string
	required  int
	other     int
	timesErr  error
	err       error
	detailErr error
}

func (f fakeDART) List(context.Context, time.Time) ([]map[string]any, error) { return f.rows, f.err }
func (f fakeDART) Times(context.Context, time.Time, []map[string]any) (map[string]string, int, int, error) {
	return f.times, f.required, f.other, f.timesErr
}
func (f fakeDART) Registry(context.Context) (krdisclosure.Registry, error) { return nil, nil }
func (f fakeDART) Capital(context.Context, string, map[string]any, *krdisclosure.Event, krdisclosure.Registry, map[string]string) ([]krdisclosure.CapitalValue, error) {
	return nil, f.detailErr
}

func TestDARTPartitionFixtureParity(t *testing.T) {
	today := time.Date(2026, 11, 24, 0, 0, 0, 0, kst.Zone)
	official := []map[string]any{{"rcept_no": "20261124000001", "rcept_dt": "20261124", "corp_code": "00123456", "stock_code": "005930", "corp_name": "테스트", "report_nm": "전환사채권발행결정"}}
	for _, tc := range []struct {
		name           string
		day            time.Time
		provider       fakeDART
		open, known    bool
		status, reason string
		count          int
	}{
		{"today open empty", today, fakeDART{}, true, true, "pending", "", 0},
		{"prior open empty", today.AddDate(0, 0, -1), fakeDART{}, true, true, "failed", "unparseable", 0},
		{"unknown session", today, fakeDART{}, false, false, "failed", "unparseable", 0},
		{"confirmed non-session", today, fakeDART{}, false, true, "succeeded", "", 0},
		{"all malformed", today, fakeDART{rows: []map[string]any{{"rcept_no": "20261124000001"}}}, true, true, "failed", "unparseable", 0},
		{"coverage missing", today, fakeDART{rows: official, required: 1}, true, true, "pending", "receipt_time_unavailable", 1},
		{"covered but untimed", today, fakeDART{rows: official, times: map[string]string{}}, true, true, "succeeded", "", 1},
		{"only other filings absent", today, fakeDART{rows: official, other: 1}, true, true, "succeeded", "", 1},
		{"read failed", today, fakeDART{rows: official, timesErr: errors.New("list unreadable")}, true, true, "pending", "receipt_time_unavailable", 1},
		{"detail failure", today, fakeDART{rows: official, detailErr: &krdisclosure.Failure{Code: "http_4xx", Credential: true}}, true, true, "failed", "http_4xx", 1},
		{"detail failure kept over coverage", today, fakeDART{rows: official, required: 1, detailErr: &krdisclosure.Failure{Code: "http_4xx", Credential: true}}, true, true, "failed", "http_4xx", 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			source := Source{Dart: tc.provider, Session: func(time.Time) (bool, bool) { return tc.open, tc.known }}
			p := source.collectDART(context.Background(), tc.day, today)
			if p.Status != tc.status || p.Error != tc.reason || p.EventCount() != tc.count {
				t.Fatalf("got %+v", p)
			}
			if p.EventCount() == 1 && (!p.Filings[0].PreserveDetail || p.Filings[0].Event.PublishedPrecision == nil) {
				t.Fatalf("expected date-only list row that preserves detail: %+v", p.Filings[0])
			}
		})
	}
}

// Found times are joined whenever the public list was read. A required
// filing absent from it makes the day pending, but never drops a found time;
// a failed read joins none.
func TestDARTReceiptTimesJoinedByCoverage(t *testing.T) {
	today := time.Date(2026, 11, 24, 0, 0, 0, 0, kst.Zone)
	official := []map[string]any{{"rcept_no": "20261124000001", "rcept_dt": "20261124", "corp_code": "00123456", "stock_code": "005930", "corp_name": "테스트", "report_nm": "사업보고서"}}
	timed := map[string]string{"20261124000001": "09:05"}
	for _, tc := range []struct {
		name     string
		provider fakeDART
		status   string
		reason   string
		joined   bool
	}{
		{"only other absent", fakeDART{rows: official, times: timed, other: 1}, "succeeded", "", true},
		{"required absent", fakeDART{rows: official, times: timed, required: 1}, "pending", "receipt_time_unavailable", true},
		{"read failed", fakeDART{rows: official, times: timed, timesErr: errors.New("list unreadable")}, "pending", "receipt_time_unavailable", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			source := Source{Dart: tc.provider, Session: func(time.Time) (bool, bool) { return true, true }}
			p := source.collectDART(context.Background(), today, today)
			if p.Status != tc.status || p.Error != tc.reason || len(p.Filings) != 1 {
				t.Fatalf("got %+v", p)
			}
			want := "20261124"
			if tc.joined {
				want = "2026-11-24 09:05:00"
			}
			if got := p.Filings[0].Event.RawPayload["rcept_dt"]; got != want {
				t.Fatalf("rcept_dt=%v want %s", got, want)
			}
		})
	}
}

type fakeStore struct {
	done  map[string]bool
	saved []Partition
}

func (s *fakeStore) Succeeded(context.Context, string, string) (map[string]bool, error) {
	return s.done, nil
}
func (s *fakeStore) Save(_ context.Context, _ string, p Partition, _ bool) error {
	s.saved = append(s.saved, p)
	return nil
}

// The scheduled Finnhub path skips succeeded days and writes every remaining
// day, including empty partitions, after a single provider range call.
func TestFinnhubScheduledPartitions(t *testing.T) {
	store := &fakeStore{done: map[string]bool{"2026-12-14": true, "2026-12-16": true}}
	calls := 0
	source := Source{Name: FinnhubEarnings, Writer: store, Earnings: func(_ context.Context, from, to string) ([]Earnings, error) {
		calls++
		if from != "2026-12-15" || to != "2027-02-19" {
			t.Fatalf("unexpected range %s..%s", from, to)
		}
		return []Earnings{{Date: "2026-12-16", Symbol: "SKIP"}, {Date: "2026-12-17", Symbol: "KEEP"}}, nil
	}}
	slot := time.Date(2026, 12, 21, 15, 41, 0, 0, kst.Zone)
	_, _, err := source.Poll(eventscheduler.WithScheduledSlot(context.Background(), slot), nil)
	if err != nil || calls != 1 || len(store.saved) != 66 || store.saved[0].EventCount() != 0 || store.saved[1].Date != "2026-12-17" || store.saved[1].EventCount() != 1 {
		t.Fatalf("calls=%d writes=%d error=%v", calls, len(store.saved), err)
	}
	source.Earnings = func(context.Context, string, string) ([]Earnings, error) { return nil, errors.New("quota") }
	store.saved = nil
	if _, _, err := source.Poll(eventscheduler.WithScheduledSlot(context.Background(), slot), nil); err == nil || len(store.saved) != 0 {
		t.Fatalf("quota mutated partitions: %d, err %v", len(store.saved), err)
	}
}

func TestDARTSlots(t *testing.T) {
	source := Source{Name: DART, Dart: fakeDART{}, Session: func(time.Time) (bool, bool) { return false, true }}
	day := time.Date(2026, 12, 21, 0, 0, 0, 0, kst.Zone)
	morning := source.NextPoll(day)
	evening := source.NextPoll(morning)
	next := source.NextPoll(evening)
	if morning.Hour() != 7 || evening.Hour() != 18 || evening.Minute() != 30 || next.Day() != 22 || next.Hour() != 7 {
		t.Fatalf("incorrect slots %s, %s, %s", morning, evening, next)
	}
	for _, tc := range []struct {
		slot  time.Time
		from  string
		count int
	}{{morning, "2026-12-20", 2}, {evening, "2026-12-21", 1}} {
		capture, err := source.Collect(context.Background(), tc.slot, false)
		if err != nil || capture.From != tc.from || capture.To != "2026-12-21" || len(capture.Partitions) != tc.count {
			t.Fatalf("capture=%+v err=%v", capture, err)
		}
	}
}

func TestCompareRequiresFullWindowAndReportsDifferences(t *testing.T) {
	source := Source{Name: DART, Dart: fakeDART{}, Session: func(time.Time) (bool, bool) { return false, true }}
	capture, err := source.Collect(context.Background(), time.Date(2026, 12, 21, 7, 0, 0, 0, kst.Zone), false)
	if err != nil {
		t.Fatal(err)
	}
	candidate, err := candidateSnapshot(capture)
	if err != nil {
		t.Fatal(err)
	}
	if report := compareSnapshots(capture, candidate, candidate); !report.Parity || report.Candidate[partitionsTable] != 2 {
		t.Fatalf("unexpected parity report: %+v", report)
	}
	reference := newSnapshot()
	reference[partitionsTable]["2026-12-20"] = map[string]any{"status": "succeeded", "event_count": 1}
	report := compareSnapshots(capture, reference, candidate)
	if report.Parity || len(report.Differences) != 2 || report.Differences[0].Fields[0] != "event_count" || report.Differences[1].Fields[0] != "missing_reference" {
		t.Fatalf("unexpected difference report: %+v", report)
	}
	capture.Partitions = capture.Partitions[:1]
	if _, err := candidateSnapshot(capture); err == nil {
		t.Fatal("accepted incomplete window")
	}
}
