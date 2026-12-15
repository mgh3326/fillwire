package usminute_test

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/mgh3326/fillwire/internal/marketminute"
	"github.com/mgh3326/fillwire/internal/ratebudget"
	"github.com/mgh3326/fillwire/internal/usminute"
)

// The receipts of testdata/generate_python_rows.py.
var (
	regularObserved = time.Date(2026, 11, 28, 1, 0, 30, 0, time.UTC)
	dayObserved     = time.Date(2026, 11, 30, 9, 0, 5, 0, time.UTC)
)

type fixedClock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *fixedClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fixedClock) set(at time.Time) {
	c.mu.Lock()
	c.now = at
	c.mu.Unlock()
}

func readFixture(t *testing.T, name string) []byte {
	t.Helper()
	data, err := os.ReadFile(filepath.Join("testdata", name))
	if err != nil {
		t.Fatal(err)
	}
	return data
}

// kisServer answers the overseas minute GET from the fixture of its EXCD.
func kisServer(t *testing.T) *httptest.Server {
	t.Helper()
	pages := map[string][]byte{
		"NAS": readFixture(t, "kis_nasd_regular.json"),
		"BAQ": readFixture(t, "kis_baq_day.json"),
	}
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		if request.Method != http.MethodGet || request.URL.Path != marketminute.OverseasPath || request.URL.Query().Get("SYMB") != "AAPL" {
			http.Error(writer, "unexpected request", http.StatusBadRequest)
			return
		}
		page, ok := pages[request.URL.Query().Get("EXCD")]
		if !ok {
			http.Error(writer, "unexpected exchange", http.StatusBadRequest)
			return
		}
		writer.Write(page)
	}))
	t.Cleanup(server.Close)
	return server
}

// fixturePoll runs the real client and poller over the fixtures: one regular
// poll at the regular receipt, then one at the day receipt, which re-reads
// the regular page (deduplicated by value fingerprint) and reads the day page.
func fixturePoll(t *testing.T, sink marketminute.Sink) {
	t.Helper()
	server := kisServer(t)
	clock := &fixedClock{now: regularObserved}
	calendar, err := marketminute.LoadCalendar(readFixture(t, "calendar.json"))
	if err != nil {
		t.Fatal(err)
	}
	overseas, _ := marketminute.Endpoint("NASD")
	limit := ratebudget.Limit{Rate: 1000, Burst: 100}
	limiter, err := ratebudget.New(ratebudget.Config{
		Providers: []ratebudget.Provider{{
			Name: "kis", AccountRef: "live", Limit: limit,
			Endpoints: []ratebudget.Endpoint{
				{Name: overseas, Limit: limit},
				{Name: marketminute.DayMarketEndpoint, Limit: limit, Isolated: true},
			},
		}},
		ResearchShare: 1,
		Clock:         clock,
		Jitter:        func(d time.Duration) time.Duration { return d },
	})
	if err != nil {
		t.Fatal(err)
	}
	client := &marketminute.Client{
		Token:     func(context.Context) (string, error) { return "fixture-token", nil },
		AppKey:    "fixture-app-key",
		AppSecret: "fixture-app-secret",
		Host:      server.URL,
		HTTP:      server.Client(),
		Now:       clock.Now,
	}
	poller, err := marketminute.NewPoller(marketminute.Config{
		Targets:     []marketminute.Target{{Market: "us", Symbol: "AAPL", Venue: "NASD"}},
		Reader:      client,
		Limiter:     limiter,
		Sink:        sink,
		Calendar:    calendar,
		Provider:    "kis",
		AccountRef:  "live",
		Clock:       clock.Now,
		USDayMarket: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, at := range []time.Time{regularObserved, dayObserved} {
		clock.set(at)
		if _, err := poller.Run(context.Background()); err != nil {
			t.Fatalf("poll at %s: %v", at, err)
		}
	}
}

// The writer's rows for the recorded KIS pages equal, column for column, the
// rows auto_trader's Python writes for the same pages (python_rows.jsonl):
// the early-close 13:00 bar is US_POST, a short "40000" time is 04:00, the
// clos/tvol/tamt fallback row is kept, and the KIS day bars are KIS_DAY,
// US_DAY only inside the window, on the 20:00 ET session date.
func TestFixturePagesMatchThePythonRows(t *testing.T) {
	var shadow bytes.Buffer
	sink, err := usminute.NewSink(usminute.Config{Mode: usminute.ModeShadow, Shadow: &shadow, Clock: func() time.Time { return regularObserved }})
	if err != nil {
		t.Fatal(err)
	}
	fixturePoll(t, sink)
	ours, err := usminute.ReadRows(&shadow)
	if err != nil {
		t.Fatal(err)
	}
	python, err := usminute.ReadRows(bytes.NewReader(readFixture(t, "python_rows.jsonl")))
	if err != nil {
		t.Fatal(err)
	}
	if len(ours) != len(python) {
		t.Fatalf("fillwire wrote %d rows, Python %d\n%s", len(ours), len(python), shadow.String())
	}
	report := usminute.Compare(ours, python, usminute.CompareOptions{})
	if !report.OK {
		t.Fatalf("compare not OK: %+v", report.Venues)
	}
	for _, venue := range report.Venues {
		if venue.OnlyFillwire != 0 || venue.OnlyPython != 0 || venue.Matched != venue.Fillwire {
			t.Fatalf("venue %s: %+v", venue.Venue, venue)
		}
		if venue.LatencyFillwire != venue.LatencyPython {
			t.Fatalf("venue %s latency differs: %+v vs %+v", venue.Venue, venue.LatencyFillwire, venue.LatencyPython)
		}
	}
	for index, row := range ours {
		if !usminute.IsFillwireBatch(row.BatchID) {
			t.Fatalf("row %d batch %q", index, row.BatchID)
		}
		want := python[index]
		if row.Key() != want.Key() || !row.RetrievedAt.Equal(want.RetrievedAt) {
			t.Fatalf("row %d = %+v, want %+v", index, row, want)
		}
	}
}

// Dry mode counts the same rows and writes nothing.
func TestFixtureDryCountsRows(t *testing.T) {
	sink, err := usminute.NewSink(usminute.Config{Mode: usminute.ModeDry})
	if err != nil {
		t.Fatal(err)
	}
	fixturePoll(t, sink)
	report := sink.Snapshot()
	if report.WouldWrite != 10 || report.Rows != 10 || report.ByVenue["NASD"] != 7 || report.ByVenue["KIS_DAY"] != 3 || report.Refused != 0 {
		t.Fatalf("report = %+v", report)
	}
}
