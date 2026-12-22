package krcandles

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/mgh3326/fillwire/internal/marketminute"
	"github.com/mgh3326/fillwire/internal/ratebudget"
)

func TestAuctionWindowAtTable(t *testing.T) {
	cal := calendar(t)
	cases := []struct {
		observed string
		want     AuctionWindow
		ok       bool
	}{
		{"2026-12-22 09:05:00", AuctionWindow{From: 8*60 + 59, To: 9 * 60}, true},
		{"2026-12-22 15:35:00", AuctionWindow{From: 15*60 + 19, To: 15*60 + 30}, true},
		{"2026-12-22 15:59:00", AuctionWindow{From: 15*60 + 19, To: 15*60 + 30}, true},
		{"2026-12-22 16:00:00", AuctionWindow{}, false},
		{"2026-12-22 16:04:00", AuctionWindow{}, false},
		{"2026-12-22 16:05:00", AuctionWindow{From: 15*60 + 30, To: 15*60 + 30}, true},
		{"2026-12-22 16:34:00", AuctionWindow{From: 15*60 + 30, To: 15*60 + 30}, true},
		{"2026-12-22 16:35:00", AuctionWindow{}, false},
	}
	for _, tc := range cases {
		got, ok := AuctionWindowAt(kstAt(t, tc.observed), cal)
		if ok != tc.ok || got != tc.want {
			t.Errorf("AuctionWindowAt(%s) = %+v, %v; want %+v, %v", tc.observed, got, ok, tc.want, tc.ok)
		}
	}
	if _, ok := AuctionWindowAt(kstAt(t, "2026-12-25 16:05:00"), cal); ok {
		t.Error("the closing window must not apply on a KRX holiday")
	}
}

// kisMinuteRow is one KIS minute-chart row in the fixture's JSON shape.
func kisMinuteRow(hhmmss, volume, value string) string {
	return fmt.Sprintf(`{"stck_bsop_date":"20261222","stck_cntg_hour":%q,"stck_oprc":"100","stck_hgpr":"110","stck_lwpr":"99","stck_prpr":"105","cntg_vol":%q,"acml_tr_pbmn":%q}`, hhmmss, volume, value)
}

// TestClosingReadRevisesThroughThePollCycle drives the real poller, the
// PollerSink, the PGWriter and the KIS client against a fake KIS server. The
// table is the in-memory fake of the PostgreSQL statements; the real
// database path is in pg_ci_test.go.
func TestClosingReadRevisesThroughThePollCycle(t *testing.T) {
	ctx := context.Background()
	cal := calendar(t)
	db := newFakeTable()
	now := kstAt(t, "2026-12-22 15:32:00")
	clock := func() time.Time { return now }
	writer, err := NewPGWriter(db, cal, clock)
	if err != nil {
		t.Fatal(err)
	}
	sink := NewPollerSinkWithCalendar(writer, cal)

	var mu sync.Mutex
	closingQueries := []string{}
	// The closing page is 15:19, 15:30 and 15:31 KST. A live page at 16:05 has
	// no 15:30 bar, as in the real KIS page of the 30 minutes before the request.
	closingRows := strings.Join([]string{
		kisMinuteRow("151900", "4", "400"),
		kisMinuteRow("153000", "1131328", "2000"),
		kisMinuteRow("153100", "6", "600"),
	}, ",")
	kis := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		query := r.URL.Query()
		mu.Lock()
		defer mu.Unlock()
		switch query.Get("FID_INPUT_HOUR_1") {
		case "153000":
			closingQueries = append(closingQueries, query.Get("FID_INPUT_DATE_1")+" "+query.Get("FID_INPUT_HOUR_1"))
			fmt.Fprintf(w, `{"rt_cd":"0","output2":[%s]}`, closingRows)
		case "153200", "154100":
			// The 15:30 bar is empty on both regular reads.
			fmt.Fprint(w, `{"rt_cd":"0","output2":[`+kisMinuteRow("153000", "0", "2000")+`]}`)
		default:
			fmt.Fprint(w, `{"rt_cd":"0","output2":[]}`)
		}
	}))
	defer kis.Close()

	reader := &marketminute.Client{
		Host: kis.URL, AppKey: "fixture", AppSecret: "fixture",
		Token: func(context.Context) (string, error) { return "fixture", nil },
		Now:   func() time.Time { return now },
	}
	endpoint, err := marketminute.Endpoint(VenueKRX)
	if err != nil {
		t.Fatal(err)
	}
	limit := ratebudget.Limit{Rate: 100, Burst: 10}
	limiter, err := ratebudget.New(ratebudget.Config{ResearchShare: 1, Providers: []ratebudget.Provider{
		{Name: "kis", AccountRef: "test", Limit: limit, Endpoints: []ratebudget.Endpoint{{Name: endpoint, Limit: limit}}},
	}})
	if err != nil {
		t.Fatal(err)
	}
	target := marketminute.Target{Market: "kr", Symbol: "005930", Venue: VenueKRX}
	poller, err := marketminute.NewPoller(marketminute.Config{
		Targets: []marketminute.Target{target}, Reader: reader, Reads: sink, Calendar: cal,
		Limiter: limiter, Provider: "kis", AccountRef: "test", Clock: clock,
	})
	if err != nil {
		t.Fatal(err)
	}

	sink.StartBatch(now)
	if _, err := poller.Run(ctx); err != nil {
		t.Fatal(err)
	}
	rowKey := key(kstAt(t, "2026-12-22 15:30:00"), target.Symbol, target.Venue)
	if _, exists := db.rows[rowKey]; exists {
		t.Fatal("15:32 read stored the held empty bar")
	}
	now = kstAt(t, "2026-12-22 15:41:00")
	sink.StartBatch(now)
	if _, err := poller.Run(ctx); err != nil {
		t.Fatal(err)
	}
	first := db.rows[rowKey]
	if first.args == nil || first.args[10] != "0" || !first.retrieved.Equal(now) {
		t.Fatalf("15:41 live read must store the 15:30 bar with volume 0 and its receipt: %+v", first)
	}

	now = kstAt(t, "2026-12-22 16:05:00")
	sink.StartBatch(now)
	if _, err := poller.Run(ctx); err != nil {
		t.Fatal(err)
	}
	if got := sink.Result().RevisionsInserted; got != 1 {
		t.Fatalf("16:05 revisions inserted = %d, want 1", got)
	}
	mu.Lock()
	if len(closingQueries) != 1 || closingQueries[0] != "20261222 153000" {
		t.Fatalf("closing requests = %v, want one page ending 15:30:00 on 2026-12-22", closingQueries)
	}
	mu.Unlock()
	revised := db.revisions[rowKey]
	if len(revised) == 0 || revised[6] != "105" || revised[7] != "1131328" {
		t.Fatalf("revision = %v, want close 105 and volume 1131328", revised)
	}
	if len(db.revisions) != 1 {
		t.Fatalf("revisions written = %d, want only the 15:30 bar (the 15:19 and 15:31 bars of the page are not revised)", len(db.revisions))
	}
	stored := db.rows[rowKey]
	if !stored.retrieved.Equal(first.retrieved) || stored.batch != first.batch || stored.args[10] != "0" {
		t.Fatalf("the first receipt changed: before %+v after %+v", first, stored)
	}

	now = kstAt(t, "2026-12-22 16:06:00")
	sink.StartBatch(now)
	if _, err := poller.Run(ctx); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	if len(closingQueries) != 1 {
		t.Fatalf("closing requests after the revision = %d, want still 1", len(closingQueries))
	}
	mu.Unlock()
	if len(db.revisions) != 1 {
		t.Fatalf("a later cycle added a revision: %d", len(db.revisions))
	}
}
