package naverdisclosures

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/mgh3326/fillwire/internal/naverbudget"
)

type fakeTargets []string

func (f fakeTargets) Symbols(context.Context) ([]string, error) { return []string(f), nil }

type fakeClient struct {
	calls    map[string][]int
	pages    map[string]map[int][]map[string]any
	failOnce map[string]bool
}

func (f *fakeClient) Page(_ context.Context, s string, p int) ([]map[string]any, error) {
	f.calls[s] = append(f.calls[s], p)
	key := s + ":" + strconv.Itoa(p)
	if f.failOnce[key] {
		delete(f.failOnce, key)
		return nil, errors.New("fixture timeout")
	}
	return f.pages[s][p], nil
}

type fakeStore struct {
	newest  map[string]*time.Time
	darts   map[string][]string
	events  []Event
	dartErr bool
}

func (f *fakeStore) Newest(_ context.Context, s string) (*time.Time, error) { return f.newest[s], nil }
func (f *fakeStore) DART(_ context.Context, _, _, _ string) ([]string, error) {
	if f.dartErr {
		return nil, errors.New("fixture DART failure")
	}
	return f.darts["match"], nil
}
func (f *fakeStore) InsertBatch(_ context.Context, events []Event) (int, error) {
	added := 0
	for _, e := range events {
		found := false
		for _, old := range f.events {
			if old.ID == e.ID {
				found = true
				break
			}
		}
		if !found {
			f.events = append(f.events, e)
			added++
		}
	}
	return added, nil
}

func TestParseKSTAndID(t *testing.T) {
	d, err := Parse("005930", map[string]any{"disclosureId": "n1", "title": "실적 공시", "datetime": "2026-12-21T09:00:00"})
	if err != nil {
		t.Fatal(err)
	}
	if d.ProviderAt.Format(time.RFC3339) != "2026-12-21T00:00:00Z" || d.EventDate() != "2026-12-21" || d.ID != "n1" {
		t.Fatalf("%+v", d)
	}
}

func TestParsePreservesNumericDisclosureID(t *testing.T) {
	d, err := Parse("005930", map[string]any{
		"disclosureId": json.Number("20261113001234"),
		"title":        "분기 보고서",
		"datetime":     "2026-12-21T09:00:00",
	})
	if err != nil || d.ID != "20261113001234" {
		t.Fatalf("disclosure=%+v err=%v", d, err)
	}
	if _, err := Parse("005930", map[string]any{
		"disclosureId": float64(20261113001234),
		"title":        "분기 보고서",
		"datetime":     "2026-12-21T09:00:00",
	}); err == nil {
		t.Fatal("accepted a potentially rounded float ID")
	}
}

func TestRecordedDisclosureFixture(t *testing.T) {
	data, err := os.ReadFile(filepath.Join("testdata", "naver_disclosure.json"))
	if err != nil {
		t.Fatal(err)
	}
	var row map[string]any
	if err := json.Unmarshal(data, &row); err != nil {
		t.Fatal(err)
	}
	d, err := Parse("005930", row)
	if err != nil {
		t.Fatal(err)
	}
	if d.ID != "naver-20261221-1" || d.EventDate() != "2026-12-21" {
		t.Fatalf("%+v", d)
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestNaverClientRejectsNonJSONAndPacesRequests(t *testing.T) {
	client := &HTTPClient{HTTP: &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": []string{"text/html"}}, Body: io.NopCloser(strings.NewReader("{}")), Request: r}, nil
	})}}
	if _, err := client.Page(context.Background(), "005930", 1); err == nil || !strings.Contains(err.Error(), "non-JSON") {
		t.Fatalf("err=%v", err)
	}
	var mu sync.Mutex
	times := []time.Time{}
	paced := &HTTPClient{Gate: naverbudget.New(20 * time.Millisecond), HTTP: &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
		mu.Lock()
		times = append(times, time.Now())
		mu.Unlock()
		return &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": []string{"application/json"}}, Body: io.NopCloser(strings.NewReader("[]")), Request: r}, nil
	})}}
	if _, err := paced.Page(context.Background(), "005930", 1); err != nil {
		t.Fatal(err)
	}
	if _, err := paced.Page(context.Background(), "005930", 2); err != nil {
		t.Fatal(err)
	}
	if len(times) != 2 || times[1].Sub(times[0]) < 18*time.Millisecond {
		t.Fatalf("request spacing=%v", times)
	}
}

func TestNaverClientKeepsNumericDisclosureIDDigits(t *testing.T) {
	client := &HTTPClient{
		Gate: naverbudget.New(time.Millisecond),
		HTTP: &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			body := `[{"disclosureId":20261113001234,"title":"분기 보고서","datetime":"2026-12-21T09:00:00"}]`
			return &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": []string{"application/json"}}, Body: io.NopCloser(strings.NewReader(body)), Request: r}, nil
		})},
	}
	rows, err := client.Page(context.Background(), "005930", 1)
	if err != nil || len(rows) != 1 {
		t.Fatalf("rows=%v err=%v", rows, err)
	}
	d, err := Parse("005930", rows[0])
	if err != nil || d.ID != "20261113001234" {
		t.Fatalf("disclosure=%+v err=%v", d, err)
	}
}

func TestTitleNormalizationMatchesAT(t *testing.T) {
	if got := normTitle("  ＡＢＣ\t분기 보고서  "); got != "ABC 분기 보고서" {
		t.Fatalf("normalized=%q", got)
	}
}
func TestPaginationStopsAtStoredFrontierAndOnlyLinksUniqueDARTTitle(t *testing.T) {
	frontier := time.Date(2026, 12, 21, 0, 0, 0, 0, time.UTC)
	store := &fakeStore{newest: map[string]*time.Time{"005930": &frontier}, darts: map[string][]string{"match": {"rcept-1"}}}
	client := &fakeClient{calls: map[string][]int{}, pages: map[string]map[int][]map[string]any{"005930": {1: {{"disclosureId": "n1", "title": "실적 공시", "datetime": "2026-12-21T09:00:00"}}, 2: {{"disclosureId": "old", "title": "과거", "datetime": "2026-12-20T09:00:00"}}}}}
	src := Source{Client: client, Targets: fakeTargets{"005930"}, Store: store, Now: func() time.Time { return time.Date(2026, 12, 21, 1, 0, 0, 0, time.UTC) }}
	_, summary, err := src.Poll(context.Background(), json.RawMessage(`{}`))
	if err != nil {
		t.Fatal(err)
	}
	if len(client.calls["005930"]) != 1 || len(store.events) != 1 || store.events[0].DartReceipt == nil || *store.events[0].DartReceipt != "rcept-1" {
		t.Fatalf("calls=%v events=%+v", client.calls, store.events)
	}
	if summary.(map[string]any)["inserted"] != 1 {
		t.Fatalf("summary=%+v", summary)
	}
}

func TestFailedPageDiscardsSymbolBatchAndNextPollScansFromPageOne(t *testing.T) {
	frontier := time.Date(2026, 12, 20, 0, 0, 0, 0, time.UTC)
	store := &fakeStore{newest: map[string]*time.Time{"005930": &frontier}, darts: map[string][]string{"match": {}}}
	client := &fakeClient{calls: map[string][]int{}, failOnce: map[string]bool{"005930:2": true}, pages: map[string]map[int][]map[string]any{"005930": {
		1: {{"disclosureId": "new", "title": "신규", "datetime": "2026-12-21T09:00:00"}},
		2: {{"disclosureId": "old", "title": "경계", "datetime": "2026-12-20T09:00:00"}},
	}}}
	src := Source{Client: client, Targets: fakeTargets{"005930"}, Store: store, Now: time.Now}
	cursor, _, err := src.Poll(context.Background(), json.RawMessage(`{}`))
	if err == nil || len(store.events) != 0 || string(cursor) != `{}` {
		t.Fatal("page failure reported success")
	}
	_, _, err = src.Poll(context.Background(), cursor)
	if err != nil || len(store.events) != 2 {
		t.Fatalf("err=%v events=%+v calls=%v", err, store.events, client.calls)
	}
	if got := client.calls["005930"]; len(got) != 4 || got[0] != 1 || got[1] != 2 || got[2] != 1 || got[3] != 2 {
		t.Fatalf("failed scan cursor was retained: calls=%v", got)
	}
}

func TestMalformedDisclosureDoesNotStallLaterPages(t *testing.T) {
	store := &fakeStore{newest: map[string]*time.Time{}, darts: map[string][]string{"match": {}}}
	client := &fakeClient{calls: map[string][]int{}, pages: map[string]map[int][]map[string]any{"005930": {
		1: {{"disclosureId": "bad", "title": "결함 행", "datetime": "not-a-date"}, {"disclosureId": "good", "title": "정상 공시", "datetime": "2026-12-21T09:00:00"}},
		2: {{"disclosureId": "later", "title": "다음 페이지 공시", "datetime": "2026-12-20T09:00:00"}},
	}}}
	src := Source{Client: client, Targets: fakeTargets{"005930"}, Store: store, Now: time.Now}
	cursor, summary, err := src.Poll(context.Background(), json.RawMessage(`{}`))
	if err != nil {
		t.Fatalf("malformed row should be skipped: %v", err)
	}
	if len(store.events) != 2 || store.events[0].ID != "good" || store.events[1].ID != "later" {
		t.Fatalf("events=%+v calls=%v cursor=%s", store.events, client.calls, cursor)
	}
	if len(client.calls["005930"]) != 3 || summary.(map[string]any)["skipped"] != 1 || string(cursor) != `{}` {
		t.Fatalf("malformed row stalled page scan: calls=%v", client.calls)
	}
}

func TestDARTFailureRetriesBeforeFirstWrite(t *testing.T) {
	store := &fakeStore{newest: map[string]*time.Time{}, darts: map[string][]string{"match": {"r-1"}}, dartErr: true}
	client := &fakeClient{calls: map[string][]int{}, pages: map[string]map[int][]map[string]any{"005930": {1: {{"disclosureId": "n1", "title": "실적", "datetime": "2026-12-21T09:00:00"}}}}}
	src := Source{Client: client, Targets: fakeTargets{"005930"}, Store: store, Now: time.Now}
	cursor, _, err := src.Poll(context.Background(), json.RawMessage(`{}`))
	if err == nil || len(store.events) != 0 {
		t.Fatalf("err=%v events=%+v", err, store.events)
	}
	store.dartErr = false
	_, _, err = src.Poll(context.Background(), cursor)
	if err != nil || len(store.events) != 1 || store.events[0].DartReceipt == nil || *store.events[0].DartReceipt != "r-1" {
		t.Fatalf("err=%v events=%+v", err, store.events)
	}
}

func TestDARTReceiptQueryUsesDisclosureCategoryOnly(t *testing.T) {
	if !strings.Contains(dartMatchQuery, "category='disclosure'") || strings.Contains(dartMatchQuery, "earnings") {
		t.Fatalf("DART receipt query category differs from AT: %s", dartMatchQuery)
	}
	for _, constraint := range []string{"source='dart'", "market='kr'", "symbol=$1", "event_date=$2::date", "source_event_id IS NOT NULL"} {
		if !strings.Contains(dartMatchQuery, constraint) {
			t.Fatalf("DART receipt query omits constraint %s: %s", constraint, dartMatchQuery)
		}
	}
}

func TestPollIgnoresLegacyCursorAndAlwaysReturnsEmptyCursor(t *testing.T) {
	src := Source{Client: &fakeClient{calls: map[string][]int{}}, Targets: fakeTargets{"005930"}, Store: &fakeStore{newest: map[string]*time.Time{}}}
	next, _, err := src.Poll(context.Background(), json.RawMessage(`not-json`))
	if err != nil || string(next) != `{}` {
		t.Fatalf("next=%s err=%v", next, err)
	}
}
