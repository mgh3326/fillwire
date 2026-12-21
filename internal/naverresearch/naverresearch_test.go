package naverresearch

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }
func response(req *http.Request, body string) *http.Response {
	return &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": []string{"application/json"}}, Body: io.NopCloser(strings.NewReader(body)), Request: req}
}

func TestRecordedCategoryFixturesMapContractRows(t *testing.T) {
	for _, category := range Categories {
		t.Run(category, func(t *testing.T) {
			data, err := os.ReadFile(filepath.Join("testdata", "2026-11-27", category+".json"))
			if err != nil {
				t.Fatal(err)
			}
			var page Page
			var raw struct {
				Items []Item `json:"items"`
			}
			if err := json.Unmarshal(data, &raw); err != nil {
				t.Fatal(err)
			}
			if len(raw.Items) != 1 {
				t.Fatalf("items=%d", len(raw.Items))
			}
			item := raw.Items[0]
			d := Detail{NID: item.NID}
			if category == "market" {
				detail, err := os.ReadFile(filepath.Join("testdata", "2026-11-27", "detail.json"))
				if err != nil {
					t.Fatal(err)
				}
				var wrapped struct {
					ResearchContent Detail `json:"researchContent"`
				}
				if err := json.Unmarshal(detail, &wrapped); err != nil {
					t.Fatal(err)
				}
				d = wrapped.ResearchContent
			}
			report, err := MapReport(category, item, d)
			if err != nil {
				t.Fatal(err)
			}
			if report.DedupKey != Source+":"+category+":"+item.NID || report.SourceReportID != item.NID || report.PublishedAtText == nil || *report.PublishedAtText != "2026-11-27" {
				t.Fatalf("row=%+v", report)
			}
			if len([]rune(report.SummaryText)) > 1000 || len([]rune(report.DetailExcerpt)) > 500 || report.PDFURL == nil && category == "market" {
				t.Fatalf("bounds/PDF=%+v", report)
			}
			if report.SymbolCandidates != nil && strings.Contains(string(report.SymbolCandidates), "78000.50") == false && category == "market" {
				t.Fatalf("exact goal price missing: %s", report.SymbolCandidates)
			}
			if category == "industry" {
				if !strings.Contains(string(mustJSON(report)), "not_provided") {
					t.Fatal("missing goal price reason")
				}
			}
			_ = page
		})
	}
}

func TestMapReportTruncatesAndKeepsExactDecimal(t *testing.T) {
	text := strings.Repeat("가", 1200)
	item := Item{NID: "991", Title: "T", Content: "<p>" + text + "</p>", WriteDate: "2026-11-27", ItemCode: "005930", GoalPrice: "78000.500"}
	row, err := MapReport("company", item, Detail{NID: "991", GoalPrice: "78000.500", AttachURL: "https://stock.naver.com/a.pdf"})
	if err != nil {
		t.Fatal(err)
	}
	if len([]rune(row.SummaryText)) != 1000 || len([]rune(row.DetailExcerpt)) != 500 {
		t.Fatalf("lengths %d/%d", len([]rune(row.SummaryText)), len([]rune(row.DetailExcerpt)))
	}
	if !strings.Contains(string(row.SymbolCandidates), `"goal_price":"78000.500"`) {
		t.Fatalf("candidate=%s", row.SymbolCandidates)
	}
}

func TestHTTPClientUsesOffsetIndexAndAcceptsFlatDetail(t *testing.T) {
	var urls []string
	httpClient := &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
		urls = append(urls, r.URL.String())
		if strings.Contains(r.URL.Path, "/company/42") {
			return response(r, `{"nid":"42","goalPrice":"10.5"}`), nil
		}
		return response(r, `{"hasNext":false,"index":20,"size":20,"totalCount":21,"items":[{"nid":"42","title":"x","writeDate":"2026-11-27"}]}`), nil
	})}
	c := &HTTPClient{HTTP: httpClient, Now: func() time.Time { return time.Unix(100, 0) }, Sleep: func(context.Context, time.Duration) error { return nil }}
	page, err := c.List(context.Background(), "company", 20, 20)
	if err != nil || page.Index != 20 || len(page.Items) != 1 {
		t.Fatalf("page=%+v err=%v", page, err)
	}
	detail, err := c.Detail(context.Background(), "company", "42")
	if err != nil || detail.NID != "42" {
		t.Fatalf("detail=%+v err=%v", detail, err)
	}
	if !strings.Contains(urls[0], "index=20") || strings.Contains(urls[0], "page=") {
		t.Fatalf("urls=%v", urls)
	}
}

func TestHTTPClientRejectsNIDMismatch(t *testing.T) {
	c := &HTTPClient{HTTP: &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
		return response(r, `{"researchContent":{"nid":"42"}}`), nil
	})}, Now: func() time.Time { return time.Unix(1, 0) }, Sleep: func(context.Context, time.Duration) error { return nil }}
	if _, err := c.Detail(context.Background(), "company", "43"); err == nil || err.Error() != "detail_nid_mismatch" {
		t.Fatalf("err=%v", err)
	}
}

type fakeClient struct {
	pages   map[string]map[int]Page
	details map[string]Detail
	fail    string
	calls   []string
}

func (f *fakeClient) List(_ context.Context, cat string, size, index int) (Page, error) {
	f.calls = append(f.calls, "list:"+cat+":"+string(rune(index)))
	if cat == f.fail {
		return Page{}, errors.New("fixture_failure")
	}
	return f.pages[cat][index], nil
}
func (f *fakeClient) Detail(_ context.Context, cat, id string) (Detail, error) {
	return f.details[id], nil
}

type fakeStore struct {
	known        map[string]map[string]struct{}
	runs         []IngestionRun
	reports      [][]Report
	failCategory bool
}

func (f *fakeStore) KnownIDs(_ context.Context, cat string) (map[string]struct{}, error) {
	if f.known[cat] == nil {
		return map[string]struct{}{}, nil
	}
	return f.known[cat], nil
}
func (f *fakeStore) Ingest(_ context.Context, run IngestionRun, reports []Report) (int, error) {
	f.runs = append(f.runs, run)
	f.reports = append(f.reports, reports)
	return len(reports), nil
}

func TestSourceStopsEachCategoryAtFirstKnownNID(t *testing.T) {
	client := &fakeClient{pages: map[string]map[int]Page{"market": {0: {Index: 0, Items: []Item{{NID: "3", Title: "new"}, {NID: "2", Title: "old"}, {NID: "1", Title: "older"}}, HasNext: true}}}, details: map[string]Detail{"3": {NID: "3"}}}
	store := &fakeStore{known: map[string]map[string]struct{}{"market": {"2": {}}}}
	src := SourceCollector{Client: client, Store: store}
	_, summary, err := src.Poll(context.Background(), json.RawMessage(`{}`))
	if err != nil {
		t.Fatal(err)
	}
	if len(store.reports) != 1 || len(store.reports[0]) != 1 || store.reports[0][0].SourceReportID != "3" {
		t.Fatalf("reports=%+v", store.reports)
	}
	_ = summary
}

func TestSourceKeepsCategoriesIndependentOnFailure(t *testing.T) {
	pages := map[string]map[int]Page{}
	details := map[string]Detail{}
	for i, cat := range Categories {
		id := string(rune('1' + i))
		pages[cat] = map[int]Page{0: {Index: 0, Items: []Item{{NID: id, Title: cat, WriteDate: "2026-11-27"}}}}
		details[id] = Detail{NID: id}
	}
	client := &fakeClient{pages: pages, details: details, fail: "industry"}
	store := &fakeStore{known: map[string]map[string]struct{}{}}
	src := SourceCollector{Client: client, Store: store, Now: func() time.Time { return time.Date(2026, 11, 27, 0, 0, 0, 0, time.UTC) }}
	_, summary, err := src.Poll(context.Background(), json.RawMessage(`{}`))
	if err == nil {
		t.Fatal("category failure hidden")
	}
	if len(store.reports) != 1 || len(store.reports[0]) != 4 {
		t.Fatalf("reports=%+v", store.reports)
	}
	if !strings.Contains(string(mustJSON(summary)), "industry") {
		t.Fatalf("summary=%+v", summary)
	}
	if store.runs[0].ReportCount != 4 {
		t.Fatalf("run=%+v", store.runs[0])
	}
}

func TestMapRejectsInvalidDateAndMismatch(t *testing.T) {
	for _, test := range []struct {
		name   string
		item   Item
		detail Detail
	}{{"date", Item{NID: "1", WriteDate: "2026-02-30"}, Detail{NID: "1"}}, {"nid", Item{NID: "1"}, Detail{NID: "2"}}} {
		t.Run(test.name, func(t *testing.T) {
			if _, err := MapReport("company", test.item, test.detail); err == nil {
				t.Fatal("invalid input accepted")
			}
		})
	}
}

func TestSourceCategoryOrderIsStable(t *testing.T) {
	if !reflect.DeepEqual(Categories, []string{"market", "company", "industry", "invest", "economy"}) {
		t.Fatalf("categories=%v", Categories)
	}
}
