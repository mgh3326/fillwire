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
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/mgh3326/fillwire/internal/dbconn"
	"github.com/mgh3326/fillwire/internal/naverbudget"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }
func response(req *http.Request, body string) *http.Response {
	return &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": []string{"application/json"}}, Body: io.NopCloser(strings.NewReader(body)), Request: req}
}

func TestCategoryFixturesMapContractRows(t *testing.T) {
	for _, category := range Categories {
		t.Run(category, func(t *testing.T) {
			fixtureDir := filepath.Join("testdata", "2026-11-27")
			detailNID := map[string]string{"market": "38309", "company": "98510", "industry": "47246", "invest": "40964", "economy": "14065"}[category]
			transport := roundTripFunc(func(req *http.Request) (*http.Response, error) {
				if req.URL.Path == "/api/stockSecurity/researches/v2/"+category {
					data, err := os.ReadFile(filepath.Join(fixtureDir, "list-"+category+"-0.json"))
					if err != nil {
						return nil, err
					}
					return &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": []string{"application/json"}}, Body: io.NopCloser(strings.NewReader(string(data))), Request: req}, nil
				}
				if req.URL.Path == "/api/stockSecurity/researches/v2/"+category+"/"+detailNID {
					data, err := os.ReadFile(filepath.Join(fixtureDir, "detail-"+category+"-"+detailNID+".json"))
					if err != nil {
						return nil, err
					}
					return &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": []string{"application/json"}}, Body: io.NopCloser(strings.NewReader(string(data))), Request: req}, nil
				}
				id := strings.TrimPrefix(req.URL.Path, "/api/stockSecurity/researches/v2/"+category+"/")
				return response(req, `{"nid":"`+id+`"}`), nil
			})
			client := &HTTPClient{HTTP: &http.Client{Transport: transport}, Gate: naverbudget.New(time.Nanosecond)}
			page, err := client.List(context.Background(), category, 20, 0)
			if err != nil || len(page.Items) == 0 {
				t.Fatalf("page=%+v err=%v", page, err)
			}
			var item Item
			for _, candidate := range page.Items {
				if candidate.NID == detailNID {
					item = candidate
					break
				}
			}
			if item.NID == "" {
				t.Fatalf("fixture NID %s missing from %s page", detailNID, category)
			}
			d, err := client.Detail(context.Background(), category, item.NID)
			if err != nil {
				t.Fatal(err)
			}
			report, err := MapReport(category, item, d)
			if err != nil {
				t.Fatal(err)
			}
			if report.DedupKey != Source+":"+category+":"+item.NID || report.SourceReportID != item.NID || report.PublishedAtText == nil || *report.PublishedAtText != item.WriteDate {
				t.Fatalf("row=%+v", report)
			}
			if len([]rune(report.SummaryText)) > 1000 || len([]rune(report.DetailExcerpt)) > 500 || report.PDFURL == nil {
				t.Fatalf("bounds/PDF=%+v", report)
			}
			if category == "company" && !strings.Contains(string(report.SymbolCandidates), `"goal_price":"4100"`) {
				t.Fatalf("exact goal price missing: %s", report.SymbolCandidates)
			}
			if category == "market" {
				if !strings.Contains(string(mustJSON(report)), "not_provided") {
					t.Fatal("missing goal price reason")
				}
			}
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

func TestHTTPClientUsesPageIndexAndAcceptsFlatDetail(t *testing.T) {
	var urls []string
	httpClient := &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
		urls = append(urls, r.URL.String())
		if strings.Contains(r.URL.Path, "/company/42") {
			return response(r, `{"nid":"42","goalPrice":"10.5"}`), nil
		}
		return response(r, `{"hasNext":false,"index":1,"size":20,"totalCount":21,"items":[{"nid":"42","title":"x","writeDate":"2026-11-27"}]}`), nil
	})}
	c := &HTTPClient{HTTP: httpClient, Gate: naverbudget.New(time.Nanosecond)}
	page, err := c.List(context.Background(), "company", 20, 1)
	if err != nil || page.Index != 1 || len(page.Items) != 1 {
		t.Fatalf("page=%+v err=%v", page, err)
	}
	detail, err := c.Detail(context.Background(), "company", "42")
	if err != nil || detail.NID != "42" {
		t.Fatalf("detail=%+v err=%v", detail, err)
	}
	if !strings.Contains(urls[0], "index=1") || strings.Contains(urls[0], "page=") {
		t.Fatalf("urls=%v", urls)
	}
}

func TestHTTPListSkipsMalformedItemsAndAcceptsMissingOptionalCounts(t *testing.T) {
	client := &HTTPClient{HTTP: &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
		return response(r, `{"hasNext":false,"index":0,"items":[{"nid":"not-a-nid","title":"poison"},{"nid":"2","title":42,"itemCode":"0009K0","goalPrice":0}]}`), nil
	})}, Gate: naverbudget.New(time.Nanosecond)}
	page, err := client.List(context.Background(), "market", 20, 0)
	if err != nil || page.Count != 2 || len(page.Items) != 1 || page.Items[0].NID != "2" || page.Items[0].Title != "42" || page.Items[0].ItemCode != "0009K0" || page.Items[0].GoalPrice != "0" || len(page.Errors) != 1 || page.Errors[0].Code != "invalid_nid" || page.Errors[0].Position != 1 {
		t.Fatalf("page=%+v err=%v", page, err)
	}
}

func TestHTTPClientRejectsNIDMismatch(t *testing.T) {
	c := &HTTPClient{HTTP: &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
		return response(r, `{"researchContent":{"nid":"42"}}`), nil
	})}, Gate: naverbudget.New(time.Nanosecond)}
	if _, err := c.Detail(context.Background(), "company", "43"); err == nil || err.Error() != "detail_nid_mismatch" {
		t.Fatalf("err=%v", err)
	}
}

func TestHTTPClientAcceptsLegacyWrappedDetail(t *testing.T) {
	c := &HTTPClient{HTTP: &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
		return response(r, `{"researchContent":{"nid":"42","goalPrice":"1.25"}}`), nil
	})}, Gate: naverbudget.New(time.Nanosecond)}
	detail, err := c.Detail(context.Background(), "company", "42")
	if err != nil || detail.NID != "42" || detail.GoalPrice != "1.25" {
		t.Fatalf("detail=%+v err=%v", detail, err)
	}
}

func TestNIDAcceptsProviderIntegerAndStringForms(t *testing.T) {
	for _, payload := range []string{`{"nid":"42"}`, `{"nid":42}`} {
		item, err := parseItem(json.RawMessage(payload))
		if err != nil || item.NID != "42" {
			t.Fatalf("payload=%s item=%+v err=%v", payload, item, err)
		}
	}
}

type fakeClient struct {
	pages          map[string]map[int]Page
	details        map[string]Detail
	fail           string
	detailFails    map[string]int
	detailMismatch map[string]bool
	calls          []string
}

func (f *fakeClient) List(_ context.Context, cat string, size, index int) (Page, error) {
	f.calls = append(f.calls, "list:"+cat+":"+string(rune(index)))
	if cat == f.fail {
		return Page{}, errors.New("fixture_failure")
	}
	return f.pages[cat][index], nil
}
func (f *fakeClient) Detail(_ context.Context, cat, id string) (Detail, error) {
	if f.detailFails[id] > 0 {
		f.detailFails[id]--
		return Detail{}, errors.New("http_503")
	}
	if f.detailMismatch[id] {
		return Detail{NID: "wrong"}, nil
	}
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
	for _, report := range reports {
		if f.known[report.Category] == nil {
			f.known[report.Category] = map[string]struct{}{}
		}
		f.known[report.Category][report.SourceReportID] = struct{}{}
	}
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

func TestPreviewDoesNotIngestRows(t *testing.T) {
	client := &fakeClient{pages: map[string]map[int]Page{"market": {0: {Index: 0, Items: []Item{{NID: "8", Title: "preview", WriteDate: "2026-11-27"}}}}}, details: map[string]Detail{"8": {NID: "8"}}}
	store := &fakeStore{known: map[string]map[string]struct{}{}}
	preview, partial := (&SourceCollector{Client: client, Store: store}).Preview(context.Background())
	if partial || preview == nil || len(preview.Rows) != 1 {
		t.Fatalf("preview=%+v partial=%v", preview, partial)
	}
	if len(store.runs) != 0 || len(store.reports) != 0 {
		t.Fatalf("preview wrote rows: runs=%d reports=%d", len(store.runs), len(store.reports))
	}
}

func TestSourceReportsPageCapContinuityWarning(t *testing.T) {
	pages := map[int]Page{}
	details := map[string]Detail{}
	for i := 0; i < MaxPages; i++ {
		id := string(rune('1' + i))
		pages[i] = Page{Index: i, HasNext: true, Items: []Item{{NID: id, Title: "page", WriteDate: "2026-11-27"}}}
		details[id] = Detail{NID: id}
	}
	client := &fakeClient{pages: map[string]map[int]Page{"market": pages}, details: details}
	store := &fakeStore{known: map[string]map[string]struct{}{}}
	source := &SourceCollector{Client: client, Store: store, PageSize: 1}
	preview, partial := source.Preview(context.Background())
	if partial || preview == nil {
		t.Fatalf("preview=%+v partial=%v", preview, partial)
	}
	var market categoryResult
	for _, result := range preview.Categories {
		if result.Category == "market" {
			market = result
			break
		}
	}
	if !market.Truncated || market.Error != "" || market.Pages != MaxPages || market.Reports != MaxPages {
		t.Fatalf("market=%+v", market)
	}
}

func TestMapRejectsInvalidDateAndMismatch(t *testing.T) {
	for _, test := range []struct {
		name   string
		item   Item
		detail Detail
	}{{"nid", Item{NID: "1"}, Detail{NID: "2"}}} {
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

func TestFixtureCaptureParityOverWindow(t *testing.T) {
	item := Item{NID: "50001", Title: "시장 전략", Content: "시장 요약", WriteDate: "2026-11-27", ItemCode: "005930", GoalPrice: "78000.50"}
	report, err := MapReport("market", item, Detail{NID: "50001", GoalPrice: "78000.50"})
	if err != nil {
		t.Fatal(err)
	}
	observed := time.Date(2026, 11, 27, 7, 15, 0, 0, time.FixedZone("KST", 9*60*60))
	from, to := time.Date(2026, 11, 27, 7, 0, 0, 0, observed.Location()), time.Date(2026, 11, 27, 8, 0, 0, 0, observed.Location())
	baseline := from
	categories := map[string]bool{}
	for _, category := range Categories {
		categories[category] = true
	}
	capture := Capture{Rows: []CapturedRow{{ReceivedAt: observed, Report: report}}, BaselineBefore: &baseline, Observations: []Observation{{At: from, Categories: categories}, {At: from.Add(30 * time.Minute), Categories: categories}}}
	result, err := CompareCaptures(capture, capture, from, to)
	if err != nil || !result.Parity || result.ReferenceRows != 1 || result.CandidateRows != 1 {
		t.Fatalf("report=%+v err=%v", result, err)
	}
}

func TestCompareRejectsZeroReceiptAndNormalizesJSONNull(t *testing.T) {
	if _, err := inWindow([]CapturedRow{{Report: Report{DedupKey: "k"}}}, time.Now().Add(-time.Hour), time.Now().Add(time.Hour)); err == nil {
		t.Fatal("zero receipt accepted")
	}
	if !canonicalJSONEqual(nil, []byte("null")) || !canonicalJSONEqual([]byte("null"), nil) {
		t.Fatal("absent and SQL NULL JSON differ")
	}
}

func TestBacklogDrainsAcrossPollSlotsWithoutCursor(t *testing.T) {
	pages := map[int]Page{}
	details := map[string]Detail{}
	all := make([]Item, 0, 251)
	for i := 250; i >= 0; i-- {
		id := strconv.Itoa(i)
		all = append(all, Item{NID: id, Title: id})
		if i > 0 {
			details[id] = Detail{NID: id}
		}
	}
	for start := 0; start < len(all); start += 100 {
		end := min(start+100, len(all))
		slice := append([]Item(nil), all[start:end]...)
		pages[start/100] = Page{Index: start / 100, Count: len(slice), Items: slice, HasNext: end < len(all)}
	}
	client := &fakeClient{pages: map[string]map[int]Page{"market": pages}, details: details}
	store := &fakeStore{known: map[string]map[string]struct{}{"market": {"0": {}}}}
	source := &SourceCollector{Client: client, Store: store, PageSize: 100}
	for poll := 0; poll < 3; poll++ {
		_, _, err := source.Poll(context.Background(), json.RawMessage(`{}`))
		if poll < 2 && err == nil {
			t.Fatalf("poll %d hid remaining backlog", poll)
		}
		if poll == 2 && err != nil {
			t.Fatal(err)
		}
	}
	stored := 0
	for _, batch := range store.reports {
		stored += len(batch)
	}
	if stored != 250 {
		t.Fatalf("stored=%d batches=%d", stored, len(store.reports))
	}
}

func TestEmptyStoreWritesNewestFivePages(t *testing.T) {
	pages := map[int]Page{}
	details := map[string]Detail{}
	for start := 0; start < 125; start += 20 {
		end := min(start+20, 125)
		items := make([]Item, 0, end-start)
		for i := end; i > start; i-- {
			id := strconv.Itoa(i)
			items = append(items, Item{NID: id})
			details[id] = Detail{NID: id}
		}
		pages[start/20] = Page{Index: start / 20, Count: len(items), Items: items, HasNext: end < 125}
	}
	store := &fakeStore{known: map[string]map[string]struct{}{}}
	_, _, err := (&SourceCollector{Client: &fakeClient{pages: map[string]map[int]Page{"market": pages}, details: details}, Store: store}).Poll(context.Background(), nil)
	if err != nil || len(store.reports) != 1 || len(store.reports[0]) != 100 {
		t.Fatalf("rows=%d err=%v", len(store.reports[0]), err)
	}
}

func TestPageScanCeilingDoesNotWriteUnboundedUnseenRows(t *testing.T) {
	pages := map[int]Page{}
	details := map[string]Detail{}
	for i := 0; i < MaxListPages; i++ {
		id := strconv.Itoa(i + 1000)
		pages[i] = Page{Index: i, Count: 1, Items: []Item{{NID: id}}, HasNext: true}
		details[id] = Detail{NID: id}
	}
	store := &fakeStore{known: map[string]map[string]struct{}{"market": {"anchor": {}}}}
	_, _, err := (&SourceCollector{Client: &fakeClient{pages: map[string]map[int]Page{"market": pages}, details: details}, Store: store, PageSize: 1}).Poll(context.Background(), nil)
	if err == nil || len(store.reports) != 1 || len(store.reports[0]) != 0 {
		t.Fatalf("rows=%v err=%v", store.reports, err)
	}
}

func TestSourceIngestsUsableRowsAroundMalformedItem(t *testing.T) {
	client := &fakeClient{pages: map[string]map[int]Page{"market": {0: {Index: 0, Count: 2, Errors: []ItemError{{Code: "invalid_nid", Position: 1}}, Items: []Item{{NID: "good", Title: "good"}}}}}, details: map[string]Detail{"good": {NID: "good"}}}
	store := &fakeStore{known: map[string]map[string]struct{}{}}
	_, summary, err := (&SourceCollector{Client: client, Store: store, PageSize: 3}).Poll(context.Background(), json.RawMessage(`{}`))
	if err == nil {
		t.Fatal("partial category failure was hidden")
	}
	if len(store.reports) != 1 || len(store.reports[0]) != 1 || store.reports[0][0].SourceReportID != "good" {
		t.Fatalf("reports=%+v", store.reports)
	}
	if !strings.Contains(string(mustJSON(summary)), "skipped_items") || len(store.runs[0].Errors) == 0 {
		t.Fatalf("summary=%s run=%+v", mustJSON(summary), store.runs[0])
	}
}

func TestInvalidGoalPriceIsPreservedAsReason(t *testing.T) {
	row, err := MapReport("company", Item{NID: "1", ItemCode: "005930", GoalPrice: "N/A"}, Detail{NID: "1"})
	if err != nil || !strings.Contains(string(row.SymbolCandidates), `"goal_price_reason":"unparsed"`) || !strings.Contains(ptrValue(row.DetailSubtitle), "goal_price_raw=N/A") {
		t.Fatalf("row=%+v err=%v", row, err)
	}
}

func TestPreviewUsesPriorCaptureRowsAsKnownBoundary(t *testing.T) {
	pages := map[string]map[int]Page{"market": {0: {Index: 0, Count: 3, Items: []Item{{NID: "3"}, {NID: "2"}, {NID: "1"}}}}}
	store := &fakeStore{known: map[string]map[string]struct{}{}}
	baseline := time.Date(2026, 12, 21, 0, 0, 0, 0, time.UTC)
	prior := MapFixture(t, "2")
	source := &SourceCollector{Client: &fakeClient{pages: pages, details: map[string]Detail{"3": {NID: "3"}}}, Store: store, BaselineBefore: &baseline, KnownIDsOverride: map[string]map[string]struct{}{"market": {prior.SourceReportID: {}}}}
	preview, partial := source.Preview(context.Background())
	if partial || preview == nil || len(preview.Rows) != 1 || preview.Rows[0].SourceReportID != "3" {
		t.Fatalf("preview=%+v partial=%v", preview, partial)
	}
}

func MapFixture(t *testing.T, nid string) Report {
	t.Helper()
	row, err := MapReport("market", Item{NID: nid}, Detail{NID: nid})
	if err != nil {
		t.Fatal(err)
	}
	return row
}

func TestShortPageAdvancesByOnePage(t *testing.T) {
	client := &fakeClient{pages: map[string]map[int]Page{"market": {0: {Index: 0, Items: []Item{{NID: "a"}}, HasNext: true}, 1: {Index: 1, Items: []Item{{NID: "b"}}}}}, details: map[string]Detail{"a": {NID: "a"}, "b": {NID: "b"}}}
	store := &fakeStore{known: map[string]map[string]struct{}{}}
	_, err := (&SourceCollector{Client: client, Store: store, PageSize: 2}).collectCategory(context.Background(), "market", 2)
	if err != nil || len(client.calls) != 2 || !strings.Contains(client.calls[1], string(rune(1))) {
		t.Fatalf("calls=%q err=%v", client.calls, err)
	}
}

func TestPublishedDateIsMappedAtDatePrecision(t *testing.T) {
	row, err := MapReport("market", Item{NID: "1", WriteDate: "2026-11-27"}, Detail{NID: "1"})
	if err != nil || row.PublishedDate == nil || *row.PublishedDate != "2026-11-27" {
		t.Fatalf("row=%+v err=%v", row, err)
	}
}

func TestPublishedDateAndFirstReceiptArePersistedSeparately(t *testing.T) {
	if !strings.Contains(researchReportInsertSQL, "published_date") || !strings.Contains(researchReportInsertSQL, "first_received_at") || !strings.Contains(researchReportInsertSQL, "$9,NULL,$10") {
		t.Fatalf("insert SQL=%s", researchReportInsertSQL)
	}
}

func TestHTMLBlocksKeepWordSeparation(t *testing.T) {
	row, err := MapReport("market", Item{NID: "1", Content: "<h2>시장</h2><p>돌파</p>"}, Detail{NID: "1"})
	if err != nil || row.SummaryText != "시장 돌파" {
		t.Fatalf("summary=%q err=%v", row.SummaryText, err)
	}
}

func TestCompareEmptyWindowWithoutCoverageIsInconclusive(t *testing.T) {
	from := time.Date(2026, 12, 21, 0, 0, 0, 0, time.UTC)
	baseline := from
	result, err := CompareCaptures(Capture{}, Capture{BaselineBefore: &baseline}, from, from.Add(30*time.Minute))
	if err != nil || !result.Inconclusive || result.Parity || len(result.Uncovered) == 0 {
		t.Fatalf("report=%+v err=%v", result, err)
	}
}

func TestCompareLegacyReceiptRowsAreInconclusive(t *testing.T) {
	from := time.Date(2026, 12, 21, 0, 0, 0, 0, time.UTC)
	baseline := from
	categories := map[string]bool{}
	for _, category := range Categories {
		categories[category] = true
	}
	observations := []Observation{{At: from, Categories: categories}}
	ref := Capture{Observations: observations, LegacyReceipt: true}
	candidate := Capture{BaselineBefore: &baseline, Observations: observations}
	result, err := CompareCaptures(ref, candidate, from, from.Add(30*time.Minute))
	if err != nil || !result.Inconclusive || result.Parity {
		t.Fatalf("report=%+v err=%v", result, err)
	}
}

func TestSourceUsesBaselineFilteredKnownIDs(t *testing.T) {
	baseline := time.Date(2026, 12, 21, 0, 0, 0, 0, time.UTC)
	store := &baselineStore{fakeStore: fakeStore{known: map[string]map[string]struct{}{}}, want: baseline}
	client := &fakeClient{pages: map[string]map[int]Page{"market": {0: {Index: 0, Items: []Item{{NID: "new", Title: "new"}, {NID: "in_window", Title: "candidate"}}}}}, details: map[string]Detail{"new": {NID: "new"}, "in_window": {NID: "in_window"}}}
	source := &SourceCollector{Client: client, Store: store, PageSize: 2, BaselineBefore: &baseline}
	result, err := source.collectCategory(context.Background(), "market", 2)
	if err != nil || !store.called || !store.got.Equal(baseline) || len(result.rows) != 2 {
		t.Fatalf("result=%+v called=%v got=%v err=%v", result, store.called, store.got, err)
	}
}

type baselineStore struct {
	fakeStore
	want   time.Time
	got    time.Time
	called bool
}

func (s *baselineStore) KnownIDsBefore(_ context.Context, _ string, before time.Time) (map[string]struct{}, error) {
	s.called = true
	s.got = before
	return map[string]struct{}{}, nil
}

func TestRequiredPrivilegePreflightNamesWriteAndCaptureColumns(t *testing.T) {
	privileges := RequiredColumnPrivileges()
	if len(privileges["research_reports"]) != 2 || len(privileges["research_report_ingestion_runs"]) != 3 {
		t.Fatalf("privileges=%+v", privileges)
	}
	joined := strings.Join(privileges["research_reports"], ";")
	for _, column := range []string{"published_date", "first_received_at", "symbol_candidates"} {
		if !strings.Contains(joined, column) {
			t.Errorf("required privilege missing %s", column)
		}
	}
}

func TestPrivilegePreflightRejectsMissingGrant(t *testing.T) {
	missing := "first_received_at"
	checks := 0
	err := validateRequiredPrivileges(func(_ string, column, _ string) (bool, error) { checks++; return column != missing, nil }, func(string) (bool, error) { return true, nil })
	if !errors.Is(err, ErrMissingPrivilege) || checks == 0 {
		t.Fatalf("err=%v checks=%d", err, checks)
	}
}

func TestWriterRoleErrorsStaySeparateFromConnectionErrors(t *testing.T) {
	if !errors.Is(classifyRoleSetupError(&dbconn.RoleError{Step: dbconn.SetRole, Err: &pgconn.PgError{Code: "42501"}}), ErrWrongRole) {
		t.Fatal("role permission failure not classified")
	}
	if !errors.Is(classifyRoleSetupError(&dbconn.RoleError{Step: dbconn.SetRole, Err: errors.New("connection reset")}), ErrConnection) {
		t.Fatal("transport failure not classified separately")
	}
}

func TestSourceNextPollMatchesDailyKSTWindow(t *testing.T) {
	source := &SourceCollector{}
	if source.RecoveryWindow() != 30*time.Minute {
		t.Fatalf("recovery window=%s", source.RecoveryWindow())
	}
	cases := []struct{ after, want string }{
		{"2026-11-27T06:59:59+09:00", "2026-11-27T07:00:00+09:00"},
		{"2026-11-27T07:00:00+09:00", "2026-11-27T07:30:00+09:00"},
		{"2026-11-27T19:30:00+09:00", "2026-11-27T20:00:00+09:00"},
		{"2026-11-27T20:00:00+09:00", "2026-11-28T07:00:00+09:00"},
	}
	for _, tc := range cases {
		after, _ := time.Parse(time.RFC3339, tc.after)
		want, _ := time.Parse(time.RFC3339, tc.want)
		if got := source.NextPoll(after); !got.Equal(want) {
			t.Errorf("after=%s got=%s want=%s", tc.after, got.Format(time.RFC3339), tc.want)
		}
	}
}

func TestTransientDetailFailureDoesNotStoreNewerRows(t *testing.T) {
	client := &fakeClient{pages: map[string]map[int]Page{"market": {0: {Index: 0, Count: 3, Items: []Item{{NID: "new", Title: "new"}, {NID: "middle", Title: "middle"}, {NID: "old", Title: "old"}}}}}, details: map[string]Detail{"new": {NID: "new"}, "middle": {NID: "middle"}, "old": {NID: "old"}}, detailFails: map[string]int{"middle": 1}}
	store := &fakeStore{known: map[string]map[string]struct{}{}}
	source := &SourceCollector{Client: client, Store: store}
	_, _, err := source.Poll(context.Background(), nil)
	if err == nil || len(store.reports) != 1 || len(store.reports[0]) != 1 || store.reports[0][0].SourceReportID != "old" {
		t.Fatalf("rows=%v err=%v", store.reports, err)
	}
	_, _, err = source.Poll(context.Background(), nil)
	if err != nil || len(store.reports) != 2 || len(store.reports[1]) != 2 {
		t.Fatalf("retry rows=%v err=%v", store.reports, err)
	}
}

func TestNIDMismatchIsRecordedAndNewestBadItemRetries(t *testing.T) {
	client := &fakeClient{pages: map[string]map[int]Page{"market": {0: {Index: 0, Count: 3, Items: []Item{{NID: "new", Title: "new"}, {NID: "bad", Title: "bad"}, {NID: "old", Title: "old"}}}}}, details: map[string]Detail{"new": {NID: "new"}, "old": {NID: "old"}}, detailMismatch: map[string]bool{"new": true}}
	store := &fakeStore{known: map[string]map[string]struct{}{}}
	source := &SourceCollector{Client: client, Store: store}
	_, _, err := source.Poll(context.Background(), nil)
	if err == nil || len(store.reports) != 1 || len(store.reports[0]) != 1 || store.reports[0][0].SourceReportID != "old" {
		t.Fatalf("rows=%v err=%v", store.reports, err)
	}
	if !strings.Contains(string(store.runs[0].Errors), "market:new") {
		t.Fatalf("errors=%s", store.runs[0].Errors)
	}
}

func TestOptionalMalformedFieldsAndNULArePreservedSafely(t *testing.T) {
	client := &HTTPClient{HTTP: &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
		return response(r, `{"hasNext":false,"index":0,"items":[{"nid":"9","title":"a\u0000b","writeDate":"0000-01-01","itemCode":"bad","goalPrice":"12x"}]}`), nil
	})}, Gate: naverbudget.New(time.Nanosecond)}
	page, err := client.List(context.Background(), "company", 20, 0)
	if err != nil || len(page.Items) != 1 {
		t.Fatalf("page=%+v err=%v", page, err)
	}
	row, err := MapReport("company", page.Items[0], Detail{NID: "9", AttachURL: "javascript:bad"})
	if err != nil || row.Title != "ab" || row.PublishedDate != nil || len(row.SymbolCandidates) != 0 || row.PDFURL != nil || !strings.Contains(ptrValue(row.DetailSubtitle), "goal_price_reason=unparsed") || !strings.Contains(ptrValue(row.DetailSubtitle), "attach_url=javascript:bad") {
		t.Fatalf("row=%+v err=%v", row, err)
	}
}

func TestHTMLStripKeepsLiteralLessThanAndSeparatesEntities(t *testing.T) {
	for input, want := range map[string]string{"개선 -&gt; 주가": "개선 -> 주가", "PER < 10배, 매수": "PER < 10배, 매수"} {
		row, err := MapReport("market", Item{NID: "1", Content: input}, Detail{NID: "1"})
		if err != nil || row.SummaryText != want {
			t.Errorf("input %q summary=%q err=%v", input, row.SummaryText, err)
		}
	}
}

func TestCompareRequiresOnlyScheduledSlots(t *testing.T) {
	loc := time.FixedZone("KST", 9*60*60)
	from := time.Date(2026, 12, 21, 6, 30, 0, 0, loc)
	to := time.Date(2026, 12, 21, 8, 0, 0, 0, loc)
	baseline := from
	categories := map[string]bool{}
	for _, c := range Categories {
		categories[c] = true
	}
	capture := Capture{BaselineBefore: &baseline, Observations: []Observation{{At: time.Date(2026, 12, 21, 7, 0, 0, 0, loc), Categories: categories}, {At: time.Date(2026, 12, 21, 7, 30, 0, 0, loc), Categories: categories}}}
	result, err := CompareCaptures(capture, capture, from, to)
	if err != nil || result.Inconclusive || !result.Parity {
		t.Fatalf("report=%+v err=%v", result, err)
	}
	noSlotFrom := time.Date(2026, 12, 21, 20, 30, 0, 0, loc)
	noSlotCapture := Capture{BaselineBefore: &noSlotFrom, Observations: capture.Observations}
	noSlots, err := CompareCaptures(noSlotCapture, noSlotCapture, noSlotFrom, time.Date(2026, 12, 21, 21, 30, 0, 0, loc))
	if err != nil || !noSlots.Inconclusive || !reflect.DeepEqual(noSlots.Uncovered, []string{"no_scheduled_slots"}) {
		t.Fatalf("report=%+v err=%v", noSlots, err)
	}
}

func TestBacklogBeyondScanCeilingResumesAcrossPolls(t *testing.T) {
	pages := map[int]Page{}
	details := map[string]Detail{}
	items := make([]Item, 0, 2601)
	for id := 2600; id >= 0; id-- {
		nid := strconv.Itoa(id)
		items = append(items, Item{NID: nid, Title: nid})
		if id > 0 {
			details[nid] = Detail{NID: nid}
		}
	}
	for start := 0; start < len(items); start += PageSize {
		end := min(start+PageSize, len(items))
		pageItems := append([]Item(nil), items[start:end]...)
		pages[start/PageSize] = Page{Index: start / PageSize, Count: len(pageItems), Items: pageItems, HasNext: end < len(items)}
	}
	client := &fakeClient{pages: map[string]map[int]Page{"market": pages}, details: details}
	store := &fakeStore{known: map[string]map[string]struct{}{"market": {"0": {}}}}
	source := &SourceCollector{Client: client, Store: store}
	cursor := json.RawMessage(`{}`)
	first, _, err := source.Poll(context.Background(), cursor)
	if err == nil || len(store.reports) != 1 || len(store.reports[0]) != 0 {
		t.Fatalf("initial scan rows=%v cursor=%s err=%v", store.reports, first, err)
	}
	var scanned struct {
		Categories map[string]struct {
			PageIndex int    `json:"page_index"`
			PageSpan  int    `json:"page_span"`
			Mode      string `json:"mode"`
		} `json:"categories"`
	}
	if json.Unmarshal(first, &scanned) != nil || scanned.Categories["market"].PageIndex != MaxListPages || scanned.Categories["market"].PageSpan != MaxListPages-1 || scanned.Categories["market"].Mode != "seek" {
		t.Fatalf("scan cursor=%s parsed=%+v", first, scanned)
	}
	cursor = first
	stored := map[string]int{}
	sawDrain := false
	for polls := 0; polls < 80; polls++ {
		next, _, pollErr := source.Poll(context.Background(), cursor)
		for _, row := range store.reports[len(store.reports)-1] {
			stored[row.SourceReportID]++
		}
		cursor = next
		var state sourceCursor
		if err := json.Unmarshal(next, &state); err != nil {
			t.Fatal(err)
		}
		sawDrain = sawDrain || state.Categories["market"].Mode == "drain"
		if string(next) == `{}` {
			if pollErr != nil || !sawDrain || len(stored) != 2600 {
				t.Fatalf("unique NIDs=%d saw drain=%v cursor=%s err=%v", len(stored), sawDrain, next, pollErr)
			}
			for id := 1; id <= 2600; id++ {
				if count := stored[strconv.Itoa(id)]; count != 1 {
					t.Fatalf("stored NID %d %d times, want 1", id, count)
				}
			}
			return
		}
	}
	t.Fatalf("cursor did not drain: unique NIDs=%d cursor=%s", len(stored), cursor)
}

func TestSourceCollectsConsecutiveListPages(t *testing.T) {
	var indexes []string
	list := map[string]string{
		"0": `{"hasNext":true,"index":0,"items":[{"nid":"7"},{"nid":"6"}]}`,
		"1": `{"hasNext":true,"index":1,"items":[{"nid":"5"},{"nid":"4"}]}`,
		"2": `{"hasNext":false,"index":2,"items":[{"nid":"3"},{"nid":"2"}]}`,
	}
	client := &HTTPClient{HTTP: &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
		path := strings.TrimPrefix(r.URL.Path, strings.TrimPrefix(APIBaseURL, "https://stock.naver.com")+"/")
		if nid, ok := strings.CutPrefix(path, "market/"); ok {
			return response(r, `{"nid":`+strconv.Quote(nid)+`}`), nil
		}
		index := r.URL.Query().Get("index")
		if path == "market" {
			indexes = append(indexes, index)
			if body, ok := list[index]; ok {
				return response(r, body), nil
			}
		}
		return response(r, `{"hasNext":false,"index":`+index+`,"items":[]}`), nil
	})}, Gate: naverbudget.New(time.Nanosecond)}
	store := &fakeStore{known: map[string]map[string]struct{}{"market": {"3": {}}}}
	source := &SourceCollector{Client: client, Store: store, PageSize: 2}
	if _, _, err := source.Poll(context.Background(), nil); err != nil {
		t.Fatal(err)
	}
	if want := []string{"0", "1", "2"}; !reflect.DeepEqual(indexes, want) {
		t.Fatalf("list indexes=%v, want %v", indexes, want)
	}
	var stored []string
	for _, row := range store.reports[0] {
		stored = append(stored, row.SourceReportID)
	}
	if want := []string{"4", "5", "6", "7"}; !reflect.DeepEqual(stored, want) {
		t.Fatalf("stored NIDs=%v, want %v", stored, want)
	}
}

func TestLegacyRowCursorRestartsAtPageZero(t *testing.T) {
	for _, mode := range []string{"seek", "drain"} {
		t.Run(mode, func(t *testing.T) {
			client := &fakeClient{
				pages: map[string]map[int]Page{"market": {0: {
					Index: 0, Items: []Item{{NID: "2"}, {NID: "1"}},
				}}},
				details: map[string]Detail{"2": {NID: "2"}},
			}
			store := &fakeStore{known: map[string]map[string]struct{}{"market": {"1": {}}}}
			source := &SourceCollector{Client: client, Store: store}
			cursor := json.RawMessage(`{"categories":{"market":{"offset":180,"mode":"` + mode + `","span":180}}}`)
			next, _, err := source.Poll(context.Background(), cursor)
			if err != nil || len(client.calls) == 0 || client.calls[0] != "list:market:"+string(rune(0)) {
				t.Fatalf("calls=%q err=%v", client.calls, err)
			}
			if string(next) != `{}` || len(store.reports[0]) != 1 || store.reports[0][0].SourceReportID != "2" {
				t.Fatalf("cursor=%s reports=%v", next, store.reports)
			}
		})
	}
}

func TestGoalPriceReasonInSymbolCandidates(t *testing.T) {
	for _, tc := range []struct {
		price  string
		reason string
	}{
		{price: "78000.500", reason: `null`},
		{reason: `"not_provided"`},
	} {
		row, err := MapReport("company", Item{NID: "42", ItemCode: "005930"}, Detail{NID: "42", GoalPrice: tc.price})
		if err != nil {
			t.Fatal(err)
		}
		var candidates []map[string]json.RawMessage
		if err := json.Unmarshal(row.SymbolCandidates, &candidates); err != nil {
			t.Fatal(err)
		}
		if len(candidates) != 1 || string(candidates[0]["goal_price_reason"]) != tc.reason {
			t.Fatalf("goal price %q: candidates=%s, want reason %s", tc.price, row.SymbolCandidates, tc.reason)
		}
	}
}

func TestBacklogResumesAfterSeekAndDrainEdges(t *testing.T) {
	for _, tc := range []struct {
		name     string
		tail     int
		arrivals int
	}{
		{name: "boundary_at_start_of_seek_window"},
		{name: "short_seek_tail", tail: 50},
		{name: "new_reports_shift_drain_boundary", tail: 600, arrivals: 2 * PageSize},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client := &fakeClient{pages: map[string]map[int]Page{}, details: map[string]Detail{}}
			setNewest := func(newest int) {
				pages := make(map[int]Page)
				for id := newest; id >= 0; id-- {
					index := (newest - id) / PageSize
					nid := strconv.Itoa(id)
					page := pages[index]
					page.Index = index
					page.HasNext = id > 0
					page.Items = append(page.Items, Item{NID: nid})
					pages[index] = page
					client.details[nid] = Detail{NID: nid}
				}
				client.pages["market"] = pages
			}
			newest := MaxListPages*PageSize + tc.tail
			setNewest(newest)
			store := &fakeStore{known: map[string]map[string]struct{}{"market": {"0": {}}}}
			source := &SourceCollector{Client: client, Store: store}

			var cursor json.RawMessage
			arrivals := tc.arrivals
			for range 80 {
				next, _, err := source.Poll(context.Background(), cursor)
				var state sourceCursor
				if decodeErr := json.Unmarshal(next, &state); decodeErr != nil {
					t.Fatal(decodeErr)
				}
				market := state.Categories["market"]
				if arrivals > 0 && market.Mode == "drain" && market.PageIndex == 1 {
					newest += arrivals
					setNewest(newest)
					arrivals = 0
				}
				if string(next) == `{}` {
					if err != nil || arrivals != 0 {
						t.Fatalf("finished with err=%v, arrivals still pending=%d", err, arrivals)
					}
					stored := make(map[string]int)
					for _, batch := range store.reports {
						for _, row := range batch {
							stored[row.SourceReportID]++
						}
					}
					if len(stored) != newest {
						t.Fatalf("stored %d distinct reports, want %d", len(stored), newest)
					}
					for id := 1; id <= newest; id++ {
						if n := stored[strconv.Itoa(id)]; n != 1 {
							t.Fatalf("stored NID %d %d times, want once", id, n)
						}
					}
					return
				}
				cursor = next
				client.calls = nil
			}
			t.Fatalf("cursor did not drain: %s", cursor)
		})
	}
}
