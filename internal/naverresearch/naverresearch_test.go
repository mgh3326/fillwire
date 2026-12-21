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

	"github.com/jackc/pgx/v5/pgconn"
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

func TestHTTPClientUsesOffsetIndexAndAcceptsFlatDetail(t *testing.T) {
	var urls []string
	httpClient := &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
		urls = append(urls, r.URL.String())
		if strings.Contains(r.URL.Path, "/company/42") {
			return response(r, `{"nid":"42","goalPrice":"10.5"}`), nil
		}
		return response(r, `{"hasNext":false,"index":20,"size":20,"totalCount":21,"items":[{"nid":"42","title":"x","writeDate":"2026-11-27"}]}`), nil
	})}
	c := &HTTPClient{HTTP: httpClient, Gate: naverbudget.New(time.Nanosecond)}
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

func TestHTTPListSkipsMalformedItemsAndAcceptsMissingOptionalCounts(t *testing.T) {
	client := &HTTPClient{HTTP: &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
		return response(r, `{"hasNext":false,"index":0,"items":[{"nid":"1","title":42},{"nid":"2","title":"usable"}]}`), nil
	})}, Gate: naverbudget.New(time.Nanosecond)}
	page, err := client.List(context.Background(), "market", 20, 0)
	if err != nil || page.Count != 2 || len(page.Items) != 1 || page.Items[0].NID != "2" || len(page.Errors) != 1 || page.Errors[0] != "invalid_list_item" {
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
	if !partial || preview == nil {
		t.Fatalf("preview=%+v partial=%v", preview, partial)
	}
	var market categoryResult
	for _, result := range preview.Categories {
		if result.Category == "market" {
			market = result
			break
		}
	}
	if !market.Truncated || market.Error != "page_cap" || market.Pages != MaxPages || market.Reports != MaxPages {
		t.Fatalf("market=%+v", market)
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

func TestFixtureCaptureParityOverWindow(t *testing.T) {
	item := Item{NID: "50001", Title: "시장 전략", Content: "시장 요약", WriteDate: "2026-11-27", ItemCode: "005930", GoalPrice: "78000.50"}
	report, err := MapReport("market", item, Detail{NID: "50001", GoalPrice: "78000.50"})
	if err != nil {
		t.Fatal(err)
	}
	observed := time.Date(2026, 11, 27, 1, 0, 0, 0, time.UTC)
	from, to := observed.Add(-time.Hour), observed.Add(time.Hour)
	baseline := from
	categories := map[string]bool{}
	for _, category := range Categories {
		categories[category] = true
	}
	capture := Capture{Rows: []CapturedRow{{ReceivedAt: observed, Report: report}}, BaselineBefore: &baseline, Observations: []Observation{{At: from, Categories: categories}, {At: from.Add(30 * time.Minute), Categories: categories}, {At: from.Add(time.Hour), Categories: categories}, {At: from.Add(90 * time.Minute), Categories: categories}}}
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

func TestCappedCategoryIsNotWrittenUntilBoundaryIsReached(t *testing.T) {
	pages := map[int]Page{}
	details := map[string]Detail{}
	for i := 0; i < 6; i++ {
		id := string(rune('1' + i))
		pages[i] = Page{Index: i, Items: []Item{{NID: id, Title: id}}, HasNext: i < 5}
		details[id] = Detail{NID: id}
	}
	client := &fakeClient{pages: map[string]map[int]Page{"market": pages}, details: details}
	store := &fakeStore{known: map[string]map[string]struct{}{}}
	source := &SourceCollector{Client: client, Store: store, PageSize: 1}
	cursor, _, err := source.Poll(context.Background(), json.RawMessage(`{}`))
	if err == nil {
		t.Fatal("page cap not reported")
	}
	if len(store.reports) != 1 || len(store.reports[0]) != 0 {
		t.Fatalf("partial capped rows were written: %+v", store.reports)
	}
	if string(cursor) != `{"market":10}` {
		t.Fatalf("cursor=%s", cursor)
	}
	_, _, err = source.Poll(context.Background(), cursor)
	if err != nil {
		t.Fatal(err)
	}
	if len(store.reports) != 2 || len(store.reports[1]) != 6 {
		t.Fatalf("complete rows=%+v", store.reports)
	}
}

func TestSourceIngestsUsableRowsAroundMalformedItem(t *testing.T) {
	client := &fakeClient{pages: map[string]map[int]Page{"market": {0: {Index: 0, Count: 3, Errors: []string{"invalid_title"}, Items: []Item{{NID: "bad", ItemCode: "invalid"}, {NID: "good", Title: "good"}}}}}, details: map[string]Detail{"bad": {NID: "bad"}, "good": {NID: "good"}}}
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
	if err != nil || !strings.Contains(string(row.SymbolCandidates), `"goal_price_reason":"invalid_format"`) {
		t.Fatalf("row=%+v err=%v", row, err)
	}
}

func TestPreviewCursorExpandsCappedCategoryOnNextCapture(t *testing.T) {
	pages := map[int]Page{}
	details := map[string]Detail{}
	for i := 0; i < 6; i++ {
		id := string(rune('1' + i))
		pages[i] = Page{Index: i, Items: []Item{{NID: id}}, HasNext: i < 5}
		details[id] = Detail{NID: id}
	}
	source := &SourceCollector{Client: &fakeClient{pages: map[string]map[int]Page{"market": pages}, details: details}, Store: &fakeStore{known: map[string]map[string]struct{}{}}, PageSize: 1}
	first, partial, cursor := source.PreviewWithCursor(context.Background(), nil)
	if first == nil || !partial || string(cursor) != `{"market":10}` {
		t.Fatalf("preview=%+v partial=%v cursor=%s", first, partial, cursor)
	}
	second, partial, cursor := source.PreviewWithCursor(context.Background(), cursor)
	if second == nil || partial || len(second.Rows) != 6 || string(cursor) != "{}" {
		t.Fatalf("preview=%+v partial=%v cursor=%s", second, partial, cursor)
	}
}

func TestShortPageAdvancesByReturnedItemCount(t *testing.T) {
	client := &fakeClient{pages: map[string]map[int]Page{"market": {0: {Index: 0, Items: []Item{{NID: "a"}}, HasNext: true}, 1: {Index: 1, Items: []Item{{NID: "b"}}}}}, details: map[string]Detail{"a": {NID: "a"}, "b": {NID: "b"}}}
	store := &fakeStore{known: map[string]map[string]struct{}{}}
	_, err := (&SourceCollector{Client: client, Store: store, PageSize: 2}).collectCategory(context.Background(), "market", 2, 5)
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
	result, err := source.collectCategory(context.Background(), "market", 2, MaxPages)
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
	if len(privileges["research_reports"]) != 3 || len(privileges["research_report_ingestion_runs"]) != 3 {
		t.Fatalf("privileges=%+v", privileges)
	}
	joined := strings.Join(privileges["research_reports"], ";")
	for _, column := range []string{"published_date", "first_received_at", "symbol_candidates", "updated_at"} {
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
	if !errors.Is(classifyRoleSetupError(&pgconn.PgError{Code: "42501"}), ErrWrongRole) {
		t.Fatal("role permission failure not classified")
	}
	if !errors.Is(classifyRoleSetupError(errors.New("connection reset")), ErrConnection) {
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
