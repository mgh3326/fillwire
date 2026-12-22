package naverdisclosures

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/mgh3326/fillwire/internal/naverbudget"
)

type transportFunc func(*http.Request) (*http.Response, error)

func (f transportFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestRowsMatchATGolden(t *testing.T) {
	fixture, err := os.ReadFile("testdata/naver_disclosure.json")
	if err != nil {
		t.Fatal(err)
	}
	matches := map[dartKey]dartMatch{
		{"2026-12-21", normTitle("분기보고서 (Ａ)")}: {"20261221000123", 1},
		{"2026-12-21", normTitle("주요사항보고서")}:   {"20261221000125", 2},
	}
	received := time.Date(2026, 12, 21, 1, 2, 3, 0, time.UTC)
	client := &HTTPClient{HTTP: &http.Client{Transport: transportFunc(func(r *http.Request) (*http.Response, error) {
		if r.Method != "GET" || r.URL.String() != "https://m.stock.naver.com/api/stock/005930/disclosure?page=1&pageSize=20" {
			t.Fatalf("unexpected request %s %s", r.Method, r.URL)
		}
		return &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": {"application/json; charset=utf-8"}}, Body: io.NopCloser(bytes.NewReader(fixture))}, nil
	})}}
	rows, err := client.Page(t.Context(), "005930", 1)
	if err != nil {
		t.Fatal(err)
	}
	var got []map[string]any
	for _, row := range rows {
		d, err := Parse("005930", row)
		if err != nil {
			t.Fatal(err)
		}
		got = append(got, eventRow(Event{Disclosure: d, ReceivedAt: received, Raw: row}, matches))
		if _, ok := row["dart_rcept_no"]; ok {
			t.Fatal("normalizer changed provider payload")
		}
	}
	encoded, err := json.Marshal(got)
	if err != nil {
		t.Fatal(err)
	}
	expected, err := os.ReadFile("testdata/at_golden.json")
	if err != nil {
		t.Fatal(err)
	}
	decode := func(data []byte) []map[string]any {
		t.Helper()
		decoder := json.NewDecoder(bytes.NewReader(data))
		decoder.UseNumber()
		var result []map[string]any
		if err := decoder.Decode(&result); err != nil {
			t.Fatal(err)
		}
		return result
	}
	if !reflect.DeepEqual(decode(encoded), decode(expected)) {
		t.Fatalf("Go rows %s\nAT rows %s", encoded, expected)
	}
}

func TestRejectsInvalidProviderResponses(t *testing.T) {
	for _, tc := range []struct {
		name, media, body string
		status            int
	}{
		{"redirect", "application/json", "[]", 302},
		{"not exact JSON", "application/jsonp", "[]", 200},
		{"not array", "application/json", `{"items":[]}`, 200},
		{"null list", "application/json", "null", 200},
		{"nonobject row", "application/json", "[4]", 200},
		{"trailing data", "application/json", "[] []", 200},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calls := 0
			client := &HTTPClient{Gate: naverbudget.New(time.Nanosecond), HTTP: &http.Client{
				Transport: transportFunc(func(r *http.Request) (*http.Response, error) {
					calls++
					return &http.Response{StatusCode: tc.status,
						Header: http.Header{"Content-Type": {tc.media}, "Location": {"https://example.invalid"}},
						Body:   io.NopCloser(strings.NewReader(tc.body))}, nil
				}),
			}}
			if _, err := client.Page(t.Context(), "005930", 1); err == nil || calls != 1 {
				t.Fatalf("err=%v calls=%d", err, calls)
			}
			if _, err := client.Page(t.Context(), "../bad", 1); err == nil || calls != 1 {
				t.Fatalf("unsafe symbol: err=%v calls=%d", err, calls)
			}
		})
	}
}

type dartFixtureTx struct{ pgx.Tx }

func (dartFixtureTx) Query(context.Context, string, ...any) (pgx.Rows, error) {
	return &dartFixtureRows{}, nil
}

type dartFixtureRows struct {
	pgx.Rows
	i int
}

func (r *dartFixtureRows) Close()     {}
func (r *dartFixtureRows) Err() error { return nil }
func (r *dartFixtureRows) Next() bool { r.i++; return r.i <= 2 }
func (r *dartFixtureRows) Scan(dest ...any) error {
	*dest[0].(*time.Time) = time.Date(2026, 12, 21, 0, 0, 0, 0, time.UTC)
	if r.i == 1 {
		*dest[1].(**string) = new("20261221000123")
	} else {
		*dest[1].(**string) = nil
	}
	*dest[2].(*string) = "분기보고서 (Ａ)"
	return nil
}

func TestDARTLookupIgnoresUnkeyedMatch(t *testing.T) {
	matches, err := readDART(t.Context(), dartFixtureTx{}, "005930", nil)
	if err != nil {
		t.Fatal(err)
	}
	event := Event{Disclosure: Disclosure{Symbol: "005930", Title: "분기보고서　(A)", ProviderAt: monday}}
	raw := eventRow(event, matches)["raw_payload_json"].(map[string]any)
	if raw["dart_rcept_no"] != "20261221000123" {
		t.Fatalf("payload=%+v", raw)
	}
}
