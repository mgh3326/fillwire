package marketevents

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

type benzingaRoundTrip func(*http.Request) (*http.Response, error)

func (f benzingaRoundTrip) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func bzResponse(code int, body []byte) *http.Response {
	return &http.Response{StatusCode: code, Header: http.Header{"Content-Type": {"application/json"}}, Body: io.NopCloser(bytes.NewReader(body))}
}

func bzDecode(t *testing.T, raw []byte, target any) {
	t.Helper()
	d := json.NewDecoder(bytes.NewReader(raw))
	d.UseNumber()
	if err := d.Decode(target); err != nil {
		t.Fatal(err)
	}
}

func TestBenzingaATFixtureParity(t *testing.T) {
	root := "testdata/benzinga_calendars"
	read := func(file string) []byte {
		t.Helper()
		raw, err := os.ReadFile(filepath.Join(root, file))
		if err != nil {
			t.Fatal(err)
		}
		return raw
	}
	var oracle map[string]struct {
		Category string
		Rows     []map[string]any
	}
	bzDecode(t, read("at_parity.json"), &oracle)
	normalized := 0
	excluded := 0
	observed := time.Date(2026, 12, 21, 21, 0, 0, 0, time.UTC)
	for file, want := range oracle {
		t.Run(file, func(t *testing.T) {
			client := BenzingaClient{Key: "fixture-credential", Transport: benzingaRoundTrip(func(r *http.Request) (*http.Response, error) {
				if r.URL.Query().Get("page") == "0" {
					return bzResponse(200, read(file)), nil
				}
				return bzResponse(200, []byte("[]")), nil
			})}
			rows, err := client.Fetch(context.Background(), want.Category, observed, observed, "AAPL")
			if err != nil {
				t.Fatal(err)
			}
			if len(rows) != len(want.Rows) {
				t.Fatalf("rows=%d want %d", len(rows), len(want.Rows))
			}
			for i, row := range rows {
				got := normalizeBenzinga(want.Category, row, observed)
				if want.Rows[i] == nil {
					if got != nil {
						t.Errorf("row %d should be excluded", i)
					}
					excluded++
					continue
				}
				if got == nil {
					t.Fatalf("row %d should normalize", i)
				}
				for k := range got.Values {
					v := &got.Values[k]
					v.Actual, v.Forecast, v.Previous = numericValue(v.Actual), numericValue(v.Forecast), numericValue(v.Previous)
					v.Surprise, v.SurprisePct = numericValue(v.Surprise), numericValue(v.SurprisePct)
				}
				raw, err := json.Marshal(got)
				if err != nil {
					t.Fatal(err)
				}
				var fields map[string]any
				bzDecode(t, raw, &fields)
				for k, v := range want.Rows[i] {
					if !equalField(v, fields[k]) {
						t.Errorf("row %d %s: got %v want %v", i, k, fields[k], v)
					}
				}
				for k := range fields {
					if _, ok := want.Rows[i][k]; !ok {
						t.Errorf("row %d unexpected field %s", i, k)
					}
				}
				normalized++
			}
		})
	}
	t.Logf("AT fixture parity: %d fixtures, %d normalized rows, %d excluded rows", len(oracle), normalized, excluded)
}

func TestBenzingaPagination(t *testing.T) {
	repeat := func(n int) string { return "[" + strings.TrimSuffix(strings.Repeat(`{"id":1},`, n), ",") + "]" }
	for _, tc := range []struct {
		name, category string
		pages          []string
		codes          []int
		rows           int
		fail           bool
	}{
		{"calendar requires empty page", "earnings", []string{`{"earnings":[{}]}`, `{"earnings":[{}]}`, "[]"}, nil, 2, false},
		{"short news terminates", "wiim", []string{repeat(25), repeat(24)}, nil, 49, false},
		{"full news at cap fails", "wiim", []string{repeat(25)}, nil, 0, true},
		{"calendar at cap fails", "earnings", []string{`{"earnings":[{}]}`}, nil, 0, true},
		{"404 no data ends page", "earnings", []string{`{"earnings":[{}]}`, `{"ok":false,"errors":[{"code":"no_data_found"}]}`}, []int{200, 404}, 1, false},
		{"404 mixed errors fails", "earnings", []string{`{"ok":false,"errors":[{"code":"no_data_found"},{"code":"other"}]}`}, []int{404}, 0, true},
		{"ok false fails", "earnings", []string{`{"ok":false,"earnings":[]}`}, nil, 0, true},
		{"non-object row fails", "earnings", []string{`{"earnings":[null]}`}, nil, 0, true},
		{"missing row list fails", "earnings", []string{`{"data":[]}`}, nil, 0, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calls := 0
			client := BenzingaClient{Key: "fixture-credential", maxPages: len(tc.pages), Transport: benzingaRoundTrip(func(r *http.Request) (*http.Response, error) {
				if r.URL.Query().Get("page") != strconv.Itoa(calls) || r.URL.Query().Get("token") != "fixture-credential" || r.Header.Get("Authorization") != "" {
					t.Fatal("incorrect paging or authentication")
				}
				code := 200
				if tc.codes != nil {
					code = tc.codes[calls]
				}
				body := tc.pages[calls]
				calls++
				return bzResponse(code, []byte(body)), nil
			})}
			day := time.Now()
			got, err := client.Fetch(context.Background(), tc.category, day, day, "")
			if (err != nil) != tc.fail || len(got) != tc.rows || calls != len(tc.pages) {
				t.Fatalf("calls=%d rows=%d err=%v", calls, len(got), err)
			}
		})
	}
}

func TestBenzingaTransportAndPayloadKeepTokenPrivate(t *testing.T) {
	const secret = "private/example+token"
	client := BenzingaClient{Key: secret, Transport: benzingaRoundTrip(func(r *http.Request) (*http.Response, error) {
		return nil, errors.New(r.URL.String())
	})}
	day := time.Now()
	if _, err := client.Fetch(context.Background(), "wiim", day, day, ""); err == nil || err.Error() != "Benzinga request failed" {
		t.Fatal("transport error was not sanitized")
	}
	client.Transport = benzingaRoundTrip(func(r *http.Request) (*http.Response, error) {
		raw, _ := json.Marshal([]map[string]any{{"title": secret, "url": r.URL.String()}})
		return bzResponse(200, raw), nil
	})
	rows, err := client.Fetch(context.Background(), "wiim", day, day, "")
	if err != nil || len(rows) != 1 {
		t.Fatal("fixture not returned")
	}
	if rows[0]["title"] != "[REDACTED]" || strings.Contains(fmt.Sprint(rows[0]["url"]), "private") {
		t.Fatal("credential survived payload sanitization")
	}
}

type benzingaFakeStore struct {
	done  map[string]bool
	reads int
	saved []Partition
	skip  []bool
}

func (s *benzingaFakeStore) BenzingaSucceeded(_ context.Context, _, _, _ string) (map[string]bool, error) {
	s.reads++
	return s.done, nil
}
func (s *benzingaFakeStore) Save(_ context.Context, source string, p Partition, skip bool) error {
	if source != Benzinga {
		return errors.New("incorrect source")
	}
	s.saved = append(s.saved, p)
	s.skip = append(s.skip, skip)
	return nil
}

func TestBenzingaSlotsAndPartitionReplay(t *testing.T) {
	source := BenzingaSource{}
	for _, pair := range [][2]string{
		{"2026-03-06T21:30:00Z", "2026-03-09T11:30:00Z"},
		{"2026-11-02T12:30:00Z", "2026-11-02T14:00:00Z"},
		{"2026-11-02T21:00:00Z", "2026-11-02T21:30:00Z"},
	} {
		after, _ := time.Parse(time.RFC3339, pair[0])
		if got := source.NextPoll(after).UTC().Format(time.RFC3339); got != pair[1] {
			t.Errorf("next after %s = %s, want %s", pair[0], got, pair[1])
		}
	}
	slot, _ := time.Parse(time.RFC3339, "2026-11-02T12:30:00Z")
	store := &benzingaFakeStore{done: map[string]bool{"2026-10-30": true}}
	source.Writer = store
	calls := 0
	source.Fetch = func(_ context.Context, category string, from, to time.Time, symbols string) ([]map[string]any, error) {
		calls++
		wantFrom := map[string]string{"congress_trade": "2026-09-30", "earnings": "2026-10-31"}[category]
		if from.Format(time.DateOnly) != wantFrom || to.Format(time.DateOnly) != "2026-11-09" || symbols != "" {
			t.Errorf("%s: incorrect request window", category)
		}
		return nil, nil
	}
	capture, err := source.Collect(context.Background(), slot, BenzingaOptions{Categories: "congress_trade,earnings,short_interest"})
	if err != nil || len(capture.Partitions) != 60 || calls != 2 || store.reads != 3 {
		t.Fatalf("partitions=%d calls=%d reads=%d err=%v", len(capture.Partitions), calls, store.reads, err)
	}
	for i, p := range store.saved {
		want := "succeeded"
		if p.Category == "short_interest" {
			want = "pending"
		}
		if p.Status != want || !store.skip[i] {
			t.Fatalf("unexpected partition result %+v", p)
		}
	}
	source.Fetch = func(_ context.Context, category string, from, to time.Time, _ string) ([]map[string]any, error) {
		if from.Format(time.DateOnly) != "2026-10-30" {
			t.Error("force skipped succeeded day")
		}
		return nil, errors.New("Benzinga page cap reached")
	}
	capture, err = source.Collect(context.Background(), slot, BenzingaOptions{Categories: "earnings", Force: true})
	if err == nil || len(capture.Partitions) != 11 || store.reads != 3 {
		t.Fatalf("failed replay: partitions=%d reads=%d err=%v", len(capture.Partitions), store.reads, err)
	}
	for _, p := range capture.Partitions {
		if p.Status != "failed" || p.Error != "pagination_cap" || len(p.BenzingaEvents) != 0 {
			t.Errorf("truncated page completed a partition: %+v", p)
		}
	}
}

type benzingaRow func(...any) error

func (r benzingaRow) Scan(args ...any) error { return r(args...) }

type benzingaFakeTx struct {
	revisions []string
	events    int
	values    []string
	conflict  bool
}

func (f *benzingaFakeTx) QueryRow(_ context.Context, q string, args ...any) pgx.Row {
	return benzingaRow(func(out ...any) error {
		switch {
		case strings.Contains(q, "SELECT revision_seq,content_hash"):
			n := len(f.revisions)
			if n == 0 {
				return pgx.ErrNoRows
			}
			*out[0].(*int) = n
			*out[1].(*string) = f.revisions[n-1]
		case strings.Contains(q, "INSERT INTO public.market_events"):
			f.events++
			*out[0].(*int64) = 1
		default:
			return errors.New("unexpected query")
		}
		return nil
	})
}

func (f *benzingaFakeTx) Exec(_ context.Context, q string, args ...any) (pgconn.CommandTag, error) {
	switch {
	case strings.Contains(q, "INSERT INTO public.market_event_revisions"):
		if f.conflict {
			return pgconn.NewCommandTag("INSERT 0 0"), nil
		}
		if args[2].(int) != len(f.revisions)+1 {
			return pgconn.CommandTag{}, errors.New("incorrect revision sequence")
		}
		f.revisions = append(f.revisions, args[3].(string))
	case strings.Contains(q, "DELETE FROM public.market_event_values"):
		f.values = append(f.values, args[2].([]string)...)
	case strings.Contains(q, "INSERT INTO public.market_event_values"):
	default:
		return pgconn.CommandTag{}, errors.New("unexpected exec")
	}
	return pgconn.NewCommandTag("INSERT 0 1"), nil
}

func TestBenzingaAppendOnlyRevisionsAndPeriodReplacement(t *testing.T) {
	tx := &benzingaFakeTx{}
	create := func(period string) BenzingaEvent {
		return *normalizeBenzinga("earnings", map[string]any{"id": "same", "date": "2026-12-21", "ticker": "AAPL", "period": period, "eps": "1"}, time.Now())
	}
	a, b := create("Q1"), create("Q2")
	if err := saveBenzingaEvents(context.Background(), tx, []BenzingaEvent{a, a, b, a}); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(tx.revisions, []string{a.Hash, b.Hash, a.Hash}) || tx.events != 3 || !reflect.DeepEqual(tx.values, []string{"Q1", "Q2", "Q1"}) {
		t.Fatalf("revisions=%d updates=%d replacement periods=%v", len(tx.revisions), tx.events, tx.values)
	}
	tx.conflict = true
	if err := saveBenzingaEvents(context.Background(), tx, []BenzingaEvent{b}); err == nil || tx.events != 3 {
		t.Fatal("a lost revision race updated the current event")
	}
}

func TestBenzingaGuardRequiresActiveSourceAndAllGrants(t *testing.T) {
	for _, fail := range []string{"", "market_event_revisions", "delete", "guard"} {
		t.Run("gate_"+fail, func(t *testing.T) {
			query := func(_ context.Context, sql string, args ...any) pgx.Row {
				return benzingaRow(func(out ...any) error {
					if strings.Contains(sql, "pg_trigger") {
						guard := strings.Replace(dailyGuard(), "'finnhub'", "'finnhub','benzinga'", 1)
						if fail == "guard" {
							guard = dailyGuard() + " -- 'benzinga'"
						}
						*out[0].(*string) = guard
					} else if strings.Contains(sql, "'DELETE'") {
						*out[0].(*bool) = fail != "delete"
					} else {
						*out[0].(*bool) = args[0] != "public."+fail
					}
					return nil
				})
			}
			err := checkEventWriter(context.Background(), query, benzingaGrants, errBenzingaWriterNotReady, true, Benzinga)
			if (err != nil) != (fail != "") {
				t.Fatalf("gate result: %v", err)
			}
		})
	}
}

func TestBenzingaWIIMTagsAndEveningDate(t *testing.T) {
	row := map[string]any{"title": "movers", "created": "Mon, 21 Dec 2026 22:15:00 -0500",
		"stocks": []any{"nvda", map[string]any{"name": "BRK/B"}, "BRK-B", nil, "AAPL"}}
	event := normalizeBenzinga("wiim", row, time.Now())
	if event == nil || event.Date != "2026-12-21" || *event.Symbol != "AAPL" ||
		!reflect.DeepEqual(event.Symbols, []string{"AAPL", "BRK.B", "NVDA"}) ||
		event.SourceEventID != "benzinga:wiim:movers:2026-12-21" {
		t.Fatalf("unexpected WIIM normalization: %+v", event)
	}
}

func TestBenzingaAuthorizationTextUsesUnredactedRow(t *testing.T) {
	observed := time.Date(2026, 12, 21, 21, 0, 0, 0, time.UTC)
	title := "Share Repurchase Authorization Of $500M"
	url := "https://www.benzinga.com/news/26/12/1/share-repurchase-authorization-for-500m"
	wiim := normalizeBenzinga("wiim", map[string]any{
		"title": title, "created": "Mon, 21 Dec 2026 10:00:00 -0500", "url": url,
		"token": "fixture-credential",
	}, observed)
	if wiim == nil {
		t.Fatal("WIIM row did not normalize")
	}
	if wiim.Title != title || wiim.URL == nil || *wiim.URL != url ||
		wiim.SourceEventID != "benzinga:wiim:"+title+":2026-12-21" {
		t.Fatalf("ordinary authorization text changed: title=%q url=%v id=%q", wiim.Title, wiim.URL, wiim.SourceEventID)
	}
	if wiim.Payload["token"] != "[REDACTED]" {
		t.Fatalf("stored payload did not redact sensitive token: %v", wiim.Payload["token"])
	}

	company := "Buyback Authorization Holdings"
	rating := normalizeBenzinga("analyst_rating", map[string]any{
		"date": "2026-12-21", "ticker": "AAPL", "name": company, "analyst": "Fixture Research", "url": url,
	}, observed)
	if rating == nil || rating.Company == nil || *rating.Company != company || rating.URL == nil || *rating.URL != url {
		t.Fatalf("ordinary authorization text changed in rating: %+v", rating)
	}
}
