package tosschart

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/url"
	"os"
	"testing"
	"time"

	"github.com/mgh3326/fillwire/internal/marketminute"
	"github.com/mgh3326/fillwire/internal/sourcepool"
)

type roundTrip func(*http.Request) (*http.Response, error)

func (f roundTrip) RoundTrip(request *http.Request) (*http.Response, error) { return f(request) }

func calendar(t *testing.T) *marketminute.Calendar {
	c, err := marketminute.LoadCalendar([]byte(`{}`))
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func TestNewRefusesEveryPoolButUSRegular(t *testing.T) {
	for _, pool := range []sourcepool.Pool{sourcepool.PoolKRXRegular, sourcepool.PoolNXT, sourcepool.PoolUSDay} {
		if _, err := New(Source{}, pool); !errors.Is(err, ErrPool) {
			t.Errorf("New(%s) err = %v, want ErrPool", pool, err)
		}
	}
	source, err := New(Source{}, sourcepool.PoolUSRegular)
	if err != nil {
		t.Fatal(err)
	}
	if pools := source.Pools(); len(pools) != 1 || pools[0] != sourcepool.PoolUSRegular {
		t.Fatalf("Pools = %v", pools)
	}
	kr := sourcepool.Item{Pool: sourcepool.PoolKRXRegular, Symbol: "005930", Venue: "KRX", From: time.Unix(0, 0), To: time.Unix(60, 0)}
	source.Enabled = true
	if result := source.Fetch(context.Background(), kr); !errors.Is(result.Err, ErrPool) {
		t.Fatalf("a KR item: %+v", result)
	}
}

func TestFetchReadsTheSpecExampleAsEndLabelledBars(t *testing.T) {
	data, err := os.ReadFile("testdata/candles_1m_spec_example.json")
	if err != nil {
		t.Fatal(err)
	}
	var queries []url.Values
	var paths []string
	source, _ := New(Source{Enabled: true, Calendar: calendar(t), Token: func(context.Context) (string, error) { return "toss-token", nil },
		Clock: func() time.Time { return time.Date(2026, 3, 25, 1, 0, len(queries), 0, time.UTC) },
		HTTP: &http.Client{Transport: roundTrip(func(request *http.Request) (*http.Response, error) {
			queries, paths = append(queries, request.URL.Query()), append(paths, request.URL.Scheme+"://"+request.URL.Host+request.URL.Path)
			if request.Header.Get("Authorization") != "Bearer toss-token" {
				t.Fatalf("auth header %q", request.Header.Get("Authorization"))
			}
			return &http.Response{StatusCode: 200, Body: io.NopCloser(bytes.NewReader(data)), Request: request}, nil
		})}})
	item := sourcepool.Item{Pool: sourcepool.PoolUSRegular, Symbol: "AAPL", Venue: "NASD",
		From: time.Date(2026, 3, 25, 0, 0, 0, 0, time.UTC), To: time.Date(2026, 3, 25, 1, 0, 0, 0, time.UTC)}
	result := source.Fetch(context.Background(), item)
	if result.Err != nil {
		t.Fatal(result.Err)
	}
	if paths[0] != "https://openapi.tossinvest.com/api/v1/candles" {
		t.Fatalf("path %s", paths[0])
	}
	query := queries[0]
	if query.Get("symbol") != "AAPL" || query.Get("interval") != "1m" || query.Get("adjusted") != "false" || query.Get("before") != "2026-03-25T01:00:00Z" || query.Get("count") != "200" {
		t.Fatalf("query %v", query)
	}
	// nextBefore is followed while the page reaches past From.
	if len(queries) < 2 || queries[1].Get("before") != "2026-03-25T09:31:00+09:00" {
		t.Fatalf("pagination queries %v", queries)
	}
	if len(result.Bars) != 2 {
		t.Fatalf("bars %+v", result.Bars)
	}
	// 09:32 KST end = 00:31Z start.
	last := result.Bars[1]
	if !last.TimeUTC.Equal(time.Date(2026, 3, 25, 0, 31, 0, 0, time.UTC)) || last.Close != "72050" || last.Volume != "15200" || last.Source != sourcepool.SourceToss || !last.ReceivedAt.Equal(time.Date(2026, 3, 25, 1, 0, 1, 0, time.UTC)) {
		t.Fatalf("last bar %+v", last)
	}
}

func TestRefusedSymbolsAndDisabledSourceSendNothing(t *testing.T) {
	reads := 0
	source, _ := New(Source{Calendar: calendar(t), Token: func(context.Context) (string, error) { reads++; return "t", nil },
		HTTP: &http.Client{Transport: roundTrip(func(*http.Request) (*http.Response, error) { t.Fatal("request sent"); return nil, nil })}})
	item := sourcepool.Item{Pool: sourcepool.PoolUSRegular, Symbol: "AAPL", Venue: "NASD", From: time.Unix(0, 0), To: time.Unix(60, 0)}
	if result := source.Fetch(context.Background(), item); !errors.Is(result.Err, ErrDisabled) {
		t.Fatalf("disabled: %+v", result)
	}
	source.Enabled = true
	for _, symbol := range []string{"..", "AAPL/../x", "A&B=1", ""} {
		item.Symbol = symbol
		if result := source.Fetch(context.Background(), item); !errors.Is(result.Err, ErrSymbol) {
			t.Errorf("symbol %q: %+v", symbol, result)
		}
	}
	if reads != 0 {
		t.Fatal("a refused read took a token")
	}
}

func TestAWindowEndingInsideAMinuteStillReadsThatMinutesBar(t *testing.T) {
	var befores []string
	source, _ := New(Source{Enabled: true, Calendar: calendar(t), MaxPages: 1, Token: func(context.Context) (string, error) { return "t", nil },
		Clock: func() time.Time { return time.Date(2026, 11, 30, 21, 0, 0, 0, time.UTC) },
		HTTP: &http.Client{Transport: roundTrip(func(request *http.Request) (*http.Response, error) {
			befores = append(befores, request.URL.Query().Get("before"))
			body := `{"result":{"candles":[{"timestamp":"2026-11-30T20:01:00Z","openPrice":"1","highPrice":"1","lowPrice":"1","closePrice":"1","volume":"1","currency":"USD"}],"nextBefore":null}}`
			return &http.Response{StatusCode: 200, Body: io.NopCloser(bytes.NewReader([]byte(body))), Request: request}, nil
		})}})
	// The bar starting 20:00 UTC (15:00 ET) belongs to a window ending 20:00:30.
	item := sourcepool.Item{Pool: sourcepool.PoolUSRegular, Symbol: "AAPL", Venue: "NASD",
		From: time.Date(2026, 11, 30, 19, 0, 0, 0, time.UTC), To: time.Date(2026, 11, 30, 20, 0, 30, 0, time.UTC)}
	result := source.Fetch(context.Background(), item)
	if result.Err != nil {
		t.Fatal(result.Err)
	}
	if befores[0] != "2026-11-30T20:01:00Z" {
		t.Fatalf("before = %q, want the cursor rounded up to 20:01", befores[0])
	}
	if len(result.Bars) != 1 || !result.Bars[0].TimeUTC.Equal(time.Date(2026, 11, 30, 20, 0, 0, 0, time.UTC)) {
		t.Fatalf("bars %+v, want the 20:00 bar", result.Bars)
	}
}
