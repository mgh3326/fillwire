package main

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/mgh3326/fillwire/internal/marketminute"
	"github.com/mgh3326/fillwire/internal/minutebackfill"
)

func TestCryptoPlanNeedsNoCalendarAndCapsTheRate(t *testing.T) {
	opts, err := parse("run", []string{"--market", "crypto", "--symbols", "KRW-XRP,KRW-BTC",
		"--from", "2026-12-12", "--to", "2026-12-13", "--verified", "UPBIT:UPBIT:2017-09-25=probe-1"}, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	names, evidence, err := selected("run", opts)
	if err != nil || !slices.Equal(names, []string{"UPBIT"}) || evidence[minutebackfill.SourceVenue{Source: "UPBIT", Scope: upbit}].OldestDay != "2017-09-25" ||
		*opts.rates["UPBIT"] != 8 {
		t.Fatalf("sources: %v %v %v", names, evidence, err)
	}
	// 2026-12-12 and 13 are a weekend; crypto trades them.
	jobs, err := jobsFor("run", opts, &marketminute.Calendar{}, time.Time{})
	if err != nil || len(jobs) != 4 || jobs[0].Day != "2026-12-12" || jobs[0].Symbol != "KRW-BTC" || jobs[0].Venue != "UPBIT" {
		t.Fatalf("jobs: %+v %v", jobs, err)
	}
	for _, rate := range []string{"10.5", "11", "0", "-1", "NaN"} {
		*opts.rates["UPBIT"] = 8
		if err := run(t.Context(), []string{"probe", "--market", "crypto", "--upbit-rate", rate}, io.Discard, io.Discard, time.Now); err == nil ||
			!strings.Contains(err.Error(), "UPBIT request cap") {
			t.Fatalf("rate %s: %v", rate, err)
		}
	}
	opts.rates["UPBIT"] = new(float64)
	*opts.rates["UPBIT"] = 10
	if _, _, err := selected("run", opts); err != nil {
		t.Fatalf("the cap itself is allowed: %v", err)
	}
	opts.verified = nil
	if _, _, err := selected("run", opts); err == nil {
		t.Fatal("ran without probe evidence")
	}

	for _, args := range [][]string{
		{"--market", "crypto", "--top", "5", "--symbols", "KRW-BTC"},
		{"--market", "kr", "--calendar", "c.json", "--top", "5"},
		{"--market", "crypto", "--top", "-1"},
		{"--market", "crypto"},
		{"--market", "kr", "--symbols", "005930"},
	} {
		if _, err := parse("run", args, io.Discard); err == nil {
			t.Fatalf("accepted %v", args)
		}
	}
}

type upbitRequests func(*http.Request) (*http.Response, error)

func (f upbitRequests) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestCryptoProbeSelectsTopMarketsWithoutCredentials(t *testing.T) {
	var requests []string
	upbitTransport = upbitRequests(func(r *http.Request) (*http.Response, error) {
		if r.URL.Scheme != "https" || r.URL.Host != "api.upbit.com" || r.Header.Get("Authorization") != "" {
			t.Errorf("unexpected request %s", r.URL)
		}
		requests = append(requests, r.URL.Path+" "+r.URL.Query().Get("market"))
		body := `[]`
		switch r.URL.Path {
		case "/v1/market/all":
			body = `[{"market":"KRW-BTC"},{"market":"KRW-XRP"},{"market":"KRW-ETH"},{"market":"BTC-ETH"}]`
		case "/v1/ticker":
			body = `[{"market":"KRW-BTC","acc_trade_price_24h":5},{"market":"KRW-XRP","acc_trade_price_24h":9},` +
				`{"market":"KRW-ETH","acc_trade_price_24h":1}]`
		case "/v1/candles/minutes/1":
			// One bar before the requested day: an empty day with a known depth.
			body = `[{"market":"` + r.URL.Query().Get("market") + `","candle_date_time_utc":"2026-11-27T10:00:00",` +
				`"opening_price":1,"high_price":1,"low_price":1,"trade_price":1,"candle_acc_trade_volume":1,"candle_acc_trade_price":1,"unit":1}]`
		}
		header := http.Header{"Date": {time.Date(2026, 12, 13, 0, 0, 1, 0, time.UTC).Format(http.TimeFormat)}}
		return &http.Response{StatusCode: 200, Header: header, Body: io.NopCloser(strings.NewReader(body))}, nil
	})
	defer func() { upbitTransport = nil }()

	var out, notes bytes.Buffer
	// The clock must advance: the request budget refills by it.
	start := time.Now()
	now := func() time.Time { return time.Date(2026, 12, 13, 0, 0, 0, 0, time.UTC).Add(time.Since(start)) }
	err := run(t.Context(), []string{"probe", "--market", "crypto", "--top", "2", "--days", "2026-11-29"}, &out, &notes, now)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(notes.String(), "KRW-XRP,KRW-BTC") {
		t.Fatalf("selection: %q", notes.String())
	}
	var rows []probeRow
	decoder := json.NewDecoder(&out)
	for decoder.More() {
		var row probeRow
		if err := decoder.Decode(&row); err != nil {
			t.Fatal(err)
		}
		rows = append(rows, row)
	}
	if len(rows) != 2 || rows[0].Source != "UPBIT" || rows[0].Venue != "UPBIT" || rows[0].Symbol != "KRW-BTC" ||
		rows[0].Status != "empty" || rows[0].Rows != 0 || rows[0].Oldest != "2026-11-27" || rows[0].Calls != 1 {
		t.Fatalf("probe rows: %+v", rows)
	}
	if !slices.Equal(requests, []string{"/v1/market/all ", "/v1/ticker ",
		"/v1/candles/minutes/1 KRW-BTC", "/v1/candles/minutes/1 KRW-XRP"}) {
		t.Fatalf("requests: %q", requests)
	}
}
