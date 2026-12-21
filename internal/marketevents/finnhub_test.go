package marketevents

import (
	"context"
	"io"
	"net/http"
	"strings"
	"testing"
)

type transportFunc func(*http.Request) (*http.Response, error)

func (f transportFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestFinnhubFixtureParity(t *testing.T) {
	rows, err := decodeEarnings([]byte(`{"earningsCalendar":[{"symbol":" aapl ","date":"2026-12-21","hour":"AMC","epsActual":0,"epsEstimate":1.230001,"revenueEstimate":90000000001,"year":2026,"quarter":4},{"symbol":"MSFT","date":"2026-12-22","hour":"bmo","epsEstimate":3}]}`))
	if err != nil || len(rows) != 2 {
		t.Fatalf("%+v %v", rows, err)
	}
	a, b := rows[0], rows[1]
	if a.Symbol != "AAPL" || a.Title != "AAPL earnings release" || a.Status != "released" || a.TimeHint != "after_close" || len(a.Values) != 2 || *a.Values[0].Period != "Q4-2026" || *a.Values[0].Actual != "0" || *a.Values[0].Forecast != "1.230001" || *a.Values[1].Forecast != "90000000001" {
		t.Fatalf("unexpected released row: %+v", a)
	}
	if b.Status != "scheduled" || b.TimeHint != "before_open" || len(b.Values) != 1 || b.Values[0].Period != nil || b.Payload["eps_actual"] != nil {
		t.Fatalf("unexpected scheduled row: %+v", b)
	}
}

func TestFinnhubQuotaDoesNotRetry(t *testing.T) {
	attempts := 0
	f := Finnhub{Key: "fixture", Client: &http.Client{Transport: transportFunc(func(req *http.Request) (*http.Response, error) {
		attempts++
		if req.Header.Get("X-Finnhub-Token") != "fixture" || req.URL.Query().Get("from") != "2026-12-14" || req.URL.Query().Get("to") != "2027-02-19" || req.URL.Query().Has("token") {
			t.Fatal("wrong range or credential placement")
		}
		return &http.Response{StatusCode: 429, Body: io.NopCloser(strings.NewReader(""))}, nil
	})}}
	_, err := f.Fetch(context.Background(), "2026-12-14", "2027-02-19")
	if err == nil || err.Error() != "quota" || attempts != 1 {
		t.Fatalf("got %v after %d attempts", err, attempts)
	}
}

func TestFinnhubMalformedCalendar(t *testing.T) {
	for _, body := range []string{`{"earningsCalendar":[{"symbol":"AAPL","date":"2026-02-30"}]}`, `{"earningsCalendar":null}`, `{"error":null,"earningsCalendar":[]}`} {
		if _, err := decodeEarnings([]byte(body)); err == nil {
			t.Fatalf("accepted %s", body)
		}
	}
}
