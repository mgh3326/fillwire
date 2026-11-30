package guard

import (
	"errors"
	"io"
	"net/http"
	"net/url"
	"strings"
	"testing"
)

type roundTrip func(*http.Request) (*http.Response, error)

func (f roundTrip) RoundTrip(request *http.Request) (*http.Response, error) { return f(request) }

var chart = Target{Host: "api.kiwoom.com", Methods: map[string]string{"/api/dostk/chart": http.MethodPost}}

func TestCheckPinsSchemeHostPathAndMethod(t *testing.T) {
	allowed := "https://api.kiwoom.com/api/dostk/chart"
	refused := map[string]string{
		"http":           "http://api.kiwoom.com/api/dostk/chart",
		"other host":     "https://mockapi.kiwoom.com/api/dostk/chart",
		"port":           "https://api.kiwoom.com:443/api/dostk/chart",
		"order path":     "https://api.kiwoom.com/api/dostk/ordr",
		"account path":   "https://api.kiwoom.com/api/dostk/acnt",
		"user info":      "https://user@api.kiwoom.com/api/dostk/chart",
		"query":          "https://api.kiwoom.com/api/dostk/chart?x=1",
		"fragment":       "https://api.kiwoom.com/api/dostk/chart#x",
		"dot segment":    "https://api.kiwoom.com/api/dostk/chart/../ordr",
		"encoded path":   "https://api.kiwoom.com/api/dostk/chart%2F..%2Fordr",
		"trailing slash": "https://api.kiwoom.com/api/dostk/chart/",
	}
	parsed, _ := url.Parse(allowed)
	if err := chart.Check(http.MethodPost, parsed); err != nil {
		t.Fatalf("the chart URL was refused: %v", err)
	}
	if err := chart.Check(http.MethodGet, parsed); !errors.Is(err, ErrRefused) {
		t.Fatal("a GET to a POST-only path passed")
	}
	for name, raw := range refused {
		parsed, err := url.Parse(raw)
		if err != nil {
			continue
		}
		if err := chart.Check(http.MethodPost, parsed); !errors.Is(err, ErrRefused) {
			t.Errorf("%s (%s) passed", name, raw)
		}
	}
}

func TestDoRefusesARedirectWithoutFollowingIt(t *testing.T) {
	calls := 0
	client := &http.Client{Transport: roundTrip(func(request *http.Request) (*http.Response, error) {
		calls++
		if request.URL.Path != "/api/dostk/chart" {
			t.Fatalf("a redirect was followed to %s", request.URL.Path)
		}
		return &http.Response{StatusCode: http.StatusFound, Header: http.Header{"Location": {"https://api.kiwoom.com/api/dostk/ordr"}}, Body: io.NopCloser(strings.NewReader("")), Request: request}, nil
	})}
	request, _ := http.NewRequest(http.MethodPost, "https://api.kiwoom.com/api/dostk/chart", nil)
	if _, err := Do(client, request, chart); !errors.Is(err, ErrRefused) {
		t.Fatalf("Do err = %v, want ErrRefused", err)
	}
	if calls != 1 {
		t.Fatalf("transport called %d times, want 1", calls)
	}
	if client.CheckRedirect != nil {
		t.Fatal("Do changed the caller's client")
	}
}

func TestDoRefusesBeforeTheTransport(t *testing.T) {
	client := &http.Client{Transport: roundTrip(func(*http.Request) (*http.Response, error) {
		t.Fatal("a refused request reached the transport")
		return nil, nil
	})}
	request, _ := http.NewRequest(http.MethodPost, "https://api.kiwoom.com/api/dostk/ordr", nil)
	if _, err := Do(client, request, chart); !errors.Is(err, ErrRefused) {
		t.Fatalf("Do err = %v, want ErrRefused", err)
	}
}
