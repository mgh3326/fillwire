package bracketplan

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
)

func TestClientApproved(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != "/api/bracket-plans" ||
			r.URL.Query().Get("account") != MockAccount || r.URL.Query().Get("state") != "approved" ||
			r.Header.Get(TokenHeader) != "fixture-token" {
			t.Error("unexpected Factortrail request")
		}
		fmt.Fprint(w, envelope(planJSON))
	}))
	defer server.Close()
	client, err := NewClient(server.URL, "fixture-token\n")
	if err != nil {
		t.Fatal(err)
	}
	response, err := client.Approved(t.Context(), MockAccount)
	if err != nil || len(response.Plans) != 1 {
		t.Fatalf("response = %+v, err = %v", response, err)
	}
}

func TestClientDoesNotFollowRedirectOrEchoResponse(t *testing.T) {
	var brokerCalls atomic.Int32
	broker := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		brokerCalls.Add(1)
	}))
	defer broker.Close()
	factortrail := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Location", broker.URL)
		w.WriteHeader(http.StatusTemporaryRedirect)
		fmt.Fprint(w, r.Header.Get(TokenHeader))
	}))
	defer factortrail.Close()

	client, err := NewClient(factortrail.URL, "fixture-token")
	if err != nil {
		t.Fatal(err)
	}
	_, err = client.Approved(t.Context(), MockAccount)
	if err == nil || !strings.Contains(err.Error(), "307") || strings.Contains(err.Error(), "fixture-token") {
		t.Fatalf("unexpected redirect error: %v", err)
	}
	if got := brokerCalls.Load(); got != 0 {
		t.Fatalf("broker received %d requests", got)
	}
}

func TestLoopbackHTTPNeverUsesDefaultProxy(t *testing.T) {
	var proxyHits atomic.Int32
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		proxyHits.Add(1)
		http.Error(w, "fixture proxy", http.StatusBadGateway)
	}))
	defer proxy.Close()
	proxyURL, err := url.Parse(proxy.URL)
	if err != nil {
		t.Fatal(err)
	}
	previous := http.DefaultTransport
	proxied := &http.Transport{Proxy: http.ProxyURL(proxyURL)}
	http.DefaultTransport = proxied
	t.Cleanup(func() {
		http.DefaultTransport = previous
		proxied.CloseIdleConnections()
	})

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get(TokenHeader) != "fixture-token" {
			t.Error("missing token header")
		}
		fmt.Fprint(w, envelope(""))
	}))
	defer server.Close()

	client, err := NewClient(server.URL, "fixture-token")
	if err != nil {
		t.Fatal(err)
	}
	_, err = client.Approved(t.Context(), MockAccount)
	if err != nil || proxyHits.Load() != 0 {
		t.Fatalf("direct request error=%v; proxy requests=%d", err, proxyHits.Load())
	}
}

func TestClientFollowsEveryPageOrFails(t *testing.T) {
	page := func(cursor string) string {
		return strings.Replace(envelope(planJSON), `"read_at"`, `"next_cursor":`+cursor+`,"read_at"`, 1)
	}
	for _, tc := range []struct {
		name, second string
		plans        int
	}{
		{"complete", page("null"), 2},
		{"repeated cursor", page(`"next"`), 0},
		{"second page unreadable", "{}", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Query().Get("cursor") == "" {
					fmt.Fprint(w, page(`"next"`))
					return
				}
				fmt.Fprint(w, tc.second)
			}))
			defer server.Close()
			client, err := NewClient(server.URL, "fixture-token")
			if err != nil {
				t.Fatal(err)
			}
			response, err := client.Approved(t.Context(), MockAccount)
			if (err == nil) != (tc.plans > 0) || len(response.Plans) != tc.plans || len(response.PageReadAts) != tc.plans {
				t.Fatalf("plans=%d err=%v", len(response.Plans), err)
			}
		})
	}
}
