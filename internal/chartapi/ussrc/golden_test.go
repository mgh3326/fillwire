package ussrc_test

import (
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"testing"

	"github.com/mgh3326/fillwire/internal/chartapi"
	"github.com/mgh3326/fillwire/internal/ratebudget"
)

// goldenRequests are requests without a session parameter: the regular
// session's wire responses must stay byte-identical (hk 8994). The golden file
// was recorded from the code before the session parameter existed
// (origin/main dcf0ec7ab); set UPDATE_GOLDEN=1 to record it again.
var goldenRequests = []struct {
	name, now string
	query     url.Values
	twice     bool
}{
	{"fill", "2026-12-11T14:50:30Z", url.Values{"market": {"us"}, "venue": {"NASD"}, "symbol": {"aapl"}, "interval": {"1m"},
		"from": {"2026-12-11T14:30:00Z"}, "to": {"2026-12-11T14:50:00Z"}}, false},
	{"stored second read", "2026-12-11T14:50:30Z", url.Values{"market": {"us"}, "venue": {"NASD"}, "symbol": {"aapl"}, "interval": {"1m"},
		"from": {"2026-12-11T14:30:00Z"}, "to": {"2026-12-11T14:50:00Z"}}, true},
	{"premarket half hour is outside the series", "2026-12-11T15:00:30Z", url.Values{"market": {"us"}, "venue": {"NASD"}, "symbol": {"AAPL"}, "interval": {"1m"},
		"from": {"2026-12-11T14:00:00Z"}, "to": {"2026-12-11T15:00:00Z"}}, false},
	{"forming last minute", "2026-12-11T14:40:30Z", url.Values{"market": {"us"}, "venue": {"NASD"}, "symbol": {"AAPL"}, "interval": {"1m"},
		"from": {"2026-12-11T14:30:00Z"}}, false},
	{"day market", "2026-12-11T03:00:30Z", url.Values{"market": {"us"}, "venue": {"BAQ"}, "symbol": {"AAPL"}, "interval": {"1m"},
		"from": {"2026-12-11T00:30:00Z"}, "to": {"2026-12-11T01:10:00Z"}}, false},
}

func getBody(t *testing.T, h http.Handler, query url.Values) string {
	t.Helper()
	req := httptest.NewRequest(http.MethodGet, chartapi.BarsPath+"?"+query.Encode(), nil)
	req.Header.Set("Authorization", "Bearer token")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	body, err := io.ReadAll(rec.Result().Body)
	if err != nil {
		t.Fatal(err)
	}
	if rec.Code != http.StatusOK {
		t.Fatalf("status %d: %s", rec.Code, body)
	}
	return string(body)
}

func goldenText(t *testing.T, mutate func(url.Values)) string {
	t.Helper()
	var out strings.Builder
	for _, request := range goldenRequests {
		r := newRig(t, at(t, request.now), ratebudget.Limit{})
		h := chartapi.Handler(r.service, "token")
		query := url.Values{}
		for key, values := range request.query {
			query[key] = values
		}
		if mutate != nil {
			mutate(query)
		}
		body := getBody(t, h, query)
		if request.twice {
			body = getBody(t, h, query)
		}
		out.WriteString("### " + request.name + "\n" + body)
	}
	return out.String()
}

func TestRegularResponsesWithoutSessionAreByteIdenticalToTheGolden(t *testing.T) {
	got := goldenText(t, nil)
	if os.Getenv("UPDATE_GOLDEN") != "" {
		if err := os.WriteFile("testdata/golden_regular_responses.txt", []byte(got), 0o644); err != nil {
			t.Fatal(err)
		}
		return
	}
	want, err := os.ReadFile("testdata/golden_regular_responses.txt")
	if err != nil {
		t.Fatal(err)
	}
	if got != string(want) {
		t.Fatalf("regular responses changed:\n%s", got)
	}
}

func TestSessionRegularAnswersLikeNoSession(t *testing.T) {
	plain := goldenText(t, nil)
	explicit := goldenText(t, func(q url.Values) {
		if q.Get("venue") == "NASD" {
			q.Set("session", "regular")
		}
	})
	if plain != explicit {
		t.Fatalf("session=regular changed a regular response:\n%s\n--- vs ---\n%s", explicit, plain)
	}
}
