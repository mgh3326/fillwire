package nhchart

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"
	"regexp"
	"testing"
	"time"

	"github.com/mgh3326/fillwire/internal/kst"
	"github.com/mgh3326/fillwire/internal/marketminute"
	"github.com/mgh3326/fillwire/internal/sourcepool"
)

type roundTrip func(*http.Request) (*http.Response, error)

func (f roundTrip) RoundTrip(request *http.Request) (*http.Response, error) { return f(request) }

type tokens struct {
	reads       int
	invalidated []string
}

func (s *tokens) Token(context.Context) (string, error) { s.reads++; return "nh-token", nil }
func (s *tokens) Invalidate(token string)               { s.invalidated = append(s.invalidated, token) }

func at(hour, minute int) time.Time { return time.Date(2026, 11, 30, hour, minute, 0, 0, kst.Zone) }

func item(pool sourcepool.Pool, venue string) sourcepool.Item {
	return sourcepool.Item{Pool: pool, Symbol: "005930", Venue: venue, From: at(9, 0).UTC(), To: at(9, 30).UTC()}
}

func calendar(t *testing.T) *marketminute.Calendar {
	c, err := marketminute.LoadCalendar([]byte(`{}`))
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func TestNHIsAMockHostSourceThatStartsUnverified(t *testing.T) {
	source := &Source{}
	if source.Host() != sourcepool.HostMock {
		t.Fatal("NH must report the mock host")
	}
	kis := &stubKIS{}
	gate, err := sourcepool.NewGate(nil, []sourcepool.Source{kis, source}, nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, pool := range source.Pools() {
		if gate.Admitted(source, pool) {
			t.Fatalf("NH admitted to %s without a gate entry", pool)
		}
	}
	raw, err := os.ReadFile("nhchart.go")
	if err != nil {
		t.Fatal(err)
	}
	if MockHost != "moapi.nhplug.com:8443" || regexp.MustCompile(`(^|[^a-z])api\.nhplug\.com`).Match(raw) {
		t.Fatal("nhchart must pin the mock data host and name no live host")
	}
}

func TestMinuteReadsAreRefusedUntilTheTimeFieldIsNamed(t *testing.T) {
	toks := &tokens{}
	source := &Source{Enabled: true, Tokens: toks, Calendar: calendar(t), HTTP: &http.Client{Transport: roundTrip(func(*http.Request) (*http.Response, error) {
		t.Fatal("request sent")
		return nil, nil
	})}}
	if result := source.Fetch(context.Background(), item(sourcepool.PoolKRXRegular, "KRX")); !errors.Is(result.Err, ErrMinuteShapeUnverified) || !result.Local {
		t.Fatalf("Fetch = %+v, want a local ErrMinuteShapeUnverified", result)
	}
	source.Enabled = false
	source.MinuteTimeField = "test_time_field"
	if result := source.Fetch(context.Background(), item(sourcepool.PoolKRXRegular, "KRX")); !errors.Is(result.Err, ErrDisabled) {
		t.Fatalf("disabled: %+v", result)
	}
	if toks.reads != 0 {
		t.Fatal("a refused read took a token")
	}
}

func TestFetchPinsTheMockPeriodRoute(t *testing.T) {
	// The time field name is the test's own, not a claim about NH's shape:
	// the source reads whatever field the operator names.
	answer := []byte(`{"rsp_cd":"00000","Output_1": [
		{"bsop_date": "20261130", "test_time_field": "090100", "stck_oprc": "78900", "stck_hgpr": "79000", "stck_lwpr": "78800", "stck_prpr": "78850", "vol": "3105"},
		{"bsop_date": "20261130", "test_time_field": "090000", "stck_oprc": "79000", "stck_hgpr": "79100", "stck_lwpr": "78900", "stck_prpr": "78900", "vol": "45210"}
	]}`)
	var urls []string
	var inputs []map[string]string
	toks := &tokens{}
	calls := 0
	source := &Source{Enabled: true, Tokens: toks, Calendar: calendar(t), MinuteTimeField: "test_time_field", Clock: func() time.Time { return at(9, 5).Add(time.Duration(calls) * time.Second) },
		HTTP: &http.Client{Transport: roundTrip(func(request *http.Request) (*http.Response, error) {
			calls++
			raw, _ := io.ReadAll(request.Body)
			var body struct {
				Input map[string]string `json:"Input_0"`
			}
			_ = json.Unmarshal(raw, &body)
			urls, inputs = append(urls, request.URL.String()), append(inputs, body.Input)
			status := 200
			if calls == 1 {
				status = 401
			}
			return &http.Response{StatusCode: status, Body: io.NopCloser(bytes.NewReader(answer)), Request: request}, nil
		})}}
	result := source.Fetch(context.Background(), item(sourcepool.PoolNXT, "NTX"))
	if result.Err != nil {
		t.Fatal(result.Err)
	}
	if len(toks.invalidated) != 1 || len(urls) != 2 || urls[1] != MockURL+PeriodPath {
		t.Fatalf("invalidated %v, urls %v", toks.invalidated, urls)
	}
	if inputs[1]["market_cd"] != "NXT" || inputs[1]["gubun"] != "5" || inputs[1]["edate"] != "20261130" {
		t.Fatalf("input %v", inputs[1])
	}
	if len(result.Bars) != 2 || result.Bars[0].Source != sourcepool.SourceNH || result.Bars[0].Venue != "NTX" || result.Bars[1].Volume != "3105" || !result.Bars[0].ReceivedAt.Equal(at(9, 5).Add(2*time.Second)) {
		t.Fatalf("bars %+v", result.Bars)
	}
}

// stubKIS is a reference that is never read.
type stubKIS struct{ sourcepool.Source }

func (stubKIS) Name() string             { return sourcepool.SourceKIS }
func (stubKIS) Pools() []sourcepool.Pool { return sourcepool.Pools() }
func (stubKIS) Host() sourcepool.Host    { return sourcepool.HostLive }
