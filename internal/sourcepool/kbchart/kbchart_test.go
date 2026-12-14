package kbchart

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/mgh3326/fillwire/internal/kst"
	"github.com/mgh3326/fillwire/internal/marketminute"
	"github.com/mgh3326/fillwire/internal/sourcepool"
)

type roundTrip func(*http.Request) (*http.Response, error)

func (f roundTrip) RoundTrip(request *http.Request) (*http.Response, error) { return f(request) }

type sent struct {
	url, auth string
	header    map[string]string
	body      map[string]string
}

func client(t *testing.T, requests *[]sent, answer func(int) *http.Response) *http.Client {
	return &http.Client{Transport: roundTrip(func(request *http.Request) (*http.Response, error) {
		raw, _ := io.ReadAll(request.Body)
		var envelope struct {
			DataHeader map[string]string `json:"dataHeader"`
			DataBody   map[string]string `json:"dataBody"`
		}
		_ = json.Unmarshal(raw, &envelope)
		*requests = append(*requests, sent{url: request.URL.String(), auth: request.Header.Get("Authorization"), header: envelope.DataHeader, body: envelope.DataBody})
		response := answer(len(*requests))
		response.Request = request
		return response, nil
	})}
}

func jsonResponse(status int, body []byte) *http.Response {
	return &http.Response{StatusCode: status, Header: http.Header{}, Body: io.NopCloser(bytes.NewReader(body))}
}

func fixture(t *testing.T, name string) []byte {
	t.Helper()
	data, err := os.ReadFile("testdata/" + name)
	if err != nil {
		t.Fatal(err)
	}
	return data
}

type tokens struct {
	reads    int
	rejected []string
}

func (s *tokens) Token(context.Context) (string, error) {
	s.reads++
	return "kb-token-" + string(rune('a'+len(s.rejected))), nil
}
func (s *tokens) Reject(_ context.Context, token string) { s.rejected = append(s.rejected, token) }

func at(hour, minute, second int) time.Time {
	return time.Date(2026, 11, 30, hour, minute, second, 0, kst.Zone)
}

func calendar(t *testing.T) *marketminute.Calendar {
	c, err := marketminute.LoadCalendar([]byte(`{}`))
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func item() sourcepool.Item {
	return sourcepool.Item{Pool: sourcepool.PoolKRXRegular, Symbol: "005930", Venue: "KRX", Class: "kospi", From: at(9, 0, 0).UTC(), To: at(9, 30, 0).UTC()}
}

func TestFetchSendsTheDocumentedIVS11560MinuteRequest(t *testing.T) {
	var requests []sent
	source := &Source{Enabled: true, Tokens: &tokens{}, Calendar: calendar(t), Clock: func() time.Time { return at(9, 4, 15).Add(time.Duration(len(requests)) * time.Second) }, IPAddr: "127.0.0.1", MACAddr: "00-00-00-00-00-00",
		HTTP: client(t, &requests, func(int) *http.Response { return jsonResponse(200, fixture(t, "ivs11560_minute.json")) })}
	result := source.Fetch(context.Background(), item())
	if result.Err != nil {
		t.Fatal(result.Err)
	}
	request := requests[0]
	if request.url != "https://developer.kbsec.com:32484/api/v1/ivs11560" || request.auth != "Bearer kb-token-a" || request.header["ipAddr"] != "127.0.0.1" {
		t.Fatalf("request %+v", request)
	}
	want := map[string]string{"info_ccd": "1", "mkt_clsf": "0", "chrt_clsf": "B", "minute_tck_indx": "1", "is_cd": "005930", "inq_clsf": "1", "strt_dy": "20261130", "inq_cnt": "0400"}
	for key, value := range want {
		if request.body[key] != value {
			t.Fatalf("dataBody[%s] = %q, want %q", key, request.body[key], value)
		}
	}
	if len(result.Bars) != 4 {
		t.Fatalf("got %d bars, want the four closed ones: %+v", len(result.Bars), result.Bars)
	}
	first := result.Bars[0]
	if !first.TimeUTC.Equal(at(9, 0, 0)) || first.Open != "79000" || first.Close != "78900" || first.Volume != "45210" || first.Source != sourcepool.SourceKB || !first.ReceivedAt.Equal(at(9, 4, 16)) {
		t.Fatalf("first bar %+v", first)
	}
}

func TestFetchPadsUnpaddedMinuteTimes(t *testing.T) {
	var requests []sent
	response := []byte(`{"dataHeader":{"resultCode":"200","processFlag":"A"},"dataBody":{"out2":[
		{"dt":"20261214","tm":"163500","opn_prc_p2":"1","hgh_prc_p2":"1","lw_prc_p2":"1","cls_prc_p2":"1","vlm":"1"},
		{"dt":"20261214","tm":"100000","opn_prc_p2":"1","hgh_prc_p2":"1","lw_prc_p2":"1","cls_prc_p2":"1","vlm":"1"},
		{"dt":"20261214","tm":"95700","opn_prc_p2":"1","hgh_prc_p2":"1","lw_prc_p2":"1","cls_prc_p2":"1","vlm":"1"},
		{"dt":"20261214","tm":"90000","opn_prc_p2":"1","hgh_prc_p2":"1","lw_prc_p2":"1","cls_prc_p2":"1","vlm":"1"}
	]}}`)
	source := &Source{Enabled: true, Tokens: &tokens{}, Calendar: calendar(t), Clock: func() time.Time { return time.Date(2026, 12, 14, 16, 40, 0, 0, kst.Zone) }, IPAddr: "127.0.0.1", MACAddr: "00-00-00-00-00-00",
		HTTP: client(t, &requests, func(int) *http.Response { return jsonResponse(200, response) })}
	query := sourcepool.Item{Pool: sourcepool.PoolKRXRegular, Symbol: "005930", Venue: "KRX", Class: "kospi", From: time.Date(2026, 12, 14, 9, 0, 0, 0, kst.Zone).UTC(), To: time.Date(2026, 12, 14, 16, 36, 0, 0, kst.Zone).UTC()}
	result := source.Fetch(context.Background(), query)
	if result.Err != nil {
		t.Fatal(result.Err)
	}
	want := []time.Time{
		time.Date(2026, 12, 14, 9, 0, 0, 0, kst.Zone),
		time.Date(2026, 12, 14, 9, 57, 0, 0, kst.Zone),
		time.Date(2026, 12, 14, 10, 0, 0, 0, kst.Zone),
		time.Date(2026, 12, 14, 16, 35, 0, 0, kst.Zone),
	}
	if len(result.Bars) != len(want) {
		t.Fatalf("got %d bars, want %d: %+v", len(result.Bars), len(want), result.Bars)
	}
	for i := range want {
		if !result.Bars[i].TimeUTC.Equal(want[i].UTC()) {
			t.Errorf("bar %d time = %s, want %s", i, result.Bars[i].TimeUTC, want[i].UTC())
		}
	}
	if got := result.Bars[1].TimeUTC; !got.Equal(time.Date(2026, 12, 14, 0, 57, 0, 0, time.UTC)) {
		t.Errorf("95700 UTC = %s, want 2026-12-14T00:57:00Z", got)
	}
}

func TestFetchRejectsNonDigitMinuteTime(t *testing.T) {
	var requests []sent
	response := []byte(`{"dataHeader":{"resultCode":"200","processFlag":"A"},"dataBody":{"out2":[{"dt":"20261214","tm":"9x700","opn_prc_p2":"1","hgh_prc_p2":"1","lw_prc_p2":"1","cls_prc_p2":"1","vlm":"1"}]}}`)
	source := &Source{Enabled: true, Tokens: &tokens{}, Calendar: calendar(t), Clock: func() time.Time { return time.Date(2026, 12, 14, 16, 40, 0, 0, kst.Zone) }, IPAddr: "127.0.0.1", MACAddr: "00-00-00-00-00-00",
		HTTP: client(t, &requests, func(int) *http.Response { return jsonResponse(200, response) })}
	query := sourcepool.Item{Pool: sourcepool.PoolKRXRegular, Symbol: "005930", Venue: "KRX", Class: "kospi", From: time.Date(2026, 12, 14, 9, 0, 0, 0, kst.Zone).UTC(), To: time.Date(2026, 12, 14, 16, 36, 0, 0, kst.Zone).UTC()}
	result := source.Fetch(context.Background(), query)
	var failure Failure
	if !errors.As(result.Err, &failure) || failure.Stage != StageChartResponse || failure.ErrorClass != ClassMalformedResponse {
		t.Fatalf("got error %+v, want malformed chart response", result.Err)
	}
}

func TestDailyReadsKBsPublishedSample(t *testing.T) {
	var requests []sent
	source := &Source{Enabled: true, Tokens: &tokens{}, IPAddr: "127.0.0.1", MACAddr: "00-00-00-00-00-00", HTTP: client(t, &requests, func(int) *http.Response { return jsonResponse(200, fixture(t, "ivs11560_daily_doc_sample.json")) })}
	rows, result := source.Daily(context.Background(), "005930", "kospi", "20261001", 100)
	if result.Err != nil {
		t.Fatal(result.Err)
	}
	if requests[0].body["chrt_clsf"] != "D" || requests[0].body["inq_cnt"] != "0100" || requests[0].body["info_ccd"] != "1" {
		t.Fatalf("request body %v", requests[0].body)
	}
	want := DailyRow{Date: "20261102", Open: "219000", High: "230000", Low: "217000", Close: "229250", Volume: "8090086"}
	if len(rows) != 2 || rows[0] != want {
		t.Fatalf("rows %+v, want first %+v", rows, want)
	}
}

func TestRefusalsHappenBeforeTheNetwork(t *testing.T) {
	var requests []sent
	toks := &tokens{}
	noNetwork := client(t, &requests, func(int) *http.Response { t.Fatal("request sent"); return nil })
	off := &Source{Tokens: toks, HTTP: noNetwork, Calendar: calendar(t)}
	if result := off.Fetch(context.Background(), item()); !errors.Is(result.Err, ErrDisabled) || !result.Local {
		t.Fatalf("disabled: %+v", result)
	}
	on := &Source{Enabled: true, Tokens: toks, HTTP: noNetwork, Calendar: calendar(t)}
	noClass := item()
	noClass.Class = ""
	if result := on.Fetch(context.Background(), noClass); !errors.Is(result.Err, ErrClass) {
		t.Fatalf("missing class: %+v", result)
	}
	nxt := item()
	nxt.Pool, nxt.Venue = sourcepool.PoolNXT, "NTX"
	if result := on.Fetch(context.Background(), nxt); !errors.Is(result.Err, sourcepool.ErrConfig) {
		t.Fatalf("NXT item: %+v", result)
	}
	if toks.reads != 0 {
		t.Fatal("a refused read took a token")
	}
	missingHeaders := &Source{Enabled: true, Tokens: toks, HTTP: noNetwork, Calendar: calendar(t)}
	if result := missingHeaders.Fetch(context.Background(), item()); result.Err == nil || !result.Local || !strings.Contains(result.Err.Error(), "KB_CHART_IP_ADDR") || !strings.Contains(result.Err.Error(), ClassMissingInput) {
		t.Fatalf("missing header input: %+v", result)
	}
	if toks.reads != 0 {
		t.Fatal("missing KB header inputs took a token")
	}
}

func TestFailureAnswers(t *testing.T) {
	var requests []sent
	toks := &tokens{}
	source := &Source{Enabled: true, Tokens: toks, Calendar: calendar(t), IPAddr: "127.0.0.1", MACAddr: "00-00-00-00-00-00", HTTP: client(t, &requests, func(n int) *http.Response {
		if n == 1 {
			return jsonResponse(401, []byte(`{}`))
		}
		return jsonResponse(200, []byte(`{"dataHeader":{"resultCode":"9999","processFlag":"B"},"dataBody":{}}`))
	})}
	result := source.Fetch(context.Background(), item())
	if len(toks.rejected) != 1 || len(requests) != 2 || !errors.Is(result.Err, ErrRefused) {
		t.Fatalf("401 then 9999: rejected %v, %d requests, err %v", toks.rejected, len(requests), result.Err)
	}
}

// accountOrOrder matches KB account, balance and order surfaces: the
// guide's account TRs (ss*), the 계좌잔고/주식주문 groups, and account words.
var accountOrOrder = regexp.MustCompile(`(?i)/api/v1/ss|acct|acnt|account|order|계좌|주문`)

func TestPackageNamesNoAccountOrOrder(t *testing.T) {
	raw, err := os.ReadFile("kbchart.go")
	if err != nil {
		t.Fatal(err)
	}
	text := strings.ReplaceAll(string(raw), "no account or order endpoint", "")
	text = strings.ReplaceAll(text, "AccountRef", "")
	if hits := accountOrOrder.FindAllString(text, 5); len(hits) > 0 {
		t.Fatalf("kbchart.go names an account or order surface: %v", hits)
	}
}
