package kisread

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"reflect"
	"strings"
	"testing"

	"github.com/mgh3326/fillwire/internal/gokis/kis"
)

func TestKSDUsesLiveGETWithExactQueries(t *testing.T) {
	catalog := []struct {
		kind, suffix string
		tr           int
		extra        url.Values
	}{
		{"dividend", "dividend", 102, url.Values{"GB1": {"0"}, "HIGH_GB": {""}}},
		{"paidin_capin", "paidin-capin", 100, url.Values{"GB1": {"1"}}},
		{"bonus_issue", "bonus-issue", 101, nil},
		{"purreq", "purreq", 103, nil},
		{"merger_split", "merger-split", 104, nil},
		{"rev_split", "rev-split", 105, url.Values{"MARKET_GB": {"0"}}},
		{"cap_dcrs", "cap-dcrs", 106, nil},
		{"list_info", "list-info", 107, nil},
		{"pub_offer", "pub-offer", 108, nil},
		{"forfeit", "forfeit", 109, nil},
		{"mand_deposit", "mand-deposit", 110, nil},
		{"sharehld_meet", "sharehld-meet", 111, nil},
	}
	for _, item := range catalog {
		t.Run(item.kind, func(t *testing.T) {
			want := url.Values{"CTS": {""}, "F_DT": {"20261101"}, "T_DT": {"20261108"}, "SHT_CD": {""}}
			for k, v := range item.extra {
				want[k] = v
			}
			calls := 0
			client := Client{AppKey: "test-key", AppSecret: "test-secret", Token: func() string { return "test-token" }}
			client.HTTP = &http.Client{Transport: ksdRoundTripper(func(r *http.Request) (*http.Response, error) {
				calls++
				if r.Method != http.MethodGet || r.URL.Scheme+"://"+r.URL.Host != kis.HostLive ||
					r.URL.Path != "/uapi/domestic-stock/v1/ksdinfo/"+item.suffix || !reflect.DeepEqual(r.URL.Query(), want) ||
					r.Header.Get("tr_id") != fmt.Sprintf("HHKDB669%03dC0", item.tr) || r.Header.Get("tr_cont") != "" ||
					r.Header.Get("authorization") != "Bearer test-token" {
					t.Fatalf("unexpected %s request for %s", r.Method, item.kind)
				}
				return &http.Response{StatusCode: 200, Header: http.Header{"Tr_cont": {"M"}},
					Body: io.NopCloser(strings.NewReader(`{"rt_cd":"0","output1":[{"precise":9007199254740993}]}`))}, nil
			})}
			rows, err := client.KSD(context.Background(), item.kind, "20261101", "20261108")
			if err != nil || calls != 1 || len(rows) != 1 || rows[0]["precise"] != json.Number("9007199254740993") {
				t.Fatalf("calls=%d rows=%v err=%v", calls, rows, err)
			}
		})
	}
}

func TestKSDMockRefusesBeforeTokenOrTransport(t *testing.T) {
	client := Client{Mock: true,
		Token: func() string { t.Fatal("read a mock token"); return "" },
		HTTP: &http.Client{Transport: ksdRoundTripper(func(*http.Request) (*http.Response, error) {
			t.Fatal("sent a mock request")
			return nil, nil
		})},
	}
	for kind := range ksdEndpoints {
		if _, err := client.KSD(context.Background(), kind, "20261101", "20261108"); err == nil {
			t.Fatalf("accepted mock kind %s", kind)
		}
	}
}

type ksdRoundTripper func(*http.Request) (*http.Response, error)

func (f ksdRoundTripper) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }
