package krdisclosure

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/mgh3326/fillwire/internal/kst"
)

const testKey = "fake-opendart-key-for-tests"

type listResponder func(w http.ResponseWriter, r *http.Request)

func listServer(t *testing.T, respond listResponder) (*listClient, *int) {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("crtfc_key") != testKey {
			t.Errorf("key not sent")
		}
		respond(w, r)
	}))
	t.Cleanup(srv.Close)
	spent := 0
	c := newListClient(testKey, func() error { spent++; return nil })
	c.base = srv.URL
	c.sleep = func(context.Context, time.Duration) error { return nil }
	return c, &spent
}

func noKey(t *testing.T, err error) {
	t.Helper()
	if err != nil && (strings.Contains(err.Error(), testKey) || strings.Contains(err.Error(), "crtfc_key") || strings.Contains(err.Error(), "://")) {
		t.Fatalf("error leaks the request: %v", err)
	}
}

func TestDayHeadQueryAndRecordedShape(t *testing.T) {
	c, spent := listServer(t, func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		for k, want := range map[string]string{"bgn_de": "20261201", "end_de": "20261201", "page_no": "1", "page_count": "100", "sort": "date", "sort_mth": "desc", "corp_code": ""} {
			if q.Get(k) != want {
				t.Errorf("%s=%q, want %q", k, q.Get(k), want)
			}
		}
		w.Write(readFixture(t, "list_day_20261201_p1.json"))
	})
	rows, err := c.dayHead(context.Background(), day20261201)
	if err != nil || len(rows) != 4 || *spent != 1 || rows[3]["rcept_no"] != "20261201800134" {
		t.Fatalf("rows %d, spent %d, err %v", len(rows), *spent, err)
	}
}

func TestCorpDayPagesAndFiltersByFiler(t *testing.T) {
	c, spent := listServer(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("corp_code") != "00126478" {
			t.Errorf("corp_code %q", r.URL.Query().Get("corp_code"))
		}
		switch r.URL.Query().Get("page_no") {
		case "1":
			w.Write([]byte(strings.Replace(string(readFixture(t, "list_corp_00126478_20261201.json")), `"total_page":1`, `"total_page":"2"`, 1)))
		case "2":
			w.Write([]byte(`{"status":"000","total_page":2,"list":[{"rcept_no":"20261201800999","rcept_dt":"20261201"}]}`))
		}
	})
	rows, err := c.corpDay(context.Background(), day20261201, "00126478")
	if err != nil || len(rows) != 2 || *spent != 2 {
		t.Fatalf("rows %v, spent %d, err %v", rows, *spent, err)
	}
}

func TestListStatusesAreClosedCodes(t *testing.T) {
	for _, tc := range []struct {
		name   string
		status int
		body   string
		code   string
		calls  int
	}{
		{"no data", 200, `{"status":"013","message":"조회된 데이타가 없습니다."}`, "", 1},
		{"key refused", 200, `{"status":"010","message":"등록되지 않은 키입니다."}`, codeHTTP4xx, 1},
		{"service down", 200, `{"status":"800"}`, codeHTTP5xx, 1},
		{"quota after retries", 200, `{"status":"020"}`, codeQuota, 3},
		{"unknown status", 200, `{"status":"999"}`, codeBadResponse, 1},
		{"not json", 200, `<html>`, codeBadResponse, 1},
		{"no list", 200, `{"status":"000","total_page":1}`, codeBadResponse, 1},
		{"page count contradiction", 200, `{"status":"000","total_page":0,"list":[{"rcept_no":"1"}]}`, codeBadResponse, 1},
		{"http 429", 429, ``, codeQuota, 1},
		{"http 503", 503, ``, codeHTTP5xx, 1},
		{"http 403", 403, ``, codeHTTP4xx, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, spent := listServer(t, func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(tc.status)
				w.Write([]byte(tc.body))
			})
			rows, err := c.dayHead(context.Background(), day20261201)
			if FailureCode(err) != tc.code || *spent != tc.calls || rows != nil {
				t.Fatalf("code %q (err %v), calls %d, rows %v", FailureCode(err), err, *spent, rows)
			}
			if tc.code == "" && err != nil {
				t.Fatal(err)
			}
			noKey(t, err)
		})
	}
}

func TestQuotaRetryThenSuccess(t *testing.T) {
	n := 0
	c, spent := listServer(t, func(w http.ResponseWriter, r *http.Request) {
		n++
		if n == 1 {
			w.Write([]byte(`{"status":"020"}`))
			return
		}
		w.Write(readFixture(t, "list_day_20261201_p1.json"))
	})
	rows, err := c.dayHead(context.Background(), day20261201)
	if err != nil || len(rows) != 4 || *spent != 2 {
		t.Fatalf("rows %d, spent %d, err %v", len(rows), *spent, err)
	}
}

func TestTransportFailureNeverCarriesTheKey(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	srv.Close()
	c := newListClient(testKey, func() error { return nil })
	c.base = srv.URL
	_, err := c.dayHead(context.Background(), day20261201)
	if FailureCode(err) != codeTransport {
		t.Fatalf("err %v", err)
	}
	noKey(t, err)
}

func TestBudgetStopsBeforeTheRequest(t *testing.T) {
	hit := false
	srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { hit = true }))
	defer srv.Close()
	c := newListClient(testKey, func() error { return errBudget })
	c.base = srv.URL
	if _, err := c.dayHead(context.Background(), day20261201); err != errBudget || hit {
		t.Fatalf("err %v, hit %v", err, hit)
	}
}

func TestCallsArePaced(t *testing.T) {
	c, _ := listServer(t, func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte(`{"status":"013"}`))
	})
	var slept []time.Duration
	c.sleep = func(_ context.Context, d time.Duration) error { slept = append(slept, d); return nil }
	clock := time.Date(2026, 12, 1, 9, 0, 0, 0, kst.Zone)
	c.now = func() time.Time { return clock }
	for i := 0; i < 2; i++ {
		if _, err := c.dayHead(context.Background(), day20261201); err != nil {
			t.Fatal(err)
		}
	}
	if len(slept) != 1 || slept[0] != listPause {
		t.Fatalf("slept %v", slept)
	}
}

// A server that, like opendart.fss.or.kr, offers only TLS 1.2 RSA key
// exchange: Go's default client fails the handshake, the list client does not.
func TestListClientReachesAnRSAKeyExchangeOnlyServer(t *testing.T) {
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Write(readFixture(t, "list_day_20261201_p1.json"))
	}))
	srv.TLS = &tls.Config{MaxVersion: tls.VersionTLS12, CipherSuites: []uint16{tls.TLS_RSA_WITH_AES_128_GCM_SHA256}}
	srv.StartTLS()
	defer srv.Close()
	roots := x509.NewCertPool()
	roots.AddCert(srv.Certificate())

	plain := &http.Client{Transport: &http.Transport{TLSClientConfig: &tls.Config{RootCAs: roots}}}
	if resp, err := plain.Get(srv.URL); err == nil {
		resp.Body.Close()
		t.Fatal("default suites reached an RSA-only server; the test does not model OpenDART")
	}

	c := newListClient(testKey, func() error { return nil })
	c.base = srv.URL
	c.http.Transport.(*http.Transport).TLSClientConfig.RootCAs = roots
	rows, err := c.dayHead(context.Background(), day20261201)
	if err != nil || len(rows) != 4 {
		t.Fatalf("rows %d, err %v", len(rows), err)
	}
}
