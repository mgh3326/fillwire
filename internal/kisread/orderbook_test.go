package kisread

import (
	"errors"
	"io"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/mgh3326/fillwire/internal/kismockread"
	"github.com/mgh3326/fillwire/internal/kst"
)

// Replay the hk 8411 fixture shape with both KIS quantity spellings and
// the broker date in output2. These inputs are offline test records.
func TestMockOrderbookFixtures(t *testing.T) {
	now := time.Date(2026, 12, 21, 12, 0, 0, 0, kst.Zone)
	for _, tc := range []struct {
		name string
		age  time.Duration
		err  error
	}{
		{name: "normal", age: time.Second},
		{name: "stale", age: 72*time.Hour + time.Second},
		{name: "crossed", err: ErrBookCrossed},
		{name: "locked", err: ErrBookCrossed},
		{name: "missing-time", err: ErrBookTime},
		{name: "invalid-level", err: ErrBookLevel},
		{name: "no-ask", err: ErrBookNoAsk},
		{name: "no-bid", err: ErrBookNoBid},
		{name: "ahead", err: ErrBookAhead},
		{name: "date-absent", age: time.Second},
		{name: "bad-date", err: ErrBookTime},
		{name: "error", err: ErrBookRead},
	} {
		t.Run(tc.name, func(t *testing.T) {
			body, err := os.ReadFile("testdata/orderbook/" + tc.name + ".json")
			if err != nil {
				t.Fatal(err)
			}
			c := Client{Mock: true, AppKey: "fixture", AppSecret: "fixture", Token: func() string { return "fixture" },
				HTTP: &http.Client{Transport: fakeTransport(func(r *http.Request) (*http.Response, error) {
					query := r.URL.Query()
					if r.Method != http.MethodGet || r.URL.Host != kismockread.MockHost ||
						r.URL.Path != orderbookPath || r.Header.Get("tr_id") != orderbookTR ||
						len(query) != 2 || query.Get("FID_COND_MRKT_DIV_CODE") != "J" || query.Get("FID_INPUT_ISCD") != "005930" {
						t.Fatalf("unexpected request %s %s TR %s", r.Method, r.URL, r.Header.Get("tr_id"))
					}
					return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(string(body)))}, nil
				})},
			}
			book, err := c.MockOrderbook(t.Context(), "005930", func() time.Time { return now })
			if !errors.Is(err, tc.err) {
				t.Fatalf("book %+v, error %v, want %v", book, err, tc.err)
			}
			if tc.err == nil && (book.Bid != 69900 || book.Ask != 69950 || now.Sub(book.At) != tc.age) {
				t.Fatalf("book %+v, age %s", book, now.Sub(book.At))
			}
			if tc.err != nil && book != (Orderbook{}) {
				t.Fatalf("a refused book leaked into the result: %+v", book)
			}
		})
	}
}

func TestMockOrderbookRejectsLiveAndInvalidSymbolBeforeTransport(t *testing.T) {
	client := Client{HTTP: &http.Client{Transport: fakeTransport(func(*http.Request) (*http.Response, error) {
		t.Fatal("refused quote reached transport")
		return nil, nil
	})}}
	if _, err := client.MockOrderbook(t.Context(), "005930", time.Now); !errors.Is(err, ErrBookRead) {
		t.Fatalf("live quote error %v", err)
	}
	client.Mock = true
	if _, err := client.MockOrderbook(t.Context(), "00593X", time.Now); !errors.Is(err, ErrBookRead) {
		t.Fatalf("invalid symbol error %v", err)
	}
}
