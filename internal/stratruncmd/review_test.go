package stratruncmd

import (
	"bytes"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"
)

func TestCredentialClientsBypassEnvironmentProxy(t *testing.T) {
	if endpoint := os.Getenv("STRATRUN_TEST_ENDPOINT"); endpoint != "" {
		watch, err := loadWatchlist(t.Context(), endpoint, "", "fixture-token")
		if err != nil || len(watch) != 4 {
			t.Errorf("registry watchlist = %d, %v", len(watch), err)
		}
		testMockRun(t, true)
		return
	}
	registry := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer fixture-token" {
			t.Error("registry did not receive bearer token")
		}
		w.Write(fixture(t, "testdata/watchlist.json"))
	}))
	defer registry.Close()
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		t.Error("credential-bearing request reached environment proxy")
		w.WriteHeader(http.StatusBadGateway)
	}))
	defer proxy.Close()
	endpoint := strings.Replace(registry.URL, "127.0.0.1", "localhost.", 1)
	cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestCredentialClientsBypassEnvironmentProxy$")
	cmd.Env = append(os.Environ(), "HTTP_PROXY="+proxy.URL, "NO_PROXY=", "STRATRUN_TEST_ENDPOINT="+endpoint)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("direct client check failed: %v\n%s", err, out)
	}
}

func TestUpbitSubWonRecorderFrame(t *testing.T) {
	line := `{"kind":"trade","market":"KRW-DOGE","received_at":"2026-11-24T00:03:00Z","raw":{"type":"trade","code":"KRW-DOGE","timestamp":1795478400000,"trade_price":0.125,"trade_volume":0.1}}`
	ev, err := decodeLine([]byte(line))
	if err != nil || ev.trade == nil || ev.trade.price != "0.125" || ev.trade.Symbol != "KRW-DOGE" {
		t.Fatalf("Upbit trade = %+v, %v", ev, err)
	}
}

func TestBinanceNumericRecorderFrames(t *testing.T) {
	for _, kind := range []string{"aggTrade", "bookTicker"} {
		payload := bytes.TrimSpace(fixture(t, "../binancedemo/testdata/"+kind+".json"))
		payload = []byte(strings.NewReplacer(`"0.0024"`, "0.0024", `"0.0026"`, "0.0026",
			`"0.001"`, "0.001", `"100"`, "100").Replace(string(payload)))
		row := fmt.Sprintf(`{"kind":"market_frame","received_at":"2026-11-24T00:00:00Z","stream":"btcusdt@%s","symbol":"BTCUSDT","payload":%s}`, kind, payload)
		ev, err := decodeLine([]byte(row))
		if err != nil || (ev.trade == nil && ev.book == nil) {
			t.Fatalf("Binance %s = %+v, %v", kind, ev, err)
		}
	}
}

func TestFormingBarIncludesOutOfOrderTrades(t *testing.T) {
	var bar formingBar
	at := time.Date(2026, 11, 24, 0, 0, 0, 0, time.UTC)
	bar.add(trade{at: at.Add(20 * time.Second), price: "100", qty: "1"})
	bar.add(trade{at: at.Add(10 * time.Second), price: "200", qty: "2"})
	got := bar.add(trade{at: at.Add(time.Minute), price: "150", qty: "1"})
	if got == nil || got.Open != "200" || got.High != "200" || got.Low != "100" || got.Close != "100" || got.Volume != "3" {
		t.Fatalf("closed bar = %+v", got)
	}
	bar.add(trade{at: at.Add(30 * time.Second), price: "1", qty: "10"})
	if got := bar.add(trade{at: at.Add(2 * time.Minute), price: "151", qty: "1"}); got.Low != "150" || got.Volume != "1" {
		t.Fatalf("next bar = %+v", got)
	}
}

func TestUpbitReconnectSkipsPartialMinute(t *testing.T) {
	var in, log, stderr bytes.Buffer
	at := time.Date(2026, 11, 24, 0, 0, 30, 0, time.UTC)
	fmt.Fprintf(&in, `{"kind":"connected","market":"KRW-BTC","received_at":%q}`+"\n", at.Format(time.RFC3339))
	for n, price := range []int{100, 150, 160, 161} {
		ts := at.Add(time.Duration(n) * time.Minute)
		fmt.Fprintf(&in, `{"kind":"trade","market":"KRW-BTC","received_at":%q,"raw":{"type":"trade","code":"KRW-BTC","timestamp":%d,"trade_price":%d,"trade_volume":1}}`+"\n", ts.Format(time.RFC3339), ts.UnixMilli(), price)
	}
	if code := Run(t.Context(), []string{"-watchlist-fixture", "testdata/watchlist.json"}, &in, &log, &stderr); code != 0 {
		t.Fatalf("exit %d: %s", code, &stderr)
	}
	if strings.Count(log.String(), "\n") != 1 || !strings.Contains(log.String(), `"limit_price":"160"`) {
		t.Fatalf("decisions = %s", &log)
	}
}

type bookWitness struct{ books []Book }

func (*bookWitness) OnBar(Bar) *Desired { return nil }

func (w *bookWitness) OnBook(book Book) *Desired {
	w.books = append(w.books, book)
	return nil
}

func TestKISBooksWithSameExchangeSecond(t *testing.T) {
	w := &bookWitness{}
	i := Instrument{"kr", "KRX", "005930"}
	r := runner{strategy: w, watch: watchlist{i: {}}, lastBook: make(map[Instrument]time.Time)}
	line, _, _ := bytes.Cut(fixture(t, "../bookfeed/testdata/stream.jsonl"), []byte("\n"))
	for _, input := range [][]byte{line, []byte(strings.NewReplacer(
		`"ts_received":"2026-11-02T00:00:00+00:00"`, `"ts_received":"2026-11-02T00:00:00.500+00:00"`,
		`"bid_qty_1":"10"`, `"bid_qty_1":"11"`,
		`"bid_price_1":"70000"`, `"bid_price_1":"70100"`,
	).Replace(string(line)))} {
		event, err := decodeLine(input)
		if err != nil {
			t.Fatal(err)
		}
		if err := r.handle(event); err != nil {
			t.Fatal(err)
		}
	}
	if len(w.books) != 2 || w.books[1].Bid != "70100" || !w.books[0].At.Equal(w.books[1].At) {
		t.Fatalf("books = %+v", w.books)
	}
}
