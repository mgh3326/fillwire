package binancespotdemo

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"
)

func userinfo() *url.Userinfo { return url.User("someone") }

const tradeRow = `{"symbol":"BTCUSDT","id":%d,"orderId":28,"orderListId":-1,"price":"50000.12345678",
"qty":"0.00100000","quoteQty":"50.00012345","commission":"0.00000100","commissionAsset":"BTC",
"time":1767323045100,"isBuyer":true,"isMaker":false,"isBestMatch":true}`

func tradeRows(n int) string {
	rows := make([]string, n)
	for i := range rows {
		rows[i] = fmt.Sprintf(tradeRow, i)
	}
	return "[" + strings.Join(rows, ",") + "]"
}

func TestTradePages(t *testing.T) {
	for _, tc := range []struct {
		rows     int
		complete bool
	}{{0, true}, {999, true}, {1000, false}} {
		c, f := newFake(t, answer(200, tradeRows(tc.rows)))
		byOrder, err := c.TradesByOrder(context.Background(), "BTCUSDT", 28)
		if err != nil || len(byOrder.Trades) != tc.rows || byOrder.Complete != tc.complete {
			t.Fatalf("by order, %d rows: len=%d complete=%v err=%v", tc.rows, len(byOrder.Trades), byOrder.Complete, err)
		}
		since, err := c.TradesSince(context.Background(), "BTCUSDT", testTime)
		if err != nil || len(since.Trades) != tc.rows || since.Complete != tc.complete {
			t.Fatalf("since, %d rows: len=%d complete=%v err=%v", tc.rows, len(since.Trades), since.Complete, err)
		}
		got := f.requests()
		if !strings.HasPrefix(got[0].query, "symbol=BTCUSDT&orderId=28&limit=1000&recvWindow=5000&") ||
			!strings.HasPrefix(got[1].query, "symbol=BTCUSDT&startTime=1767323045006&limit=1000&recvWindow=5000&") {
			t.Fatalf("queries %s / %s", got[0].query, got[1].query)
		}
		if tc.rows > 0 {
			want := Trade{Symbol: "BTCUSDT", OrderID: 28, Price: dec("50000.12345678"), Quantity: dec("0.001"),
				QuoteQuantity: dec("50.00012345"), Commission: dec("0.000001"), CommissionAsset: "BTC",
				Time: time.UnixMilli(1767323045100).UTC(), IsBuyer: true}
			if since.Trades[0] != want {
				t.Fatalf("trade = %+v", since.Trades[0])
			}
		}
	}
	row := fmt.Sprintf(tradeRow, 1)
	for name, body := range map[string]string{
		"null":           "null",
		"object":         "{}",
		"null row":       "[null]",
		"no side":        "[" + strings.Replace(row, `"isBuyer":true,`, "", 1) + "]",
		"another symbol": "[" + strings.Replace(row, "BTCUSDT", "ETHUSDT", 1) + "]",
		"another order":  "[" + strings.Replace(row, `"orderId":28`, `"orderId":29`, 1) + "]",
		"bad quantity":   "[" + strings.Replace(row, `"0.00100000"`, `"-1"`, 1) + "]",
	} {
		c, _ := newFake(t, answer(200, body))
		if page, err := c.TradesByOrder(context.Background(), "BTCUSDT", 28); err == nil || page.Complete {
			t.Errorf("%s: page=%+v err=%v", name, page, err)
		}
	}
	c, f := newFake(t, answer(200, "[]"))
	_, orderErr := c.TradesByOrder(context.Background(), "BTCUSDT", -1)
	_, timeErr := c.TradesSince(context.Background(), "BTCUSDT", time.Time{})
	if !errors.Is(orderErr, ErrNotSent) || !errors.Is(timeErr, ErrNotSent) || len(f.requests()) != 0 {
		t.Fatalf("bad input: %v / %v", orderErr, timeErr)
	}
}

func TestAccountBalances(t *testing.T) {
	// One amount is a JSON number beyond float64 precision.
	c, _ := newFake(t, answer(200, `{"canTrade":true,"accountType":"SPOT","uid":1,"balances":[
{"asset":"BTC","free":"4723846.89208129","locked":"0.00000001"},
{"asset":"USDT","free":9007199254740993.12345678,"locked":"0.00000000"}]}`))
	got, err := c.Account(context.Background())
	if err != nil || len(got) != 2 {
		t.Fatalf("%+v %v", got, err)
	}
	if got["BTC"].Free.String() != "4723846.89208129" || got["BTC"].Locked.String() != "0.00000001" ||
		got["USDT"].Free.String() != "9007199254740993.12345678" || got["USDT"].Locked.String() != "0" {
		t.Fatalf("balances = %+v", got)
	}
	stored, err := json.Marshal(got["BTC"])
	var back Balance
	if err != nil || json.Unmarshal(stored, &back) != nil || back != got["BTC"] {
		t.Fatalf("stored %s: %v", stored, err)
	}
	for name, body := range map[string]string{
		"no balances": `{}`,
		"null":        `{"balances":null}`,
		"twice":       `{"balances":[{"asset":"BTC","free":"1","locked":"0"},{"asset":"BTC","free":"2","locked":"0"}]}`,
		"no locked":   `{"balances":[{"asset":"BTC","free":"1"}]}`,
		"exponent":    `{"balances":[{"asset":"BTC","free":1e5,"locked":"0"}]}`,
	} {
		c, _ := newFake(t, answer(200, body))
		if got, err := c.Account(context.Background()); err == nil || got != nil {
			t.Errorf("%s: %+v %v", name, got, err)
		}
	}
}

func TestTickerTimeAndOpenOrders(t *testing.T) {
	c, _ := newFake(t, func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v3/ticker/bookTicker":
			answer(200, `{"symbol":"BTCUSDT","bidPrice":"4.00000000","bidQty":"431.00000000","askPrice":"4.00000200","askQty":"9.00000000"}`)(w, r)
		case "/api/v3/time":
			answer(200, `{"serverTime":1499827319559}`)(w, r)
		default:
			answer(200, "["+orderBody+"]")(w, r)
		}
	})
	ticker, err := c.BookTicker(context.Background(), "BTCUSDT")
	if err != nil || ticker.AskPrice.String() != "4.000002" || ticker.BidQuantity.String() != "431" {
		t.Fatalf("ticker %+v %v", ticker, err)
	}
	now, err := c.ServerTime(context.Background())
	if err != nil || now.UnixMilli() != 1499827319559 {
		t.Fatalf("time %v %v", now, err)
	}
	orders, err := c.OpenOrders(context.Background(), "BTCUSDT")
	if err != nil || len(orders) != 1 || orders[0].ClientOrderID != "zone-1" || orders[0].OrderID != 28 {
		t.Fatalf("orders %+v %v", orders, err)
	}
	c, _ = newFake(t, answer(200, "null"))
	if orders, err := c.OpenOrders(context.Background(), "BTCUSDT"); err == nil || orders != nil {
		t.Fatalf("null open orders: %+v %v", orders, err)
	}
}

const (
	priceFilter    = `{"filterType":"PRICE_FILTER","minPrice":"0.00000001","maxPrice":"1000.00000000","tickSize":"0.00000001"}`
	lotFilter      = `{"filterType":"LOT_SIZE","minQty":"0.00100000","maxQty":"100000.00000000","stepSize":"0.00100000"}`
	minNotional    = `{"filterType":"MIN_NOTIONAL","minNotional":"0.00100000","applyToMarket":true,"avgPriceMins":5}`
	notionalFilter = `{"filterType":"NOTIONAL","minNotional":"0.00200000","applyMinToMarket":false,"maxNotional":"10000.00000000","avgPriceMins":5}`
	otherFilter    = `{"filterType":"MAX_NUM_ORDERS","maxNumOrders":25}`
)

func exchangeInfo(filters ...string) string {
	return `{"timezone":"UTC","rateLimits":[],"symbols":[{"symbol":"ETHBTC","status":"TRADING","filters":[` +
		strings.Join(filters, ",") + `]}]}`
}

func TestFiltersFromExchangeInfo(t *testing.T) {
	c, f := newFake(t, answer(200, exchangeInfo(priceFilter, lotFilter, minNotional, notionalFilter, otherFilter)))
	got, err := c.Filters(context.Background(), "ETHBTC")
	want := Filters{Symbol: "ETHBTC", Status: "TRADING", MinPrice: dec("0.00000001"), MaxPrice: dec("1000"),
		TickSize: dec("0.00000001"), MinQuantity: dec("0.001"), MaxQuantity: dec("100000"), StepSize: dec("0.001"),
		MinNotional: dec("0.002"), MaxNotional: dec("10000")}
	if err != nil || got != want {
		t.Fatalf("filters = %+v err=%v", got, err)
	}
	if q := f.requests()[0].query; q != "symbol=ETHBTC" {
		t.Fatalf("query = %s", q)
	}
	for _, notional := range []string{minNotional, notionalFilter} {
		c, _ := newFake(t, answer(200, exchangeInfo(priceFilter, lotFilter, notional)))
		if _, err := c.Filters(context.Background(), "ETHBTC"); err != nil {
			t.Errorf("one notional filter: %v", err)
		}
	}
	for name, body := range map[string]string{
		"no price filter": exchangeInfo(lotFilter, minNotional),
		"no lot size":     exchangeInfo(priceFilter, minNotional),
		"no notional":     exchangeInfo(priceFilter, lotFilter),
		"no tick":         exchangeInfo(strings.Replace(priceFilter, `,"tickSize":"0.00000001"`, "", 1), lotFilter, minNotional),
		"zero step":       exchangeInfo(priceFilter, strings.Replace(lotFilter, `"stepSize":"0.00100000"`, `"stepSize":"0"`, 1), minNotional),
		"twice":           exchangeInfo(priceFilter, priceFilter, lotFilter, minNotional),
		"no status":       strings.Replace(exchangeInfo(priceFilter, lotFilter, minNotional), `"status":"TRADING",`, "", 1),
		"another symbol":  strings.Replace(exchangeInfo(priceFilter, lotFilter, minNotional), "ETHBTC", "BNBBTC", 1),
		"no symbol":       `{"symbols":[]}`,
	} {
		c, _ := newFake(t, answer(200, body))
		if _, err := c.Filters(context.Background(), "ETHBTC"); err == nil {
			t.Errorf("%s: no error", name)
		}
	}
}

func TestMaxNotionalFromExchangeInfo(t *testing.T) {
	maximum := func(field string) string {
		return strings.Replace(notionalFilter, `"maxNotional":"10000.00000000",`, field, 1)
	}
	for _, tc := range []struct {
		name      string
		filters   []string
		want      string
		malformed bool
	}{
		{"present", []string{notionalFilter}, "10000", false},
		{"absent", []string{maximum("")}, "0", false},
		{"zero", []string{maximum(`"maxNotional":"0",`)}, "0", false},
		{"zero with decimals", []string{maximum(`"maxNotional":"0.00000000",`)}, "0", false},
		{"equal to the minimum", []string{maximum(`"maxNotional":"0.002",`)}, "0.002", false},
		{"MIN_NOTIONAL only", []string{minNotional}, "0", false},
		{"MIN_NOTIONAL has none", []string{strings.Replace(minNotional, `"avgPriceMins":5`, `"maxNotional":"5"`, 1)}, "0", false},
		{"negative", []string{maximum(`"maxNotional":"-1",`)}, "", true},
		{"not a number", []string{maximum(`"maxNotional":"many",`)}, "", true},
		{"below the minimum", []string{maximum(`"maxNotional":"0.00199999",`)}, "", true},
		{"below a later MIN_NOTIONAL", []string{maximum(`"maxNotional":"0.002",`),
			strings.Replace(minNotional, "0.00100000", "0.00300000", 1)}, "", true},
	} {
		c, _ := newFake(t, answer(200, exchangeInfo(append([]string{priceFilter, lotFilter}, tc.filters...)...)))
		got, err := c.Filters(context.Background(), "ETHBTC")
		if tc.malformed {
			if err == nil || !strings.Contains(err.Error(), "malformed") || got != (Filters{}) {
				t.Errorf("%s: filters=%+v err=%v, want malformed", tc.name, got, err)
			}
			continue
		}
		if err != nil || got.MaxNotional.String() != tc.want {
			t.Errorf("%s: maximum=%s err=%v, want %s", tc.name, got.MaxNotional, err, tc.want)
		}
	}
}

func TestFitRoundsDownAndNamesTheMinimum(t *testing.T) {
	filters := Filters{Symbol: "ETHBTC", Status: "TRADING", MinPrice: dec("0.00000100"), MaxPrice: dec("1000"),
		TickSize: dec("0.00000001"), MinQuantity: dec("0.001"), MaxQuantity: dec("100"), StepSize: dec("0.001"),
		MinNotional: dec("0.0001")}
	coarse := filters
	coarse.TickSize, coarse.StepSize, coarse.MinQuantity = dec("0.05"), dec("5"), dec("5")
	capped := filters
	capped.MaxNotional = dec("2")
	noTick := filters
	noTick.TickSize, noTick.MinPrice, noTick.MaxPrice = Decimal{}, Decimal{}, Decimal{}
	for _, tc := range []struct {
		name                string
		filters             Filters
		price, quantity     string
		wantPrice, wantSize string
		rule                Rule
	}{
		{"on the step", filters, "0.03456789", "1.234", "0.03456789", "1.234", ""},
		{"both go down", filters, "0.034567899999", "1.2349999999", "0.03456789", "1.234", ""},
		{"eight decimals kept", filters, "999.99999999", "99.999", "999.99999999", "99.999", ""},
		{"coarse steps go down", coarse, "1.0999", "14.999", "1.05", "10", ""},
		{"no tick rule", noTick, "0.000000123456789", "1000000", "", "", RuleMaxQuantity},
		{"no tick rule keeps the price", noTick, "0.000123456789", "1", "0.000123456789", "1", ""},
		{"below the minimum quantity", filters, "1", "0.000999999", "", "", RuleMinQuantity},
		{"rounds to no quantity", coarse, "1", "4.999", "", "", RuleMinQuantity},
		{"below the minimum notional", filters, "0.00999999", "0.01", "", "", RuleMinNotional},
		{"rounds to no price", coarse, "0.000019", "5", "", "", RuleMinPrice},
		{"rounding drops below the notional", filters, "0.0099", "0.010999", "", "", RuleMinNotional},
		{"exactly the minimum notional", filters, "0.01", "0.01", "0.01", "0.01", ""},
		{"below the minimum price", filters, "0.00000099", "100", "", "", RuleMinPrice},
		{"above the maximum price", filters, "1000.00000001", "1", "", "", RuleMaxPrice},
		{"above the maximum quantity", filters, "1", "100.001", "", "", RuleMaxQuantity},
		{"not loaded", Filters{}, "1", "1", "", "", RuleFilters},
		{"just above the maximum notional", capped, "1.00000001", "2", "", "", RuleMaxNotional},
		{"exactly the maximum notional", capped, "1", "2", "1", "2", ""},
		{"quantity rounds down to the maximum notional", capped, "1", "2.000999", "1", "2", ""},
		{"price rounds down to the maximum notional", capped, "1.000000009", "2", "1", "2", ""},
		{"maximum quantity comes first", capped, "1", "100.001", "", "", RuleMaxQuantity},
	} {
		price, quantity, err := tc.filters.Fit(dec(tc.price), dec(tc.quantity))
		if tc.rule != "" {
			var failed *FilterError
			if !errors.As(err, &failed) || failed.Rule != tc.rule || price != (Decimal{}) || quantity != (Decimal{}) {
				t.Errorf("%s: %s %s %v, want rule %q", tc.name, price, quantity, err, tc.rule)
			}
			continue
		}
		if err != nil || price.String() != tc.wantPrice || quantity.String() != tc.wantSize {
			t.Errorf("%s: %s %s %v, want %s %s", tc.name, price, quantity, err, tc.wantPrice, tc.wantSize)
		}
	}
}

func TestParseDecimal(t *testing.T) {
	for in, want := range map[string]string{
		"0": "0", "0.00000000": "0", "00.10": "0.1", "100": "100", "100.000": "100", "0.00000001": "0.00000001",
		"123456789012345678.12345678": "123456789012345678.12345678",
	} {
		got, err := ParseDecimal(in)
		if err != nil || got.String() != want {
			t.Errorf("%q = %s %v, want %s", in, got, err, want)
		}
	}
	for _, in := range []string{"", ".", "1.", ".1", "-1", "+1", "1e3", " 1", "1 ", "1\n", "0x10", "1_000", "NaN",
		strings.Repeat("1", 65)} {
		if got, err := ParseDecimal(in); err == nil {
			t.Errorf("%q = %s, want an error", in, got)
		}
	}
	if dec("2").Cmp(dec("10")) >= 0 || dec("0.0").Sign() != 0 || dec("0") != (Decimal{}) {
		t.Error("comparison is wrong")
	}
}

func TestUID(t *testing.T) {
	for _, tc := range []struct {
		name, body string
		want       int64
	}{
		{"account", `{"uid":9007199254740993,"accountType":"SPOT","balances":[]}`, 9007199254740993},
		{"missing", `{}`, 0},
		{"null", `{"uid":null}`, 0},
		{"zero", `{"uid":0}`, 0},
		{"negative", `{"uid":-1}`, 0},
		{"text", `{"uid":"9007199254740993"}`, 0},
		{"fraction", `{"uid":1.5}`, 0},
		{"overflow", `{"uid":9223372036854775808}`, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, exchange := newFake(t, answer(200, tc.body))
			got, err := c.UID(t.Context())
			if got != tc.want || (err == nil) != (tc.want != 0) {
				t.Fatalf("UID = %d, %v; want %d", got, err, tc.want)
			}
			calls := exchange.requests()
			if len(calls) != 1 || calls[0].method != http.MethodGet || calls[0].path != "/api/v3/account" ||
				!strings.HasPrefix(calls[0].query, "recvWindow=5000&timestamp=1767323045006&signature=") {
				t.Fatalf("requests: %+v", calls)
			}
		})
	}
}
