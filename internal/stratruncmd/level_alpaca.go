package stratruncmd

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net/http"
	"net/url"
	"os"
	"slices"
	"strings"
	"time"

	"github.com/mgh3326/fillwire/internal/alpaca"
	"github.com/mgh3326/fillwire/internal/quote"
)

const (
	usMarket           = "us"
	usVenue            = "US"
	usStrategySuffix   = ".e1_alpaca"
	usPost             = "us_post"
	alpacaLatestQuotes = "https://data.alpaca.markets/v2/stocks/quotes/latest"
)

func usPlanStrategy(row planRowV2) string {
	return "level_plan." + row.RuleVersion + usStrategySuffix
}

func usPlanSession(session string) bool {
	return session == quote.SessionUSPre || session == quote.SessionUSRegular || session == usPost
}

func inUSPlanSession(session string, t time.Time) bool {
	if !usPlanSession(session) {
		return false
	}
	// IEX's quote window is 08:00–17:00 Eastern. AT checks the exchange calendar.
	hour := t.In(quote.Eastern).Hour()
	if hour < 8 || hour >= 17 {
		return false
	}
	label, ok := quote.SessionLabel(usMarket, t)
	if label == quote.SessionUSAfter {
		label = usPost
	}
	return ok && label == session
}

func usdCents(text *string) (int64, bool) {
	if text == nil {
		return 0, false
	}
	value := positive(*text)
	if value == nil {
		return 0, false
	}
	value.Mul(value, big.NewRat(100, 1))
	if !value.IsInt() || !value.Num().IsInt64() {
		return 0, false
	}
	return value.Num().Int64(), true
}

type alpacaQuote struct {
	At      time.Time   `json:"t"`
	Bid     json.Number `json:"bp"`
	Ask     json.Number `json:"ap"`
	BidSize uint32      `json:"bs"`
	AskSize uint32      `json:"as"`
}

func (q alpacaQuote) event(symbol string) (feedEvent, error) {
	event, err := checkedBook(Instrument{usMarket, usVenue, symbol}, q.At, q.Bid.String(), q.Ask.String())
	event.bookBidDepth, event.bookAskDepth = int64(q.BidSize), int64(q.AskSize)
	return event, err
}

func decodeAlpacaRecord(data []byte) (feedEvent, error) {
	var rec alpaca.Record
	if err := json.Unmarshal(data, &rec); err != nil {
		return feedEvent{}, err
	}
	if rec.Kind != "quote" || rec.Stream != "market_data" {
		return feedEvent{}, nil
	}
	var frame struct {
		alpacaQuote
		Type   string `json:"T"`
		Symbol string `json:"S"`
	}
	if json.Unmarshal(rec.Data, &frame) != nil || frame.Type != "q" || rec.ReceivedAt.IsZero() {
		return feedEvent{}, errors.New("invalid Alpaca quote record")
	}
	event, err := frame.event(frame.Symbol)
	event.bookReceived = rec.ReceivedAt
	// The recorder can retain one-sided quotes. They cannot trigger an order.
	if err != nil {
		return feedEvent{}, nil
	}
	return event, nil
}

type alpacaQuoteFeed struct {
	http        *http.Client
	key, secret string
}

func newAlpacaQuoteFeed(opts options) (*alpacaQuoteFeed, error) {
	key, secret := os.Getenv(opts.alpacaKeyEnv), os.Getenv(opts.alpacaSecretEnv)
	if key == "" || secret == "" {
		return nil, errors.New("US IEX feed requires -alpaca-data-key-env and -alpaca-data-secret-env to name set credentials")
	}
	client := opts.alpacaHTTP
	if client == nil {
		client = &http.Client{
			Transport:     directTransport(),
			Timeout:       5 * time.Second,
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		}
	}
	return &alpacaQuoteFeed{client, key, secret}, nil
}

func (f *alpacaQuoteFeed) latest(ctx context.Context, symbols []string) (map[string]json.RawMessage, error) {
	query := url.Values{"symbols": {strings.Join(symbols, ",")}, "feed": {"iex"}, "currency": {"USD"}}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, alpacaLatestQuotes+"?"+query.Encode(), nil)
	if err != nil {
		return nil, errors.New("invalid Alpaca IEX request")
	}
	req.Header.Set("APCA-API-KEY-ID", f.key)
	req.Header.Set("APCA-API-SECRET-KEY", f.secret)
	resp, err := f.http.Do(req)
	if err != nil {
		return nil, errors.New("Alpaca IEX quote request failed")
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("Alpaca IEX quote request returned HTTP %d", resp.StatusCode)
	}
	const limit = 1 << 20
	var result struct {
		Quotes   map[string]json.RawMessage `json:"quotes"`
		Currency string                     `json:"currency"`
	}
	raw, err := io.ReadAll(io.LimitReader(resp.Body, limit+1))
	if err != nil || len(raw) > limit || json.Unmarshal(raw, &result) != nil || result.Quotes == nil ||
		(result.Currency != "" && result.Currency != "USD") {
		return nil, errors.New("invalid Alpaca IEX quote response")
	}
	return result.Quotes, nil
}

func (f *alpacaQuoteFeed) poll(ctx context.Context, plans map[Instrument]v3LevelPlan, now time.Time, handle func(feedEvent) error, stderr io.Writer) error {
	var symbols []string
	for _, plan := range plans {
		if now.Before(plan.Expires) && inUSPlanSession(plan.Session, now) {
			symbols = append(symbols, plan.Symbol)
		}
	}
	slices.Sort(symbols)
	for batch := range slices.Chunk(symbols, 100) {
		quotes, err := f.latest(ctx, batch)
		if err != nil {
			if ctx.Err() == nil {
				fmt.Fprintln(stderr, "stratrun: level_plan:", err)
			}
			return ctx.Err()
		}
		for _, symbol := range batch {
			var q alpacaQuote
			if json.Unmarshal(quotes[symbol], &q) != nil {
				continue
			}
			event, err := q.event(symbol)
			if err != nil {
				continue
			}
			if err := handle(event); err != nil {
				return err
			}
		}
	}
	return nil
}
