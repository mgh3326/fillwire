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
	"github.com/mgh3326/fillwire/internal/marketminute"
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

func inUSPlanSession(calendar *marketminute.Calendar, session string, t time.Time) bool {
	if calendar == nil {
		return false
	}
	local := t.In(quote.Eastern)
	// IEX quotes are available from 08:00 to 17:00 Eastern.
	if local.Hour() < 8 || local.Hour() >= 17 {
		return false
	}
	closeAt, openDay := calendar.USRegularClose(local.Format(time.DateOnly))
	if !openDay {
		return false
	}
	openAt := time.Date(local.Year(), local.Month(), local.Day(), 9, 30, 0, 0, quote.Eastern)
	switch session {
	case quote.SessionUSPre:
		return local.Before(openAt)
	case quote.SessionUSRegular:
		return !local.Before(openAt) && local.Before(closeAt)
	case usPost:
		// An early-close day has no Alpaca after-hours session.
		return closeAt.Hour() == 16 && !local.Before(closeAt)
	default:
		return false
	}
}

func (p v3LevelPlan) usTrigger(event feedEvent) (string, int64) {
	if p.row.Side == "buy" {
		ask := positive(event.book.Ask)
		if event.bookAskDepth > 0 && ask != nil && ask.Cmp(big.NewRat(p.TriggerPrice, 100)) <= 0 {
			return "entry", p.Buy
		}
		return "", 0
	}
	bid := positive(event.book.Bid)
	if event.bookBidDepth == 0 || bid == nil {
		return "", 0
	}
	if bid.Cmp(big.NewRat(p.Stop, 100)) <= 0 {
		if bid.Cmp(big.NewRat(p.Buy, 100)) <= 0 {
			return "stop", p.Buy
		}
		if cents, ok := usdCents(&event.book.Bid); ok {
			return "stop", cents
		}
	}
	if bid.Cmp(big.NewRat(p.Target, 100)) >= 0 && event.bookBidDepth >= p.minBidDepth {
		return "target", p.Target
	}
	return "", 0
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

// usSizedBid returns the sized bid of a US reduce quote that meets the
// trigger's expiry, session, freshness and size preconditions. It does not
// judge whether the bid fires a leg.
func (p v3LevelPlan) usSizedBid(event feedEvent, now time.Time, maxAge time.Duration) (*big.Rat, bool) {
	if p.Market != usMarket || p.row.Side != "reduce" || event.book == nil ||
		!now.Before(p.Expires) || !p.inSession(now) || !p.quoteUsable(event.book, now, maxAge) ||
		event.bookBidDepth == 0 {
		return nil, false
	}
	bid := positive(event.book.Bid)
	return bid, bid != nil
}

// usStopNotWholeCent reports a US reduce stop whose bid is at or below the
// stop, above the lower bound and not a whole cent: a stop that usdCents
// cannot price, so it fires nothing.
func (p v3LevelPlan) usStopNotWholeCent(event feedEvent, now time.Time, maxAge time.Duration) bool {
	bid, ok := p.usSizedBid(event, now, maxAge)
	if !ok || bid.Cmp(big.NewRat(p.Stop, 100)) > 0 || bid.Cmp(big.NewRat(p.Buy, 100)) <= 0 {
		return false
	}
	_, whole := usdCents(&event.book.Bid)
	return !whole
}

// usStopNotWholeCentRearms reports a quote that clears a prior diagnosis: a
// sized usable bid above the stop, or a whole-cent bid.
func (p v3LevelPlan) usStopNotWholeCentRearms(event feedEvent, now time.Time, maxAge time.Duration) bool {
	bid, ok := p.usSizedBid(event, now, maxAge)
	if !ok {
		return false
	}
	if bid.Cmp(big.NewRat(p.Stop, 100)) > 0 {
		return true
	}
	_, whole := usdCents(&event.book.Bid)
	return whole
}

type alpacaQuote struct {
	At      time.Time   `json:"t"`
	Bid     json.Number `json:"bp"`
	Ask     json.Number `json:"ap"`
	BidSize uint32      `json:"bs"`
	AskSize uint32      `json:"as"`
}

func (q alpacaQuote) event(symbol string) (feedEvent, error) {
	instrument := Instrument{usMarket, usVenue, symbol}
	bid, ask := positive(q.Bid.String()), positive(q.Ask.String())
	if !instrument.valid() || q.At.IsZero() || (bid != nil && ask != nil && bid.Cmp(ask) > 0) {
		return feedEvent{}, errors.New("invalid Alpaca quote identity or crossed touch")
	}
	bidPrice, askPrice := "", ""
	var bidDepth, askDepth int64
	if bid != nil && q.BidSize > 0 {
		bidPrice, bidDepth = q.Bid.String(), int64(q.BidSize)
	}
	if ask != nil && q.AskSize > 0 {
		askPrice, askDepth = q.Ask.String(), int64(q.AskSize)
	}
	if bidDepth == 0 && askDepth == 0 {
		return feedEvent{}, errors.New("Alpaca quote has no sized side")
	}
	return feedEvent{
		book:         &Book{instrument, q.At.UTC(), bidPrice, askPrice},
		bookBidDepth: bidDepth,
		bookAskDepth: askDepth,
	}, nil
}

var alpacaShareSizeSince = time.Date(2025, 11, 3, 0, 0, 0, 0, quote.Eastern)

func decodeAlpacaRecord(data []byte, us bool) (feedEvent, error) {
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
	if !frame.At.IsZero() && frame.At.Before(alpacaShareSizeSince) {
		if !us {
			return feedEvent{}, nil
		}
		return feedEvent{}, errors.New("Alpaca quote recordings before 2025-11-03 report round lots and are unsupported")
	}
	event, err := frame.event(frame.Symbol)
	event.bookReceived = rec.ReceivedAt
	// Keep replaying after an unusable quote.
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
		if now.Before(plan.Expires) && plan.inSession(now) {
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
