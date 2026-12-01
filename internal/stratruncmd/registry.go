package stratruncmd

import (
	"context"
	"errors"
	"io"
	"math/big"
	"net/http"
	"net/url"
	"os"
	"slices"
	"time"

	"github.com/mgh3326/fillwire/internal/exec"
	"github.com/mgh3326/fillwire/internal/jsonx"
	"github.com/mgh3326/fillwire/internal/netpolicy"
)

// registryFile is the provisional hk 7454 read contract. Monetary values
// are in the instrument's quote currency, and quantity_step is in base units.
type registryFile struct {
	Watchlist []watchEntry `json:"watchlist"`
}

type watchEntry struct {
	Instrument
	Sides        []exec.Side `json:"sides"`
	Budget       string      `json:"budget"`
	QuantityStep string      `json:"quantity_step"`
	MaxBuy       string      `json:"max_buy_price,omitempty"`
	MinSell      string      `json:"min_sell_price,omitempty"`
}

type watchlist map[Instrument]watchEntry

// readRegistry sends the token as a bearer credential, or in the named header.
func readRegistry(ctx context.Context, endpoint, fixture, token, header string) ([]byte, error) {
	var reader io.ReadCloser
	if fixture != "" {
		file, err := os.Open(fixture)
		if err != nil {
			return nil, err
		}
		reader = file
	} else {
		u, err := url.Parse(endpoint)
		if err != nil || u.Hostname() == "" || u.User != nil || u.Fragment != "" ||
			(u.Scheme != "https" && !(u.Scheme == "http" && netpolicy.IsLoopbackHost(u.Hostname()))) {
			return nil, errors.New("invalid registry endpoint")
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
		if err != nil {
			return nil, errors.New("invalid registry request")
		}
		switch {
		case token == "":
		case header != "":
			req.Header.Set(header, token)
		default:
			req.Header.Set("Authorization", "Bearer "+token)
		}
		client := &http.Client{
			Transport:     directTransport(),
			Timeout:       5 * time.Second,
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		}
		defer client.CloseIdleConnections()
		resp, err := client.Do(req)
		if err != nil {
			return nil, errors.New("registry GET failed")
		}
		if resp.StatusCode != http.StatusOK {
			resp.Body.Close()
			return nil, errors.New("registry GET did not return 200")
		}
		reader = resp.Body
	}
	defer reader.Close()
	const max = 1 << 20
	data, err := io.ReadAll(io.LimitReader(reader, max+1))
	if err != nil || len(data) > max {
		return nil, errors.New("registry unreadable or too large")
	}
	return data, nil
}

func loadWatchlist(ctx context.Context, endpoint, fixture, token string) (watchlist, error) {
	data, err := readRegistry(ctx, endpoint, fixture, token, "")
	if err != nil {
		return nil, err
	}
	var registry registryFile
	if err := jsonx.DecodeStrict(data, &registry); err != nil {
		return nil, errors.New("invalid watchlist JSON")
	}
	watch := make(watchlist, len(registry.Watchlist))
	for _, e := range registry.Watchlist {
		if !e.Instrument.valid() || positive(e.Budget) == nil || positive(e.QuantityStep) == nil ||
			(e.MaxBuy != "" && positive(e.MaxBuy) == nil) || (e.MinSell != "" && positive(e.MinSell) == nil) {
			return nil, errors.New("invalid watchlist instrument, budget, quantity step or price bound")
		}
		for _, side := range e.Sides {
			if side != exec.Buy && side != exec.Sell {
				return nil, errors.New("invalid watchlist side")
			}
		}
		if _, exists := watch[e.Instrument]; exists {
			return nil, errors.New("duplicate watchlist instrument")
		}
		watch[e.Instrument] = e
	}
	return watch, nil
}

func (w watchEntry) clamp(d Desired) (Desired, bool) {
	price, qty := positive(d.Price), positive(d.Qty)
	if price == nil || qty == nil || d.Reason == "" || !slices.Contains(w.Sides, d.Side) {
		return Desired{}, false
	}
	if (d.Side == exec.Buy && w.MaxBuy != "" && price.Cmp(decimal(w.MaxBuy)) > 0) ||
		(d.Side == exec.Sell && w.MinSell != "" && price.Cmp(decimal(w.MinSell)) < 0) {
		return Desired{}, false
	}
	qty = minRat(qty, new(big.Rat).Quo(decimal(w.Budget), price))
	step := decimal(w.QuantityStep)
	units := new(big.Rat).Quo(qty, step)
	whole := new(big.Int).Quo(units.Num(), units.Denom())
	if whole.Sign() <= 0 {
		return Desired{}, false
	}
	d.Qty = new(big.Rat).Mul(new(big.Rat).SetInt(whole), step).FloatString(stepPrecision(w.QuantityStep))
	return d, true
}

func minRat(a, b *big.Rat) *big.Rat {
	if a.Cmp(b) <= 0 {
		return a
	}
	return b
}

func stepPrecision(step string) int {
	for i, ch := range step {
		if ch == '.' {
			return len(step) - i - 1
		}
	}
	return 0
}

// Both credential-bearing clients connect directly. In particular, Go's
// environment proxy bypass and netpolicy do not normalize localhost alike.
func directTransport() *http.Transport {
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.Proxy = nil
	return transport
}
