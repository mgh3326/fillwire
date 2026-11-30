package kistape

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"

	"github.com/mgh3326/fillwire/internal/jsonx"
	"github.com/mgh3326/fillwire/internal/netpolicy"
)

// fetchTimeout bounds one research-minutes targets GET.
const fetchTimeout = 5 * time.Second

// maxTargetsBytes bounds a targets response or file.
const maxTargetsBytes = 1 << 20

// ErrTargetsInvalid marks a target document or response whose content is
// structurally wrong (bad JSON, an invalid or duplicated row, a market
// mismatch) — a configuration failure. Transport, status and
// no-targets-yet answers are plain errors so the module retries them.
var ErrTargetsInvalid = errors.New("kistape: invalid targets")

// targetsDocument is the auto_trader build_targets shape the static file and
// a compatible targets_url upstream share:
// {"targets":[{"market":"kr","symbol":"005930","venue":"KRX"},...]}.
type targetsDocument struct {
	Targets []Target `json:"targets"`
}

// LoadTargetsFile reads a static target list in the build_targets shape.
func LoadTargetsFile(path string) ([]Target, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("kistape: targets file unreadable: %w", err)
	}
	return decodeTargets(data)
}

// ValidateTargetsURL reports whether base is an allowed targets endpoint URL:
// https, or plain http to a loopback host only. The endpoint carries no
// credential, but a remote http URL would expose the target list request
// pattern; the policy matches the ingest and gatewayd URL checks.
func ValidateTargetsURL(raw string) error {
	u, err := url.Parse(strings.TrimSpace(raw))
	if err != nil || u.Host == "" {
		return errors.New("kistape: invalid targets_url")
	}
	if u.User != nil {
		return errors.New("kistape: targets_url must not carry credentials")
	}
	switch u.Scheme {
	case "https":
		return nil
	case "http":
		if netpolicy.IsLoopbackHost(u.Hostname()) {
			return nil
		}
	}
	return errors.New("kistape: targets_url requires https or a loopback host")
}

// DefaultTargetsTokenHeader is the header the research-minutes ingest token
// travels on when auto_trader uses its default
// RESEARCH_MINUTES_INGEST_TOKEN_HEADER (hk 6343, app/core/config.py).
const DefaultTargetsTokenHeader = "X-Research-Minutes-Ingest-Token"

// FetchTargets GETs the research-minutes targets endpoint once per market
// (GET <base>?market=kr and ?market=us, hk 6343) and merges the lists. header
// and token carry the machine credential AuthMiddleware requires; empty token
// is allowed only for a compatible upstream that serves the static schema.
// usVenues maps a US symbol (DB dot form) to its venue; the endpoint's
// targeted_symbols carry none, so a US symbol without a map entry is skipped
// and named through warn. Requests never follow a redirect, whatever the
// supplied client allows. client may be nil for the default transport.
func FetchTargets(ctx context.Context, client *http.Client, base, header, token string, usVenues map[string]string, warn func(string, ...any)) ([]Target, error) {
	if err := ValidateTargetsURL(base); err != nil {
		return nil, err
	}
	if client == nil {
		client = &http.Client{Timeout: fetchTimeout}
	} else {
		clone := *client
		client = &clone
	}
	// The URL policy is checked on the original target; a redirect could turn
	// it into a remote cleartext fetch, so redirects are refused outright.
	client.CheckRedirect = func(*http.Request, []*http.Request) error {
		return http.ErrUseLastResponse
	}
	var out []Target
	for _, market := range []string{MarketKR, MarketUS} {
		targets, err := fetchTargetsMarket(ctx, client, base, header, token, market, usVenues, warn)
		if err != nil {
			return nil, err
		}
		out = append(out, targets...)
	}
	if len(out) == 0 {
		// An upstream with no targets right now is a transient answer, not a
		// configuration failure: the module retries.
		return nil, errors.New("kistape: targets endpoint returned no targets")
	}
	return out, nil
}

func fetchTargetsMarket(ctx context.Context, client *http.Client, base, header, token, market string, usVenues map[string]string, warn func(string, ...any)) ([]Target, error) {
	u, err := url.Parse(base)
	if err != nil {
		return nil, errors.New("kistape: invalid targets_url")
	}
	q := u.Query()
	q.Set("market", market)
	u.RawQuery = q.Encode()
	callCtx, cancel := context.WithTimeout(ctx, fetchTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(callCtx, http.MethodGet, u.String(), nil)
	if err != nil {
		return nil, errors.New("kistape: invalid targets_url")
	}
	if token != "" {
		req.Header.Set(header, token)
	}
	resp, err := client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("kistape: targets fetch failed: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("kistape: targets fetch status %d", resp.StatusCode)
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, maxTargetsBytes+1))
	if err != nil {
		return nil, fmt.Errorf("kistape: targets read failed: %w", err)
	}
	if len(data) > maxTargetsBytes {
		return nil, errors.New("kistape: targets response too large")
	}
	return decodeEndpointTargets(data, market, usVenues, warn)
}

// endpointPayload accepts both target-list shapes: the static
// build_targets-shape {"targets":[{market,symbol,venue}]} a compatible
// upstream may serve, and the research-minutes endpoint's targets_report
// (hk 6343): {"targeted_symbols":[...], "targets_by_origin":{...},
// "targets_tiers":[...], "market":"kr", "generated_at":"...", "errors":[...]}.
type endpointPayload struct {
	Market          string   `json:"market"`
	Targets         []Target `json:"targets"`
	TargetedSymbols []string `json:"targeted_symbols"`
	NXTEligible     []string `json:"nxt_eligible"`
}

func decodeEndpointTargets(data []byte, market string, usVenues map[string]string, warn func(string, ...any)) ([]Target, error) {
	var doc endpointPayload
	// Tolerant on purpose: the research-minutes payload carries fields this
	// lane does not read (targets_by_origin, targets_tiers, errors, ...).
	if err := json.Unmarshal(data, &doc); err != nil {
		return nil, fmt.Errorf("%w: targets response is not a valid targets document", ErrTargetsInvalid)
	}
	if len(doc.Targets) > 0 {
		return validateTargets(doc.Targets)
	}
	if doc.TargetedSymbols == nil {
		return nil, errors.New("kistape: targets response carries no targets")
	}
	if doc.Market != "" && doc.Market != market {
		return nil, fmt.Errorf("%w: targets response market %q, requested %s", ErrTargetsInvalid, doc.Market, market)
	}
	eligible := make(map[string]bool, len(doc.NXTEligible))
	for _, symbol := range doc.NXTEligible {
		eligible[strings.TrimSpace(symbol)] = true
	}
	out := make([]Target, 0, len(doc.TargetedSymbols))
	for _, symbol := range doc.TargetedSymbols {
		symbol = strings.TrimSpace(symbol)
		switch market {
		case MarketKR:
			out = append(out, Target{Market: MarketKR, Symbol: symbol, Venue: "KRX", NXTEligible: eligible[symbol]})
		case MarketUS:
			symbol = DBSymbol(symbol)
			venue, ok := usVenues[symbol]
			if !ok {
				if warn != nil {
					warn("KIS 기록 대상의 US 거래소를 확인할 수 없어 건너뜁니다", "symbol", symbol)
				}
				continue
			}
			out = append(out, Target{Market: MarketUS, Symbol: symbol, Venue: venue})
		}
	}
	if len(out) == 0 {
		// This market currently has no targets; the other market's list still
		// counts.
		return nil, nil
	}
	return validateTargets(out)
}

func validateTargets(list []Target) ([]Target, error) {
	if len(list) == 0 {
		return nil, errors.New("kistape: targets list is empty")
	}
	seen := make(map[Target]bool, len(list))
	out := make([]Target, 0, len(list))
	for _, t := range list {
		t.Market = strings.TrimSpace(t.Market)
		t.Symbol = strings.TrimSpace(t.Symbol)
		t.Venue = strings.TrimSpace(t.Venue)
		if err := ValidateTarget(t); err != nil {
			return nil, fmt.Errorf("%w: %v", ErrTargetsInvalid, err)
		}
		if t.Market == MarketUS {
			t.Symbol = DBSymbol(t.Symbol)
		}
		identity := t
		identity.NXTEligible = false
		if seen[identity] {
			return nil, fmt.Errorf("%w: duplicate target %s %s %s", ErrTargetsInvalid, t.Market, t.Venue, t.Symbol)
		}
		seen[identity] = true
		out = append(out, t)
	}
	return out, nil
}

// LoadUSVenues reads the symbol→venue map that gives URL-sourced US targets
// an authoritative venue. It is JSON {"NVDA":"NASD","BRK.B":"NYSE"} generated
// from auto_trader's us_symbol_universe (symbol, exchange); unknown keys and
// venues outside NASD/NYSE/AMEX are rejected.
func LoadUSVenues(path string) (map[string]string, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("kistape: us venues file unreadable: %w", err)
	}
	var raw map[string]string
	if err := jsonx.DecodeStrict(data, &raw); err != nil {
		return nil, errors.New("kistape: us venues file is not a JSON object")
	}
	out := make(map[string]string, len(raw))
	for symbol, venue := range raw {
		symbol, venue = DBSymbol(strings.TrimSpace(symbol)), strings.TrimSpace(venue)
		if _, ok := overseasKeyCodes[venue]; !ok {
			return nil, fmt.Errorf("kistape: us venue %q for %s is not NASD, NYSE or AMEX", venue, symbol)
		}
		if symbol == "" {
			return nil, errors.New("kistape: us venues file has an empty symbol")
		}
		out[symbol] = venue
	}
	return out, nil
}

func decodeTargets(data []byte) ([]Target, error) {
	var doc targetsDocument
	if err := jsonx.DecodeStrict(data, &doc); err != nil {
		return nil, fmt.Errorf("%w: targets are not valid JSON with a targets array", ErrTargetsInvalid)
	}
	return validateTargets(doc.Targets)
}
