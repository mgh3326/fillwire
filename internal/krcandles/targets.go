package krcandles

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/mgh3326/fillwire/internal/marketminute"
	"github.com/mgh3326/fillwire/internal/netpolicy"
)

// DefaultTargetsTokenHeader is auto_trader's default
// RESEARCH_MINUTES_INGEST_TOKEN_HEADER (the targets GET shares the ingest
// token, hk 6343).
const DefaultTargetsTokenHeader = "X-Research-Minutes-Ingest-Token"

const (
	targetsTimeout  = 10 * time.Second
	maxTargetsBytes = 1 << 20
)

// TargetSet is auto_trader's KR target answer: build_targets' symbols in
// priority order. NXTEligible, Backfill and the cache metadata are nil when
// the payload does not carry them.
type TargetSet struct {
	Symbols     []string
	NXTEligible []string
	Backfill    []string
	ComputedAt  *time.Time
	AgeSeconds  *float64
}

type targetsPayload struct {
	Market          string    `json:"market"`
	TargetedSymbols *[]string `json:"targeted_symbols"`
	NXTEligible     *[]string `json:"nxt_eligible"`
	Backfill        *[]string `json:"backfill"`
	ComputedAt      string    `json:"computed_at"`
	AgeSeconds      *float64  `json:"age_seconds"`
}

// ValidateTargetsURL allows https, or http to a loopback host, without user
// info (the same policy as the other targets and ingest URLs).
func ValidateTargetsURL(raw string) error {
	u, err := url.Parse(strings.TrimSpace(raw))
	if err != nil || u.Host == "" || u.User != nil {
		return errors.New("krcandles: invalid targets URL")
	}
	if u.Scheme == "https" || (u.Scheme == "http" && netpolicy.IsLoopbackHost(u.Hostname())) {
		return nil
	}
	return errors.New("krcandles: targets URL requires https or a loopback host")
}

// FetchTargets GETs <base>?market=kr once. Redirects are refused, the body is
// bounded, and the token travels only in header. Errors carry no body text.
func FetchTargets(ctx context.Context, client *http.Client, base, header, token string) (TargetSet, error) {
	if err := ValidateTargetsURL(base); err != nil {
		return TargetSet{}, err
	}
	if client == nil {
		client = &http.Client{Timeout: targetsTimeout}
	} else {
		clone := *client
		client = &clone
	}
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	u, _ := url.Parse(strings.TrimSpace(base))
	query := u.Query()
	query.Set("market", "kr")
	u.RawQuery = query.Encode()
	callCtx, cancel := context.WithTimeout(ctx, targetsTimeout)
	defer cancel()
	request, err := http.NewRequestWithContext(callCtx, http.MethodGet, u.String(), nil)
	if err != nil {
		return TargetSet{}, errors.New("krcandles: invalid targets URL")
	}
	if token != "" {
		request.Header.Set(header, token)
	}
	response, err := client.Do(request)
	if err != nil {
		return TargetSet{}, errors.New("krcandles: targets fetch failed")
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return TargetSet{}, fmt.Errorf("krcandles: targets fetch status %d", response.StatusCode)
	}
	data, err := io.ReadAll(io.LimitReader(response.Body, maxTargetsBytes+1))
	if err != nil || len(data) > maxTargetsBytes {
		return TargetSet{}, errors.New("krcandles: targets response unreadable or too large")
	}
	return DecodeTargets(data)
}

// DecodeTargets parses the targets answer. Unknown keys (targets_tiers,
// errors, ...) are ignored; a missing targeted_symbols or a market other than
// kr is refused. Symbols keep their order; duplicates and blanks are dropped,
// and a symbol that is not six letters or digits refuses the whole answer.
func DecodeTargets(data []byte) (TargetSet, error) {
	var payload targetsPayload
	if err := json.Unmarshal(data, &payload); err != nil {
		return TargetSet{}, errors.New("krcandles: targets answer is not JSON")
	}
	if payload.Market != "" && payload.Market != "kr" {
		return TargetSet{}, fmt.Errorf("krcandles: targets answer is for market %q", payload.Market)
	}
	if payload.TargetedSymbols == nil {
		return TargetSet{}, errors.New("krcandles: targets answer has no targeted_symbols")
	}
	symbols, err := symbolList(*payload.TargetedSymbols)
	if err != nil {
		return TargetSet{}, err
	}
	set := TargetSet{Symbols: symbols}
	if payload.NXTEligible != nil {
		if set.NXTEligible, err = symbolList(*payload.NXTEligible); err != nil {
			return TargetSet{}, err
		}
		if set.NXTEligible == nil {
			set.NXTEligible = []string{}
		}
	}
	if payload.Backfill != nil {
		if set.Backfill, err = symbolList(*payload.Backfill); err != nil {
			return TargetSet{}, err
		}
	}
	if payload.ComputedAt != "" {
		if computed, parseErr := time.Parse(time.RFC3339Nano, payload.ComputedAt); parseErr == nil {
			computed = computed.UTC()
			set.ComputedAt = &computed
		}
	}
	if payload.AgeSeconds != nil {
		age := *payload.AgeSeconds
		set.AgeSeconds = &age
	}
	return set, nil
}

func symbolList(raw []string) ([]string, error) {
	var out []string
	seen := make(map[string]bool, len(raw))
	for _, symbol := range raw {
		symbol = strings.ToUpper(strings.TrimSpace(symbol))
		if symbol == "" {
			continue
		}
		if len(symbol) < 6 {
			symbol = strings.Repeat("0", 6-len(symbol)) + symbol
		}
		if seen[symbol] {
			continue
		}
		if !validSymbol(symbol) {
			return nil, fmt.Errorf("krcandles: targets answer has an invalid KR symbol")
		}
		seen[symbol] = true
		out = append(out, symbol)
	}
	return out, nil
}

// PlanTargets is auto_trader collect's KR plan: per symbol, KRX (market J)
// then NTX (market NX) when the symbol is nxt_eligible. Venues are separate
// targets and never share a read.
func PlanTargets(symbols []string, nxtEligible map[string]bool) []marketminute.Target {
	plan := make([]marketminute.Target, 0, len(symbols)*2)
	for _, symbol := range symbols {
		plan = append(plan, marketminute.Target{Market: "kr", Symbol: symbol, Venue: VenueKRX})
		if nxtEligible[symbol] {
			plan = append(plan, marketminute.Target{Market: "kr", Symbol: symbol, Venue: VenueNTX})
		}
	}
	return plan
}
