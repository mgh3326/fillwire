package usminute

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"sort"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/mgh3326/fillwire/internal/jsonx"
	"github.com/mgh3326/fillwire/internal/marketminute"
	"github.com/mgh3326/fillwire/internal/netpolicy"
)

// DefaultTargetsTokenHeader is auto_trader's default
// RESEARCH_MINUTES_INGEST_TOKEN_HEADER (hk 6343); the targets GET uses the
// same machine token as the ingest.
const DefaultTargetsTokenHeader = "X-Research-Minutes-Ingest-Token"

const (
	targetsTimeout  = 10 * time.Second
	maxTargetsBytes = 1 << 20
)

// TargetSet is the part of GET /api/research-minutes/targets?market=us this
// writer reads: the selected symbols and the
// target cache's snapshot metadata.
type TargetSet struct {
	Backfill   []string
	Symbols    []string
	ComputedAt *time.Time
	AgeSeconds *float64
}

// targetsPayload is build_targets_payload's wire shape. The tier report and
// errors are not read.
type targetsPayload struct {
	Market          string   `json:"market"`
	Backfill        []string `json:"backfill"`
	TargetedSymbols []string `json:"targeted_symbols"`
	ComputedAt      string   `json:"computed_at"`
	AgeSeconds      *float64 `json:"age_seconds"`
}

// ValidateTargetsURL allows https, or http to a loopback host: the request
// carries the ingest token.
func ValidateTargetsURL(raw string) error {
	parsed, err := url.Parse(strings.TrimSpace(raw))
	if err != nil || parsed.Host == "" || parsed.User != nil {
		return errors.New("usminute: targets URL is invalid")
	}
	switch parsed.Scheme {
	case "https":
		return nil
	case "http":
		if netpolicy.IsLoopbackHost(parsed.Hostname()) {
			return nil
		}
	}
	return errors.New("usminute: targets URL needs https or a loopback host")
}

// FetchUSTargets GETs <base>?market=us once and returns the selected symbols
// in DB form (BRK.B), sorted and de-duplicated, plus optional
// cache metadata. Redirects are refused. An empty list is an answer, not an error.
func FetchUSTargets(ctx context.Context, client *http.Client, base, header, token string) (TargetSet, error) {
	if err := ValidateTargetsURL(base); err != nil {
		return TargetSet{}, err
	}
	parsed, _ := url.Parse(strings.TrimSpace(base))
	query := parsed.Query()
	query.Set("market", "us")
	parsed.RawQuery = query.Encode()
	if client == nil {
		client = &http.Client{Timeout: targetsTimeout}
	} else {
		clone := *client
		client = &clone
	}
	if parsed.Scheme == "http" {
		// The cleartext request is allowed only to loopback, and it carries
		// the ingest token: it must never reach an HTTP_PROXY. Go's proxy
		// bypass covers only literal localhost and loopback IPs, not names
		// such as "localhost." that IsLoopbackHost accepts.
		client.Transport = directTransport(client.Transport)
	}
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	callCtx, cancel := context.WithTimeout(ctx, targetsTimeout)
	defer cancel()
	request, err := http.NewRequestWithContext(callCtx, http.MethodGet, parsed.String(), nil)
	if err != nil {
		return TargetSet{}, errors.New("usminute: targets URL is invalid")
	}
	if token != "" {
		if strings.ContainsAny(token, "\r\n") {
			return TargetSet{}, errors.New("usminute: targets token is malformed")
		}
		request.Header.Set(header, token)
	}
	response, err := client.Do(request)
	if err != nil {
		return TargetSet{}, errors.New("usminute: targets fetch failed")
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return TargetSet{}, fmt.Errorf("usminute: targets fetch status %d", response.StatusCode)
	}
	data, err := io.ReadAll(io.LimitReader(response.Body, maxTargetsBytes+1))
	if err != nil || len(data) > maxTargetsBytes {
		return TargetSet{}, errors.New("usminute: targets response unreadable or too large")
	}
	var payload targetsPayload
	if err := json.Unmarshal(data, &payload); err != nil || payload.TargetedSymbols == nil {
		return TargetSet{}, errors.New("usminute: targets response carries no targeted_symbols")
	}
	if payload.Market != "" && payload.Market != "us" {
		return TargetSet{}, fmt.Errorf("usminute: targets response is for market %q", payload.Market)
	}
	set := TargetSet{Symbols: NormalizeSymbols(payload.TargetedSymbols), Backfill: NormalizeSymbols(payload.Backfill)}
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

// FetchUSSymbols is the symbols-only compatibility wrapper of FetchUSTargets.
func FetchUSSymbols(ctx context.Context, client *http.Client, base, header, token string) ([]string, error) {
	set, err := FetchUSTargets(ctx, client, base, header, token)
	if err != nil {
		return nil, err
	}
	return set.Symbols, nil
}

// directTransport is base (or the default transport) with no proxy.
func directTransport(base http.RoundTripper) http.RoundTripper {
	transport, ok := base.(*http.Transport)
	if !ok || transport == nil {
		transport, _ = http.DefaultTransport.(*http.Transport)
	}
	direct := transport.Clone()
	direct.Proxy = nil
	return direct
}

// NormalizeSymbols is normalize_symbol("us", ...) over a list: trimmed, upper
// case, '-' and '/' as '.', empties dropped, sorted and unique.
func NormalizeSymbols(raw []string) []string {
	seen := map[string]bool{}
	out := make([]string, 0, len(raw))
	for _, symbol := range raw {
		symbol = DBSymbol(strings.ToUpper(strings.TrimSpace(symbol)))
		if symbol == "" || seen[symbol] {
			continue
		}
		seen[symbol] = true
		out = append(out, symbol)
	}
	sort.Strings(out)
	return out
}

// DBSymbol is to_db_symbol: BRK-B and BRK/B become BRK.B.
func DBSymbol(symbol string) string {
	return strings.NewReplacer("-", ".", "/", ".").Replace(symbol)
}

// VenueResolver maps DB symbols to NASD/NYSE/AMEX. A symbol it cannot resolve
// is absent from the answer.
type VenueResolver interface {
	Resolve(ctx context.Context, symbols []string) (map[string]string, error)
}

// StaticVenues is a resolver from a JSON file {"NVDA":"NASD","BRK.B":"NYSE"}
// exported from auto_trader's us_symbol_universe.
type StaticVenues map[string]string

// Resolve implements VenueResolver.
func (v StaticVenues) Resolve(_ context.Context, symbols []string) (map[string]string, error) {
	out := make(map[string]string, len(symbols))
	for _, symbol := range symbols {
		if venue, ok := v[symbol]; ok {
			out[symbol] = venue
		}
	}
	return out, nil
}

// LoadStaticVenues reads and validates a venues file.
func LoadStaticVenues(path string) (StaticVenues, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, errors.New("usminute: venues file unreadable")
	}
	var raw map[string]string
	if err := jsonx.DecodeStrict(data, &raw); err != nil {
		return nil, errors.New("usminute: venues file is not a JSON object of symbol to venue")
	}
	out := make(StaticVenues, len(raw))
	for symbol, venue := range raw {
		symbol = DBSymbol(strings.ToUpper(strings.TrimSpace(symbol)))
		if symbol == "" || !contains(RegularVenues, venue) {
			return nil, fmt.Errorf("usminute: venues file entry %q=%q must name NASD, NYSE or AMEX", symbol, venue)
		}
		if existing, ok := out[symbol]; ok && existing != venue {
			return nil, fmt.Errorf("usminute: venues file has conflicting exchanges for %s", symbol)
		}
		out[symbol] = venue
	}
	return out, nil
}

// querier is the part of a pgx pool the DB resolver uses.
type querier interface {
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
}

// universeSQL is get_us_exchanges_by_symbols: active rows only.
const universeSQL = `SELECT symbol, exchange FROM us_symbol_universe WHERE symbol = ANY($1::text[]) AND is_active IS TRUE`

// UniverseVenues resolves through auto_trader's us_symbol_universe, as
// resolve_us_exchanges does. It needs SELECT on that table for the writer
// role.
type UniverseVenues struct {
	DB querier
}

// Resolve implements VenueResolver. An exchange outside NASD/NYSE/AMEX is
// unresolved, as in resolve_us_exchanges.
func (v UniverseVenues) Resolve(ctx context.Context, symbols []string) (map[string]string, error) {
	out := make(map[string]string, len(symbols))
	if len(symbols) == 0 {
		return out, nil
	}
	rows, err := v.DB.Query(ctx, universeSQL, symbols)
	if err != nil {
		return nil, fmt.Errorf("usminute: us_symbol_universe read failed (%s)", ErrorClass(err))
	}
	defer rows.Close()
	for rows.Next() {
		var symbol, exchange string
		if err := rows.Scan(&symbol, &exchange); err != nil {
			return nil, fmt.Errorf("usminute: us_symbol_universe read failed (%s)", ErrorClass(err))
		}
		if contains(RegularVenues, exchange) {
			out[symbol] = exchange
		}
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("usminute: us_symbol_universe read failed (%s)", ErrorClass(err))
	}
	return out, nil
}

// Plan is one poll's US target list with the symbols that had no venue.
type Plan struct {
	Targets    []marketminute.Target
	Unresolved []string
}

// PlanTargets resolves symbols to marketminute targets in symbol order.
// Unresolved symbols are reported, never guessed onto a venue.
func PlanTargets(ctx context.Context, symbols []string, resolver VenueResolver) (Plan, error) {
	venues, err := resolver.Resolve(ctx, symbols)
	if err != nil {
		return Plan{}, err
	}
	plan := Plan{}
	for _, symbol := range symbols {
		venue, ok := venues[symbol]
		if !ok {
			plan.Unresolved = append(plan.Unresolved, symbol)
			continue
		}
		plan.Targets = append(plan.Targets, marketminute.Target{Market: "us", Symbol: symbol, Venue: venue})
	}
	return plan, nil
}
