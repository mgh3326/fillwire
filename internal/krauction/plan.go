package krauction

import (
	"context"
	"regexp"
	"sort"
)

// UniverseRow is one active public.kr_symbol_universe row.
type UniverseRow struct {
	Symbol      string
	Name        string
	NXTEligible bool
}

// Universe looks up the active universe rows sharing a five-character issue
// prefix with the targets: the targets themselves and their preferred
// shares. at_marketdata_writer has SELECT on the table (hk 7488).
type Universe interface {
	Lookup(ctx context.Context, prefixes []string) ([]UniverseRow, error)
}

// UniverseSQL reads the rows Plan needs.
const UniverseSQL = `SELECT symbol, name, nxt_eligible FROM public.kr_symbol_universe
WHERE is_active IS TRUE AND left(symbol, 5) = ANY($1::text[])`

// preferredName is auto_trader's KR preferred-share name rule
// (app/mcp_server/tooling/screening/instrument_type.py
// _PREFERRED_KR_NAME_RE: 우, 2우B, 3우B, 우선주 at the end of the name).
var preferredName = regexp.MustCompile(`(?:우B?|우선주)$`)

// IsPreferredName reports whether a KR issue name marks a preferred share.
func IsPreferredName(name string) bool { return preferredName.MatchString(name) }

// Registration is one realtime subscription: a transaction and its key.
type Registration struct {
	TR     string
	Symbol string
}

// PlanResult is one window's subscription plan.
type PlanResult struct {
	// Registrations in admission order, already capped.
	Registrations []Registration
	// Preferred counts the preferred shares added to the targets.
	Preferred int
	// Capped counts planned registrations dropped by the limit.
	Capped int
	// UniverseKnown is false when no universe was read: then only the
	// targets' KRX feeds are planned (no preferred shares, no NXT).
	UniverseKnown bool
}

// Plan turns the KR targets (priority order) into registrations. Each target
// is followed by the preferred shares of it when it is a common stock in the
// universe (same five-character prefix, an active row whose name marks a
// preferred share). Every symbol's KRX feed comes first, in that order; the
// NXT feeds of the nxt_eligible symbols follow in the same order, so the cap
// drops NXT before KRX. limit caps the total.
func Plan(targets []string, universe []UniverseRow, known bool, limit int) PlanResult {
	rows := make(map[string]UniverseRow, len(universe))
	byPrefix := make(map[string][]UniverseRow)
	for _, row := range universe {
		rows[row.Symbol] = row
		if len(row.Symbol) == 6 {
			byPrefix[row.Symbol[:5]] = append(byPrefix[row.Symbol[:5]], row)
		}
	}
	var symbols []string
	seen := make(map[string]bool)
	add := func(symbol string) bool {
		if seen[symbol] {
			return false
		}
		seen[symbol] = true
		symbols = append(symbols, symbol)
		return true
	}
	result := PlanResult{UniverseKnown: known}
	for _, target := range targets {
		add(target)
		own, inUniverse := rows[target]
		if !known || !inUniverse || len(target) != 6 || IsPreferredName(own.Name) {
			continue
		}
		siblings := append([]UniverseRow(nil), byPrefix[target[:5]]...)
		sort.Slice(siblings, func(i, j int) bool { return siblings[i].Symbol < siblings[j].Symbol })
		for _, sibling := range siblings {
			if sibling.Symbol != target && IsPreferredName(sibling.Name) && add(sibling.Symbol) {
				result.Preferred++
			}
		}
	}
	var planned []Registration
	for _, symbol := range symbols {
		planned = append(planned, Registration{TR: TRKRX, Symbol: symbol})
	}
	if known {
		for _, symbol := range symbols {
			if rows[symbol].NXTEligible {
				planned = append(planned, Registration{TR: TRNXT, Symbol: symbol})
			}
		}
	}
	if limit >= 0 && len(planned) > limit {
		result.Capped = len(planned) - limit
		planned = planned[:limit]
	}
	result.Registrations = planned
	return result
}

// Prefixes returns the distinct five-character prefixes of the targets.
func Prefixes(targets []string) []string {
	var out []string
	seen := make(map[string]bool)
	for _, symbol := range targets {
		if len(symbol) != 6 || seen[symbol[:5]] {
			continue
		}
		seen[symbol[:5]] = true
		out = append(out, symbol[:5])
	}
	return out
}
