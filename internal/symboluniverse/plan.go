package symboluniverse

import (
	"maps"
	"sort"
	"time"
)

// Row contains the three AT tables' universe columns and the US flag from the
// separate common-stock job. Each market projects only its own columns.
type Row struct {
	Symbol        string       `json:"symbol,omitempty"`
	Market        string       `json:"market,omitempty"`
	Exchange      string       `json:"exchange,omitempty"`
	Name          string       `json:"name,omitempty"`
	NXTEligible   bool         `json:"nxt_eligible"`
	NameKR        string       `json:"name_kr"`
	NameEN        string       `json:"name_en"`
	CommonStock   *bool        `json:"is_common_stock"`
	QuoteCurrency string       `json:"quote_currency,omitempty"`
	BaseCurrency  string       `json:"base_currency,omitempty"`
	KoreanName    string       `json:"korean_name,omitempty"`
	EnglishName   string       `json:"english_name,omitempty"`
	MarketWarning string       `json:"market_warning,omitempty"`
	Event         *MarketEvent `json:"market_event"`
	ObservedAt    *time.Time   `json:"market_event_observed_at"`
	Active        bool         `json:"is_active"`
}

type MarketEvent struct {
	Warning bool            `json:"warning"`
	Caution map[string]bool `json:"caution"`
}

func (r Row) key() string {
	if r.Market != "" {
		return r.Market
	}
	return r.Symbol
}

func (r Row) equal(other Row) bool {
	if !sameEvent(r.Event, other.Event) || !sameTime(r.ObservedAt, other.ObservedAt) ||
		!sameFlag(r.CommonStock, other.CommonStock) {
		return false
	}
	r.Event, other.Event = nil, nil
	r.ObservedAt, other.ObservedAt = nil, nil
	r.CommonStock, other.CommonStock = nil, nil
	return r == other
}

func sameEvent(a, b *MarketEvent) bool {
	if a == nil || b == nil {
		return a == b
	}
	return a.Warning == b.Warning && maps.Equal(a.Caution, b.Caution)
}

func sameTime(a, b *time.Time) bool {
	if a == nil || b == nil {
		return a == b
	}
	return a.Equal(*b)
}

func sameFlag(a, b *bool) bool {
	if a == nil || b == nil {
		return a == b
	}
	return *a == *b
}

type Changes struct {
	Insert     []Row `json:"inserts"`
	Update     []Row `json:"updates"`
	Deactivate []Row `json:"deactivations"`
}

type Counts struct {
	Total                  int    `json:"total"`
	Inserted               int    `json:"inserted"`
	Updated                int    `json:"updated"`
	Deactivated            int    `json:"deactivated"`
	ApprovedSnapshotSHA256 string `json:"approved_snapshot_sha256,omitempty"`
}

func (c Changes) Counts(total int) Counts {
	return Counts{Total: total, Inserted: len(c.Insert), Updated: len(c.Update), Deactivated: len(c.Deactivate)}
}

func Plan(snapshot, existing map[string]Row) Changes {
	result := Changes{Insert: []Row{}, Update: []Row{}, Deactivate: []Row{}}
	for _, key := range sortedKeys(snapshot) {
		row := snapshot[key]
		old, exists := existing[key]
		if !exists {
			result.Insert = append(result.Insert, row)
			continue
		}
		row.CommonStock = old.CommonStock
		if !row.equal(old) {
			result.Update = append(result.Update, row)
		}
	}
	for _, key := range sortedKeys(existing) {
		old := existing[key]
		if _, listed := snapshot[key]; !listed && old.Active {
			old.Active = false
			result.Deactivate = append(result.Deactivate, old)
		}
	}
	return result
}

func sortedKeys(rows map[string]Row) []string {
	keys := make([]string, 0, len(rows))
	for key := range rows {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return keys
}
