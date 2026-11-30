package sourcepool

import (
	"math"
	"sort"
	"time"

	"github.com/mgh3326/fillwire/internal/ratebudget"
)

// DefaultHorizon is how far ahead a weight counts a source's refill. Tokens
// alone are just the burst of an idle bucket; tokens plus rate x horizon is
// what the source can actually serve in one pass.
const DefaultHorizon = 30 * time.Second

// Weight is a source's share of a pass: its remaining tokens plus what it
// refills over horizon. A blocked (closed or circuit-open) or unknown key
// weighs zero.
func Weight(limiter *ratebudget.Limiter, key ratebudget.Key, horizon time.Duration) float64 {
	if limiter == nil {
		return 0
	}
	remaining, err := limiter.Remaining(key)
	if err != nil || remaining.Blocked {
		return 0
	}
	return remaining.Tokens + remaining.Rate*horizon.Seconds()
}

// Assign splits items across sources in proportion to weights, keeping each
// source's items contiguous and in input order. Sources with no weight get
// nothing; when every weight is zero the items go evenly to all sources.
// The split is deterministic: largest remainder, ties by source order.
func Assign(items []Item, sources []string, weights map[string]float64) map[string][]Item {
	out := make(map[string][]Item, len(sources))
	if len(items) == 0 || len(sources) == 0 {
		return out
	}
	total := 0.0
	for _, name := range sources {
		total += math.Max(weights[name], 0)
	}
	share := func(name string) float64 {
		if total <= 0 {
			return 1 / float64(len(sources))
		}
		return math.Max(weights[name], 0) / total
	}
	type quota struct {
		name      string
		count     int
		remainder float64
		order     int
	}
	quotas := make([]quota, len(sources))
	given := 0
	for index, name := range sources {
		exact := share(name) * float64(len(items))
		count := int(math.Floor(exact))
		quotas[index] = quota{name: name, count: count, remainder: exact - float64(count), order: index}
		given += count
	}
	byRemainder := make([]int, len(quotas))
	for index := range byRemainder {
		byRemainder[index] = index
	}
	sort.SliceStable(byRemainder, func(a, b int) bool {
		left, right := quotas[byRemainder[a]], quotas[byRemainder[b]]
		if left.remainder != right.remainder {
			return left.remainder > right.remainder
		}
		return left.order < right.order
	})
	for index := 0; given < len(items); index++ {
		position := byRemainder[index%len(byRemainder)]
		if share(quotas[position].name) == 0 {
			continue
		}
		quotas[position].count++
		given++
	}
	next := 0
	for _, q := range quotas {
		if q.count == 0 {
			continue
		}
		out[q.name] = append([]Item(nil), items[next:next+q.count]...)
		next += q.count
	}
	return out
}

// SplitDays turns one backfill window into one item per symbol per KST or ET
// calendar day boundary in loc, so date ranges shard like symbols do.
func SplitDays(template Item, loc *time.Location) []Item {
	var items []Item
	from := template.From
	for from.Before(template.To) {
		local := from.In(loc)
		nextDay := time.Date(local.Year(), local.Month(), local.Day()+1, 0, 0, 0, 0, loc).UTC()
		to := nextDay
		if template.To.Before(to) {
			to = template.To
		}
		item := template
		item.From, item.To = from, to
		items = append(items, item)
		from = to
	}
	return items
}
