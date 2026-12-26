package krmovers

import (
	"sort"
	"time"

	"github.com/mgh3326/fillwire/internal/decimaltext"
)

// Verdicts of one run. "consistent" needs at least one paired surface and
// every paired surface matching; anything else is "differs".
const (
	VerdictConsistent = "consistent"
	VerdictDiffers    = "differs"
)

// Unpaired reasons. A shadow snapshot is reported unpaired instead of guessed.
const (
	UnpairedNoATSnapshot     = "no_at_snapshot"
	UnpairedTie              = "tie"
	UnpairedSharedATSnapshot = "shared_at_snapshot"
)

// Consistency thresholds: Jaccard >= 9/10 and top-10 overlap >= 9.
const (
	jaccardNumerator   = 9
	jaccardDenominator = 10
	minTop10Overlap    = 9
	topRankLimit       = 10
)

// surfaceID is the stored surface identity both sides share: AT rows carry
// (Surface, TradeType, OrderType) and so does a shadow record once mapped.
type surfaceID struct {
	Surface   string
	TradeType string
	OrderType string
}

// shadowSurfaceID maps a shadow record to the stored row surface. Regular
// records keep their stored surface name in rows, not the surface key.
func shadowSurfaceID(record ShadowRecord) surfaceID {
	stored := record.Surface
	if record.Session == "regular" {
		stored = regularStoredSurface
	}
	return surfaceID{Surface: stored, TradeType: record.Venue, OrderType: record.OrderType}
}

func rowSurfaceID(row Row) surfaceID {
	return surfaceID{Surface: row.Surface, TradeType: row.TradeType, OrderType: row.OrderType}
}

// PairedSurface is one shadow surface compared with its nearest AT snapshot.
type PairedSurface struct {
	Surface              string  `json:"surface"`
	TradeType            string  `json:"trade_type"`
	OrderType            string  `json:"order_type"`
	ShadowSnapshotAt     string  `json:"shadow_snapshot_at"`
	AutoTraderSnapshotAt string  `json:"auto_trader_snapshot_at"`
	DeltaMS              int64   `json:"delta_ms"`
	FillwireRows         int     `json:"fillwire_rows"`
	AutoTraderRows       int     `json:"auto_trader_rows"`
	Common               int     `json:"common"`
	Jaccard              float64 `json:"jaccard"`
	Top10Overlap         int     `json:"top10_overlap"`
	RankEqual            int     `json:"rank_equal"`
	RankMaxDiff          int     `json:"rank_max_diff"`
	ChangeRateEqual      int     `json:"change_rate_equal"`
	TradeValueEqual      int     `json:"trade_value_equal"`
	MarketCapEqual       int     `json:"market_cap_equal"`
	FillwireStatus       string  `json:"fillwire_status"`
	FillwireReason       *string `json:"fillwire_reason"`
	AutoTraderStatus     string  `json:"auto_trader_status"`
	AutoTraderReason     *string `json:"auto_trader_reason"`
	StatusEqual          bool    `json:"status_equal"`
	ReasonEqual          bool    `json:"reason_equal"`
	Consistent           bool    `json:"consistent"`
}

// UnpairedSurface is a shadow surface that could not be paired.
type UnpairedSurface struct {
	Surface    string `json:"surface"`
	OrderType  string `json:"order_type"`
	SnapshotAt string `json:"snapshot_at"`
	Reason     string `json:"reason"`
}

// RunVerdict is the summary of one shadow run (one snapshot time).
type RunVerdict struct {
	SnapshotAt     string            `json:"snapshot_at"`
	RunID          string            `json:"run_id"`
	PairedSurfaces int               `json:"paired_surfaces"`
	Unpaired       int               `json:"unpaired"`
	Verdict        string            `json:"verdict"`
	Surfaces       []PairedSurface   `json:"surfaces"`
	UnpairedDetail []UnpairedSurface `json:"unpaired_surfaces,omitempty"`
}

// PairReport is the windowed compare output. OK is false on any "differs"
// run or any unpaired shadow surface, and when there is nothing to compare.
type PairReport struct {
	ShadowFile   string       `json:"shadow_file,omitempty"`
	PairWindowMS int64        `json:"pair_window_ms"`
	Runs         []RunVerdict `json:"runs"`
	OK           bool         `json:"ok"`
}

type pairOutcome struct {
	at     time.Time
	paired bool
	reason string
}

// pairSnapshots assigns each shadow record to the AT snapshot of the same
// surface nearest within window (inclusive). No nearest, two equally near
// candidates, or an AT snapshot claimed by two shadow records of the same
// surface leaves the record unpaired.
func pairSnapshots(records []ShadowRecord, atRows []Row, window time.Duration) []pairOutcome {
	atTimes := map[surfaceID][]time.Time{}
	seen := map[surfaceID]map[int64]bool{}
	for _, row := range atRows {
		id := rowSurfaceID(row)
		at := row.SnapshotAt.UTC()
		if seen[id] == nil {
			seen[id] = map[int64]bool{}
		}
		if !seen[id][at.UnixNano()] {
			seen[id][at.UnixNano()] = true
			atTimes[id] = append(atTimes[id], at)
		}
	}
	type claimKey struct {
		id surfaceID
		at int64
	}
	claims := map[claimKey][]int{}
	out := make([]pairOutcome, len(records))
	for index, record := range records {
		id := shadowSurfaceID(record)
		shadowAt := record.SnapshotAt.UTC()
		var best time.Duration = -1
		var nearest []time.Time
		for _, candidate := range atTimes[id] {
			gap := candidate.Sub(shadowAt)
			if gap < 0 {
				gap = -gap
			}
			if gap > window {
				continue
			}
			switch {
			case best < 0 || gap < best:
				best = gap
				nearest = []time.Time{candidate}
			case gap == best:
				nearest = append(nearest, candidate)
			}
		}
		switch len(nearest) {
		case 0:
			out[index] = pairOutcome{reason: UnpairedNoATSnapshot}
		case 1:
			key := claimKey{id: id, at: nearest[0].UnixNano()}
			claims[key] = append(claims[key], index)
			out[index] = pairOutcome{at: nearest[0], paired: true}
		default:
			out[index] = pairOutcome{reason: UnpairedTie}
		}
	}
	for _, indexes := range claims {
		if len(indexes) < 2 {
			continue
		}
		for _, index := range indexes {
			out[index] = pairOutcome{reason: UnpairedSharedATSnapshot}
		}
	}
	return out
}

func symbolRows(rows []Row) map[string]Row {
	out := make(map[string]Row, len(rows))
	for _, row := range rows {
		if _, exists := out[row.Symbol]; !exists {
			out[row.Symbol] = row
		}
	}
	return out
}

func topSymbols(rows map[string]Row) map[string]bool {
	out := map[string]bool{}
	for symbol, row := range rows {
		if row.Rank >= 1 && row.Rank <= topRankLimit {
			out[symbol] = true
		}
	}
	return out
}

func autoTraderStatus(rows int) (string, *string) {
	if rows > 0 {
		return StatusOK, nil
	}
	return StatusEmpty, reasonPtr(ReasonNoRows)
}

// comparePairedSurface computes the per-surface metrics for one pair.
func comparePairedSurface(record ShadowRecord, pairedAt time.Time, atRows []Row) PairedSurface {
	mine := symbolRows(record.Rows)
	theirs := symbolRows(atRows)
	result := PairedSurface{
		Surface:              record.Surface,
		TradeType:            record.Venue,
		OrderType:            record.OrderType,
		ShadowSnapshotAt:     record.SnapshotAt.UTC().Format(time.RFC3339),
		AutoTraderSnapshotAt: pairedAt.UTC().Format(time.RFC3339),
		DeltaMS:              pairedAt.Sub(record.SnapshotAt.UTC()).Milliseconds(),
		FillwireRows:         len(mine),
		AutoTraderRows:       len(theirs),
		FillwireStatus:       record.Status,
		FillwireReason:       record.Reason,
	}
	result.AutoTraderStatus, result.AutoTraderReason = autoTraderStatus(len(theirs))
	result.StatusEqual = result.FillwireStatus == result.AutoTraderStatus
	result.ReasonEqual = stringPtrSame(result.FillwireReason, result.AutoTraderReason)

	common := 0
	for symbol := range mine {
		if _, exists := theirs[symbol]; exists {
			common++
		}
	}
	union := len(mine) + len(theirs) - common
	result.Common = common
	if union > 0 {
		result.Jaccard = float64(common) / float64(union)
	} else {
		result.Jaccard = 1
	}

	myTop, theirTop := topSymbols(mine), topSymbols(theirs)
	for symbol := range myTop {
		if theirTop[symbol] {
			result.Top10Overlap++
		}
	}

	for symbol, row := range mine {
		other, exists := theirs[symbol]
		if !exists {
			continue
		}
		if row.Rank == other.Rank {
			result.RankEqual++
		}
		diff := row.Rank - other.Rank
		if diff < 0 {
			diff = -diff
		}
		if diff > result.RankMaxDiff {
			result.RankMaxDiff = diff
		}
		if decimaltext.EqualPtr(row.ChangeRate, other.ChangeRate) {
			result.ChangeRateEqual++
		}
		if decimaltext.EqualPtr(row.TradeValue, other.TradeValue) {
			result.TradeValueEqual++
		}
		if decimaltext.EqualPtr(row.MarketCap, other.MarketCap) {
			result.MarketCapEqual++
		}
	}

	jaccardOK := union == 0 || jaccardDenominator*common >= jaccardNumerator*union
	result.Consistent = result.StatusEqual && jaccardOK && result.Top10Overlap >= minTop10Overlap
	return result
}

// BuildPairReport pairs shadow surfaces with AT rows inside window and
// summarizes each run. window must be positive; exact time is the legacy
// CompareShadow path.
func BuildPairReport(records []ShadowRecord, atRows []Row, window time.Duration, shadowFile string) PairReport {
	outcomes := pairSnapshots(records, atRows, window)
	atByID := map[surfaceID]map[int64][]Row{}
	for _, row := range atRows {
		id := rowSurfaceID(row)
		if atByID[id] == nil {
			atByID[id] = map[int64][]Row{}
		}
		key := row.SnapshotAt.UTC().UnixNano()
		atByID[id][key] = append(atByID[id][key], row)
	}

	order := make([]int, len(records))
	for index := range order {
		order[index] = index
	}
	sort.SliceStable(order, func(i, j int) bool {
		a, b := records[order[i]], records[order[j]]
		if !a.SnapshotAt.Equal(b.SnapshotAt) {
			return a.SnapshotAt.Before(b.SnapshotAt)
		}
		return a.Surface < b.Surface
	})

	report := PairReport{ShadowFile: shadowFile, PairWindowMS: window.Milliseconds(), OK: true}
	var current *RunVerdict
	var currentAt time.Time
	finish := func() {
		if current == nil {
			return
		}
		if current.PairedSurfaces == 0 {
			current.Verdict = VerdictDiffers
		} else {
			current.Verdict = VerdictConsistent
			for _, surface := range current.Surfaces {
				if !surface.Consistent {
					current.Verdict = VerdictDiffers
					break
				}
			}
		}
		if current.Verdict != VerdictConsistent || current.Unpaired > 0 {
			report.OK = false
		}
		report.Runs = append(report.Runs, *current)
		current = nil
	}
	for _, index := range order {
		record := records[index]
		if current == nil || !record.SnapshotAt.Equal(currentAt) {
			finish()
			current = &RunVerdict{SnapshotAt: record.SnapshotAt.UTC().Format(time.RFC3339), RunID: record.RunID}
			currentAt = record.SnapshotAt
		}
		outcome := outcomes[index]
		if !outcome.paired {
			current.Unpaired++
			current.UnpairedDetail = append(current.UnpairedDetail, UnpairedSurface{
				Surface: record.Surface, OrderType: record.OrderType,
				SnapshotAt: record.SnapshotAt.UTC().Format(time.RFC3339), Reason: outcome.reason,
			})
			continue
		}
		rows := atByID[shadowSurfaceID(record)][outcome.at.UnixNano()]
		current.PairedSurfaces++
		current.Surfaces = append(current.Surfaces, comparePairedSurface(record, outcome.at, rows))
	}
	finish()
	if len(report.Runs) == 0 {
		report.OK = false
	}
	return report
}

// AutoTraderWindow is the inclusive AT snapshot range the windowed compare reads.
func AutoTraderWindow(records []ShadowRecord, window time.Duration) (from, to time.Time, ok bool) {
	if len(records) == 0 {
		return time.Time{}, time.Time{}, false
	}
	from, to = records[0].SnapshotAt.UTC(), records[0].SnapshotAt.UTC()
	for _, record := range records[1:] {
		at := record.SnapshotAt.UTC()
		if at.Before(from) {
			from = at
		}
		if at.After(to) {
			to = at
		}
	}
	return from.Add(-window), to.Add(window), true
}
