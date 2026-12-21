package krtradingflags

import (
	"context"
	"sort"
	"time"
)

// A category where most KIS rows fail to map means the layout is wrong, not
// the market. Refuse the write rather than store a wall of unmapped states
// (auto_trader sync.MOSTLY_UNMAPPED_MIN_ROWS / MOSTLY_UNMAPPED_SHARE).
const (
	MostlyUnmappedMinRows = 20
	MostlyUnmappedShare   = 0.5
)

// Summary is the result document of one sync (auto_trader's script summary
// plus the rows a dry run would write).
type Summary struct {
	Source       string         `json:"source"`
	DryRun       bool           `json:"dry_run"`
	ObservedAt   time.Time      `json:"observed_at"`
	Symbols      int            `json:"symbols"`
	Observations int            `json:"observations"`
	SkippedRows  int            `json:"skipped_rows"`
	ByState      map[string]int `json:"by_state"`
	Write        *WriteStats    `json:"write"`
	// Rows is the dry-run row set: an array (possibly empty) for a dry run and
	// null for a write or resident summary.
	Rows []Row `json:"rows"`
}

// RefuseIfMostlyUnmapped refuses the KIS master write when a category has at
// least 20 observations and more than half are unmapped.
func RefuseIfMostlyUnmapped(observations []Observation) error {
	counts := map[string][2]int{}
	for _, obs := range observations {
		count := counts[obs.Category]
		count[0]++
		if obs.State == StateUnmapped {
			count[1]++
		}
		counts[obs.Category] = count
	}
	categories := make([]string, 0, len(counts))
	for category := range counts {
		categories = append(categories, category)
	}
	sort.Strings(categories)
	for _, category := range categories {
		count := counts[category]
		if count[0] < MostlyUnmappedMinRows {
			continue
		}
		if float64(count[1])/float64(count[0]) > MostlyUnmappedShare {
			return guardError("mostly_unmapped", "refusing KIS master write: %s unmapped %d/%d", category, count[1], count[0])
		}
	}
	return nil
}

// CollectKISMaster downloads both KIS master archives, parses their flag
// tails and applies the mostly-unmapped guard. Both downloads happen before
// any write, so a failed fetch leaves nothing behind.
func CollectKISMaster(ctx context.Context, fetcher Fetcher) ([]Observation, int, error) {
	if fetcher == nil {
		return nil, 0, contractError("not_configured", "KIS master fetcher is missing")
	}
	kospi, err := fetcher.KISMasterZip(ctx, KOSPIZipName)
	if err != nil {
		return nil, 0, err
	}
	kosdaq, err := fetcher.KISMasterZip(ctx, KOSDAQZipName)
	if err != nil {
		return nil, 0, err
	}
	kospiObs, kospiSkipped, err := ParseKISMasterZip(KOSPIExchange, KOSPIZipName, kospi)
	if err != nil {
		return nil, 0, err
	}
	kosdaqObs, kosdaqSkipped, err := ParseKISMasterZip(KOSDAQExchange, KOSDAQZipName, kosdaq)
	if err != nil {
		return nil, 0, err
	}
	// A valid archive with zero usable rows (an empty member or only invalid
	// symbol rows) must not be written as a partial baseline and must not
	// advance the daily cursor: refuse before any write.
	if len(kospiObs) == 0 {
		return nil, 0, contractError("bad_response", "KOSPI master archive has no usable symbol rows")
	}
	if len(kosdaqObs) == 0 {
		return nil, 0, contractError("bad_response", "KOSDAQ master archive has no usable symbol rows")
	}
	observations := make([]Observation, 0, len(kospiObs)+len(kosdaqObs))
	observations = append(observations, kospiObs...)
	observations = append(observations, kosdaqObs...)
	if err := RefuseIfMostlyUnmapped(observations); err != nil {
		return nil, 0, err
	}
	return observations, kospiSkipped + kosdaqSkipped, nil
}

func summarize(observations []Observation, source string, observedAt time.Time, skipped int, dryRun bool) Summary {
	byState := map[string]int{}
	symbols := map[string]bool{}
	for _, obs := range observations {
		byState[obs.Category+":"+obs.State]++
		symbols[obs.Symbol] = true
	}
	return Summary{
		Source:       source,
		DryRun:       dryRun,
		ObservedAt:   observedAt.UTC(),
		Symbols:      len(symbols),
		Observations: len(observations),
		SkippedRows:  skipped,
		ByState:      byState,
	}
}

func finish(ctx context.Context, summary Summary, observations []Observation, observedAt time.Time, writer Writer, dryRun bool) (Summary, error) {
	rows := RowsFromObservations(observations, observedAt)
	if err := ValidateRows(rows); err != nil {
		return Summary{}, err
	}
	if dryRun {
		summary.Rows = rows
		return summary, nil
	}
	if writer == nil {
		return Summary{}, storeError("write mode needs a database")
	}
	stats, err := writer.Upsert(ctx, rows)
	if err != nil {
		return Summary{}, err
	}
	summary.Write = &stats
	return summary, nil
}

// SyncKISMaster runs the daily baseline source: KIS kospi/kosdaq master files
// into public.kr_symbol_trading_flags. A dry run parses and returns the rows it
// would write and writes nothing.
func SyncKISMaster(ctx context.Context, fetcher Fetcher, writer Writer, observedAt time.Time, dryRun bool) (Summary, error) {
	observations, skipped, err := CollectKISMaster(ctx, fetcher)
	if err != nil {
		return Summary{}, err
	}
	summary := summarize(observations, SourceKISMaster, observedAt, skipped, dryRun)
	return finish(ctx, summary, observations, observedAt, writer, dryRun)
}

// SyncNaverIntraday runs the intraday overlay source: the Naver
// 관리·거래정지·경보 status list into public.kr_symbol_trading_flags. Symbols
// absent from the list are not touched. A dry run returns the rows it would
// write and writes nothing.
func SyncNaverIntraday(ctx context.Context, fetcher Fetcher, writer Writer, observedAt time.Time, pageSize int, dryRun bool) (Summary, error) {
	if fetcher == nil {
		return Summary{}, contractError("not_configured", "Naver status fetcher is missing")
	}
	if pageSize < 1 || pageSize > MaxNaverPageSize {
		return Summary{}, contractError("bad_request", "Naver status page size is out of range")
	}
	payload, err := fetcher.NaverStatus(ctx, pageSize)
	if err != nil {
		return Summary{}, err
	}
	observations, skipped, err := ParseNaverStatusPayload(payload)
	if err != nil {
		return Summary{}, err
	}
	summary := summarize(observations, SourceNaverIntraday, observedAt, skipped, dryRun)
	return finish(ctx, summary, observations, observedAt, writer, dryRun)
}
