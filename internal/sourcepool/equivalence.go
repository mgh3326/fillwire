package sourcepool

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"time"

	"github.com/mgh3326/fillwire/internal/ctxwait"
	"github.com/mgh3326/fillwire/internal/marketminute"
	"github.com/mgh3326/fillwire/internal/ratebudget"
)

// Equivalence reads a candidate and the reference set through one ratebudget
// limiter. The run produces evidence and never changes the gate.
type Equivalence struct {
	Reference  Source                 // KIS-only runs using the original interface
	References []Source               // Full set, including live KIS, for a consensus run
	Calendar   *marketminute.Calendar // Restricts window minutes to the pool's sessions when supplied
	Candidate  Source
	Limiter    *ratebudget.Limiter
	MinOverlap int
	SlowAfter  time.Duration
	MaxWait    time.Duration
	Sleep      func(context.Context, time.Duration) error
	Now        func() time.Time
}

// Run records fetch failures and compares the candidate with live KIS or
// with the minute-by-minute majority of a configured reference set.
func (e *Equivalence) Run(ctx context.Context, pool Pool, items []Item) (Report, error) {
	if (e.Reference == nil && len(e.References) == 0) || e.Candidate == nil || e.Limiter == nil {
		return Report{}, fmt.Errorf("%w: equivalence run needs both sources and a limiter", ErrConfig)
	}
	references := e.References
	if len(references) == 0 {
		references = []Source{e.Reference}
	} else if e.Reference != nil {
		return Report{}, fmt.Errorf("%w: specify either Reference or References", ErrConfig)
	}
	if len(references) == 1 {
		if ref := references[0]; ref == nil || ref.Name() != ReferenceSource || ref.Host() != HostLive {
			return Report{}, fmt.Errorf("%w: the reference must be %s on its live host", ErrConfig, ReferenceSource)
		}
		if !Serves(e.Candidate, pool) || !Serves(references[0], pool) {
			return Report{}, fmt.Errorf("%w: both sources must serve pool %s", ErrConfig, pool)
		}
	} else if err := validateReferences(references, e.Candidate, pool); err != nil {
		return Report{}, err
	}
	slow, wait, sleep := e.SlowAfter, e.MaxWait, e.Sleep
	if slow <= 0 {
		slow = DefaultSlowAfter
	}
	if wait <= 0 {
		wait = DefaultMaxWait
	}
	if sleep == nil {
		sleep = ctxwait.Sleep
	}
	now := time.Now
	if e.Now != nil {
		now = e.Now
	}
	requestedAt := now().UTC()
	fetch := func(source Source, item Item) ([]marketminute.Bar, string, error) {
		return fetchBudgeted(ctx, e.Limiter, source, item, slow, wait, sleep, nil)
	}
	var err error
	var report Report
	if len(references) == 1 {
		report, err = e.runKIS(ctx, pool, items, references[0], fetch, requestedAt)
	} else {
		report, err = e.runMajority(ctx, pool, items, references, fetch, requestedAt)
	}
	if err != nil {
		return Report{}, err
	}
	report.GeneratedAt = now().UTC()
	return report, nil
}

func validateReferences(references []Source, candidate Source, pool Pool) error {
	if !Serves(candidate, pool) {
		return fmt.Errorf("%w: candidate must serve pool %s", ErrConfig, pool)
	}
	names := make(map[string]bool, len(references))
	for _, ref := range references {
		if ref == nil || ref.Host() != HostLive || !Serves(ref, pool) {
			return fmt.Errorf("%w: references must be live sources serving pool %s", ErrConfig, pool)
		}
		name := ref.Name()
		if name == "" || name == candidate.Name() || names[name] {
			return fmt.Errorf("%w: duplicate or invalid reference %q", ErrConfig, name)
		}
		names[name] = true
	}
	if !names[ReferenceSource] {
		return fmt.Errorf("%w: the reference set must include %s on its live host", ErrConfig, ReferenceSource)
	}
	return nil
}

type equivalenceFetch func(Source, Item) ([]marketminute.Bar, string, error)

func validateEquivalenceItem(pool Pool, item Item) error {
	if item.Pool != pool {
		return fmt.Errorf("%w: item %s is not in pool %s", ErrConfig, item.Key(), pool)
	}
	return item.Validate()
}

func (e *Equivalence) runKIS(ctx context.Context, pool Pool, items []Item, kis Source, fetch equivalenceFetch, requestedAt time.Time) (Report, error) {
	var reference, candidate []marketminute.Bar
	var fetchErrors []string
	for _, item := range items {
		if err := validateEquivalenceItem(pool, item); err != nil {
			return Report{}, err
		}
		refBars, refFailure, refErr := fetch(kis, item)
		candBars, candFailure, candErr := fetch(e.Candidate, item)
		if err := ctx.Err(); err != nil {
			return Report{}, err
		}
		if refFailure != "" || candFailure != "" {
			fetchErrors = append(fetchErrors, fmt.Sprintf("%s %s: reference=%s candidate=%s", item.Symbol, item.From.UTC().Format(time.RFC3339), reportFailure(refFailure, refErr), reportFailure(candFailure, candErr)))
			continue
		}
		reference = append(reference, refBars...)
		candidate = append(candidate, candBars...)
	}
	report := CompareWithReach(e.Candidate.Name(), e.Candidate.Host(), pool, reference, candidate, e.MinOverlap, Reach(e.Candidate, pool), requestedAt)
	report.FetchErrors = fetchErrors
	if len(fetchErrors) > 0 {
		report.Verdict = VerdictFail
		report.Reasons = append(report.Reasons, fmt.Sprintf("%d items could not be read from both sources", len(fetchErrors)))
	}
	return report, nil
}

type referenceRead struct {
	name     string
	upstream string
	bars     []marketminute.Bar
	readable bool
}

func (e *Equivalence) runMajority(ctx context.Context, pool Pool, items []Item, sources []Source, fetch equivalenceFetch, requestedAt time.Time) (Report, error) {
	reads := make([]referenceRead, len(sources))
	for i, source := range sources {
		name := source.Name()
		reads[i] = referenceRead{name: name, upstream: referenceUpstream(name, pool)}
	}
	window := make(map[string]Minute)
	var candidate []marketminute.Bar
	var fetchErrors []string
	candidateFailed := false
	for _, item := range items {
		if err := validateEquivalenceItem(pool, item); err != nil {
			return Report{}, err
		}
		for at := item.From.UTC().Truncate(time.Minute); !at.Add(time.Minute).After(item.To); at = at.Add(time.Minute) {
			if at.Before(item.From) || e.Calendar != nil && !pool.AcceptsSegment(e.Calendar.Segment(pool.Market(), item.Venue, at)) {
				continue
			}
			minute := Minute{Symbol: item.Symbol, Venue: item.Venue, TimeUTC: at.Format(time.RFC3339)}
			window[barKey(marketminute.Bar{Symbol: item.Symbol, Venue: item.Venue}, at)] = minute
		}
		for i, source := range sources {
			bars, failure, err := fetch(source, item)
			if ctx.Err() != nil {
				return Report{}, ctx.Err()
			}
			if failure != "" {
				fetchErrors = append(fetchErrors, sourceFetchError(item, source.Name(), failure, err))
				continue
			}
			reads[i].bars = append(reads[i].bars, bars...)
			reads[i].readable = true
		}
		bars, failure, err := fetch(e.Candidate, item)
		if ctx.Err() != nil {
			return Report{}, ctx.Err()
		}
		if failure != "" {
			fetchErrors = append(fetchErrors, sourceFetchError(item, e.Candidate.Name(), failure, err))
			candidateFailed = true
			continue
		}
		candidate = append(candidate, bars...)
	}
	report := compareMajority(e.Candidate.Name(), e.Candidate.Host(), pool, window, reads, candidate, e.MinOverlap, Reach(e.Candidate, pool), requestedAt)
	report.FetchErrors = fetchErrors
	if candidateFailed {
		report.Verdict = VerdictFail
		report.Reasons = append(report.Reasons, "candidate items could not be read")
	}
	return report, nil
}

func sourceFetchError(item Item, source, failure string, err error) string {
	return fmt.Sprintf("%s %s: %s=%s", item.Symbol, item.From.UTC().Format(time.RFC3339), source, reportFailure(failure, err))
}

// Reference upstreams default to the source's own identifier. In US pools,
// KIS and KB provisionally share an upstream (hk 9020 measurements).
func referenceUpstream(source string, pool Pool) string {
	if pool.Market() == "us" && (source == SourceKIS || source == SourceKB) {
		return "kis-kb-us"
	}
	return source
}

type vote struct {
	source   string
	upstream string
	bar      marketminute.Bar
}

func compareMajority(source string, host Host, pool Pool, window map[string]Minute, reads []referenceRead, candidate []marketminute.Bar, minOverlap int, reach time.Duration, requestedAt time.Time) Report {
	outOfReach := 0
	if reach > 0 && !requestedAt.IsZero() {
		boundary := requestedAt.Add(-reach)
		for key, minute := range window {
			at, err := time.Parse(time.RFC3339, minute.TimeUTC)
			if err == nil && at.Before(boundary) {
				delete(window, key)
				outOfReach++
			}
		}
	}
	ballots := make(map[string][]vote, len(window))
	names := append(make([]string, 0, len(reads)), SourceKIS)
	readable, duplicateConflicts := 0, 0
	for _, read := range reads {
		if read.name != SourceKIS {
			names = append(names, read.name)
		}
		if read.readable {
			readable++
		}
		bars, _, conflicts := distinct(read.bars, 0)
		duplicateConflicts += conflicts
		for key, bar := range bars {
			if _, ok := window[key]; ok {
				ballots[key] = append(ballots[key], vote{source: read.name, upstream: read.upstream, bar: bar})
			}
		}
	}
	// Keep KIS first and sort the rest for a stable reference set in reports.
	sort.Strings(names[1:])

	keys := make([]string, 0, len(window))
	for key := range window {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	var reference []marketminute.Bar
	var majority []MajorityMinute
	var unresolved []Minute
	deviations := make(map[string][]Minute)
	candidates, _, _ := distinct(candidate, 0)
	unresolvedExtras := 0
	for _, key := range keys {
		minute := window[key]
		votes := ballots[key]
		winner, ok := majorityBar(votes)
		if !ok {
			unresolved = append(unresolved, minute)
			if _, exists := candidates[key]; exists {
				unresolvedExtras++
			}
			continue
		}
		for _, voter := range votes {
			if !SameOHLCV(winner, voter.bar) {
				deviations[voter.source] = append(deviations[voter.source], minute)
			}
		}
		winner.Source, winner.Value = majorityReference, nil
		reference = append(reference, winner)
		majority = append(majority, MajorityMinute{Minute: minute, Open: winner.Open, High: winner.High, Low: winner.Low, Close: winner.Close, Volume: winner.Volume})
	}
	report := compare(source, host, pool, reference, candidate, minOverlap, majorityReference, 0, time.Time{})
	report.OutOfReach = outOfReach
	report.ReferenceSet = names
	report.MajorityMinutes = majority
	report.UnresolvedMinutes = unresolved
	report.Deviations = deviations
	report.KISDeviations = deviations[SourceKIS]
	report.ExtraAtCandidate -= unresolvedExtras
	if duplicateConflicts > 0 {
		report.DuplicateConflicts += duplicateConflicts
		report.Reasons = append(report.Reasons, fmt.Sprintf("%d reference minutes were read twice with different values", duplicateConflicts))
	}
	if readable < 2 {
		report.Reasons = append(report.Reasons, fmt.Sprintf("only %d reference sources were readable; need at least 2", readable))
	}
	if len(unresolved)*20 > len(window) {
		report.Reasons = append(report.Reasons, fmt.Sprintf("unresolved minutes %d/%d exceed 5%% of the window", len(unresolved), len(window)))
	}
	if len(report.Reasons) > 0 {
		report.Verdict = VerdictFail
	}
	return report
}

func majorityBar(votes []vote) (marketminute.Bar, bool) {
	type upstreamVote struct {
		bar        marketminute.Bar
		conflicted bool
	}
	byUpstream := make(map[string]int, len(votes))
	ballots := make([]upstreamVote, 0, len(votes))
	for _, voter := range votes {
		if index, seen := byUpstream[voter.upstream]; seen {
			if !SameOHLCV(ballots[index].bar, voter.bar) {
				ballots[index].conflicted = true
			}
			continue
		}
		byUpstream[voter.upstream] = len(ballots)
		ballots = append(ballots, upstreamVote{bar: voter.bar})
	}

	// A conflicted upstream has no value to support, but it still returned
	// data and counts toward the majority denominator.
	for i, voter := range ballots {
		if voter.conflicted {
			continue
		}
		count := 1
		for _, other := range ballots[i+1:] {
			if !other.conflicted && SameOHLCV(voter.bar, other.bar) {
				count++
			}
		}
		if count >= 2 && count > len(ballots)/2 {
			return voter.bar, true
		}
	}
	return marketminute.Bar{}, false
}

func reportFailure(failure string, err error) string {
	if failure == "" {
		return "ok"
	}
	var diagnostic interface {
		DiagnosticStage() string
		DiagnosticClass() string
	}
	if errors.As(err, &diagnostic) {
		return fmt.Sprintf("%s stage=%s error_class=%s", failure, diagnostic.DiagnosticStage(), diagnostic.DiagnosticClass())
	}
	return failure
}

func orNone(class string) string {
	if class == "" {
		return "ok"
	}
	return class
}
