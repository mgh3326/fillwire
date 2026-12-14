package sourcepool

import (
	"encoding/json"
	"fmt"
	"os"
	"sort"
	"sync"
	"time"

	"github.com/mgh3326/fillwire/internal/marketminute"
)

// Tolerance is the documented KIS-only equivalence rule.
const Tolerance = "closed one-minute bars, unadjusted prices; volume exact; open, high, low and close the same tick (equal as decimals); every KIS bar in the window present at the candidate"

const majorityReference = "majority"

const majorityTolerance = "closed one-minute bars, unadjusted prices; volume exact; open, high, low and close the same tick (equal as decimals); every reference majority bar in the window present at the candidate"

// ReportVersion is the report file's schema version.
const ReportVersion = 1

// DefaultMinOverlap is the smallest number of minutes both sources must share
// before a run can pass. An empty or tiny overlap proves nothing.
const DefaultMinOverlap = 60

// Verdict is a report's outcome.
type Verdict string

const (
	VerdictPass Verdict = "pass"
	VerdictFail Verdict = "fail"
)

// Mismatch is one minute where the candidate differs from the reference series.
type Mismatch struct {
	Symbol    string               `json:"symbol"`
	TimeUTC   string               `json:"time_utc"`
	Fields    []string             `json:"fields"`
	Reference marketminute.RowJSON `json:"reference"`
	Candidate marketminute.RowJSON `json:"candidate"`
}

// Minute identifies one venue, symbol and bar start in a gate window.
type Minute struct {
	Symbol  string `json:"symbol"`
	Venue   string `json:"venue"`
	TimeUTC string `json:"time_utc"`
}

// MajorityMinute records the agreed OHLCV for one minute.
type MajorityMinute struct {
	Minute
	Open   string `json:"open"`
	High   string `json:"high"`
	Low    string `json:"low"`
	Close  string `json:"close"`
	Volume string `json:"volume"`
}

// Report is the stored result of one overlap run. WriteReport and ReadReport
// persist it as evidence for the gate.
type Report struct {
	Version           int                 `json:"version"`
	Source            string              `json:"source"`
	Host              Host                `json:"host"`
	Pool              Pool                `json:"pool"`
	Reference         string              `json:"reference"`
	Tolerance         string              `json:"tolerance"`
	GeneratedAt       time.Time           `json:"generated_at"`
	Symbols           []string            `json:"symbols"`
	MinOverlap        int                 `json:"min_overlap"`
	ReferenceSet      []string            `json:"reference_set,omitempty"`
	MajorityMinutes   []MajorityMinute    `json:"majority_minutes,omitempty"`
	KISDeviations     []Minute            `json:"kis_deviations,omitempty"`
	Deviations        map[string][]Minute `json:"deviations,omitempty"`
	UnresolvedMinutes []Minute            `json:"unresolved_minutes,omitempty"`
	// ReferenceBars and CandidateBars count the distinct closed minutes
	// (venue, symbol, start) each source returned; a minute read twice counts
	// once, and DuplicateConflicts counts minutes read twice with different
	// values, which fails the run.
	ReferenceBars int `json:"reference_bars"`
	CandidateBars int `json:"candidate_bars"`
	// Overlap counts minutes both returned; Matched of them agree.
	Overlap int `json:"overlap"`
	Matched int `json:"matched"`
	// MissingAtCandidate counts reference minutes absent at the candidate.
	// ExtraAtCandidate counts candidate minutes outside the reference series
	// and unresolved minutes. Extras do not affect the verdict.
	MissingAtCandidate int `json:"missing_at_candidate"`
	// OutOfReach counts reference minutes earlier than the candidate source's
	// declared lookback. They are excluded from coverage and the verdict.
	OutOfReach int `json:"out_of_reach,omitempty"`
	// Coverage is Matched / ReferenceBars.
	Coverage           float64    `json:"coverage"`
	ExtraAtCandidate   int        `json:"extra_at_candidate"`
	DuplicateConflicts int        `json:"duplicate_conflicts"`
	MismatchCount      int        `json:"mismatch_count"`
	Mismatches         []Mismatch `json:"mismatches,omitempty"`
	// OffsetHint is set when the candidate matches the reference after moving every
	// candidate bar by one minute: its timestamp is the other bar edge.
	OffsetHint  string   `json:"offset_hint,omitempty"`
	FetchErrors []string `json:"fetch_errors,omitempty"`
	Verdict     Verdict  `json:"verdict"`
	Reasons     []string `json:"reasons,omitempty"`
}

const maxMismatchesKept = 50

// Compare judges candidate bars against KIS bars for one source and pool. It
// passes only when the overlap reaches minOverlap, no overlapping minute
// differs and no KIS minute is missing at the candidate.
func Compare(source string, host Host, pool Pool, reference, candidate []marketminute.Bar, minOverlap int) Report {
	report := compare(source, host, pool, reference, candidate, minOverlap, ReferenceSource, 0, time.Time{})
	report.ReferenceSet = []string{ReferenceSource}
	return report
}

// CompareWithReach judges a candidate against the reference bars it could
// have read at requestedAt. A zero reach retains the unlimited behavior.
func CompareWithReach(source string, host Host, pool Pool, reference, candidate []marketminute.Bar, minOverlap int, reach time.Duration, requestedAt time.Time) Report {
	report := compare(source, host, pool, reference, candidate, minOverlap, ReferenceSource, reach, requestedAt)
	report.ReferenceSet = []string{ReferenceSource}
	return report
}

func compare(source string, host Host, pool Pool, reference, candidate []marketminute.Bar, minOverlap int, referenceKind string, reach time.Duration, requestedAt time.Time) Report {
	if minOverlap <= 0 {
		minOverlap = DefaultMinOverlap
	}
	report := Report{
		Version: ReportVersion, Source: source, Host: host, Pool: pool, Reference: referenceKind,
		Tolerance: Tolerance, MinOverlap: minOverlap,
	}
	referenceLabel := ReferenceSource
	if referenceKind == majorityReference {
		report.Tolerance = majorityTolerance
		referenceLabel = "reference majority"
	}
	symbols := map[string]bool{}
	for _, bar := range reference {
		symbols[bar.Symbol] = true
	}
	for symbol := range symbols {
		report.Symbols = append(report.Symbols, symbol)
	}
	sort.Strings(report.Symbols)

	if reach > 0 && !requestedAt.IsZero() {
		boundary := requestedAt.Add(-reach)
		inReach := make([]marketminute.Bar, 0, len(reference))
		for _, bar := range reference {
			if bar.TimeUTC.Before(boundary) {
				report.OutOfReach++
				continue
			}
			inReach = append(inReach, bar)
		}
		reference = inReach
	}
	tally := compareShifted(reference, candidate, 0)
	report.ReferenceBars, report.CandidateBars = tally.references, tally.candidates
	report.DuplicateConflicts = tally.conflicts
	report.Overlap, report.Matched = tally.overlap, tally.matched
	report.MissingAtCandidate, report.ExtraAtCandidate = tally.missing, tally.extra
	report.MismatchCount = len(tally.mismatches)
	if report.ReferenceBars > 0 {
		report.Coverage = float64(report.Matched) / float64(report.ReferenceBars)
	}
	if len(tally.mismatches) > maxMismatchesKept {
		report.Mismatches = tally.mismatches[:maxMismatchesKept]
	} else {
		report.Mismatches = tally.mismatches
	}

	if report.Overlap < minOverlap {
		report.Reasons = append(report.Reasons, fmt.Sprintf("overlap %d is below the minimum %d", report.Overlap, minOverlap))
	}
	if report.MismatchCount > 0 {
		report.Reasons = append(report.Reasons, fmt.Sprintf("%d overlapping minutes differ", report.MismatchCount))
	}
	if report.MissingAtCandidate > 0 {
		report.Reasons = append(report.Reasons, fmt.Sprintf("%d %s minutes are missing at the candidate", report.MissingAtCandidate, referenceLabel))
	}
	if report.DuplicateConflicts > 0 {
		report.Reasons = append(report.Reasons, fmt.Sprintf("%d minutes were read twice with different values", report.DuplicateConflicts))
	}
	if len(report.Reasons) == 0 {
		report.Verdict = VerdictPass
		return report
	}
	report.Verdict = VerdictFail
	for _, shift := range []time.Duration{-time.Minute, time.Minute} {
		moved := compareShifted(reference, candidate, shift)
		if moved.overlap >= minOverlap && len(moved.mismatches) == 0 && moved.conflicts == 0 && moved.matched > tally.matched {
			report.OffsetHint = fmt.Sprintf("candidate matches %s when its bars move by %s: its timestamp names the other edge of the minute", referenceLabel, shift)
		}
	}
	return report
}

type tally struct {
	references, candidates           int
	overlap, matched, missing, extra int
	conflicts                        int
	mismatches                       []Mismatch
}

func barKey(bar marketminute.Bar, at time.Time) string {
	return bar.Venue + "|" + bar.Symbol + "|" + at.UTC().Format(time.RFC3339)
}

// distinct keys bars by venue, symbol and start (after shift), so repeated
// or overlapping windows count each minute once. Two different bars for one
// minute are a conflict.
func distinct(bars []marketminute.Bar, shift time.Duration) (map[string]marketminute.Bar, []string, int) {
	byKey := make(map[string]marketminute.Bar, len(bars))
	order := make([]string, 0, len(bars))
	conflicts := 0
	for _, bar := range bars {
		bar.TimeUTC = bar.TimeUTC.Add(shift)
		key := barKey(bar, bar.TimeUTC)
		if previous, seen := byKey[key]; seen {
			if !SameOHLCV(previous, bar) {
				conflicts++
			}
			continue
		}
		byKey[key] = bar
		order = append(order, key)
	}
	return byKey, order, conflicts
}

func compareShifted(reference, candidate []marketminute.Bar, shift time.Duration) tally {
	refs, refOrder, refConflicts := distinct(reference, 0)
	cands, _, candConflicts := distinct(candidate, shift)
	result := tally{references: len(refs), candidates: len(cands), conflicts: refConflicts + candConflicts}
	for _, key := range refOrder {
		ref := refs[key]
		other, ok := cands[key]
		if !ok {
			result.missing++
			continue
		}
		result.overlap++
		fields := DifferingFields(ref, other)
		if len(fields) == 0 {
			result.matched++
			continue
		}
		result.mismatches = append(result.mismatches, Mismatch{
			Symbol: ref.Symbol, TimeUTC: ref.TimeUTC.UTC().Format(time.RFC3339),
			Fields: fields, Reference: ref.Row(), Candidate: other.Row(),
		})
	}
	for key := range cands {
		if _, ok := refs[key]; !ok {
			result.extra++
		}
	}
	return result
}

// WriteReport stores a report as indented JSON at path.
func WriteReport(path string, report Report) error {
	data, err := json.MarshalIndent(report, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(path, append(data, '\n'), 0o644)
}

// ReadReport loads a report written by WriteReport.
func ReadReport(path string) (Report, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return Report{}, err
	}
	var report Report
	if err := json.Unmarshal(data, &report); err != nil {
		return Report{}, err
	}
	return report, nil
}

// GateState is an operator's configured decision for one source and pool.
type GateState string

const (
	// GateUnverified is the default: the source does not serve the pool.
	GateUnverified GateState = "unverified"
	// GatePassed admits the source, but only together with a passing report.
	GatePassed GateState = "passed"
)

// GateEntry is one configured gate decision. Report is the equivalence
// report file that backs a "passed" state.
type GateEntry struct {
	Source string    `toml:"source" json:"source"`
	Pool   Pool      `toml:"pool" json:"pool"`
	State  GateState `toml:"state" json:"state"`
	Report string    `toml:"report" json:"report"`
}

// Gate decides which source serves which pool. Admission is configuration:
// a non-reference source is admitted only by a "passed" entry whose report
// file is a passing run of that exact source, host and pool. The
// gate never promotes a source on its own. Demote removes a source for the
// rest of the process; nothing re-admits it at runtime.
type Gate struct {
	mu       sync.Mutex
	admitted map[string]bool
	demoted  map[string]string
}

func gateKey(source string, pool Pool) string { return source + "|" + string(pool) }

// NewGate checks every entry against its sources and reports. An entry for
// an unknown source or pool, a duplicate, or a "passed" entry whose report is
// missing, failing or about another source, host or pool is refused.
func NewGate(entries []GateEntry, sources []Source, readReport func(string) (Report, error)) (*Gate, error) {
	if readReport == nil {
		readReport = ReadReport
	}
	byName := make(map[string]Source, len(sources))
	for _, source := range sources {
		byName[source.Name()] = source
	}
	gate := &Gate{admitted: map[string]bool{}, demoted: map[string]string{}}
	for _, entry := range entries {
		source, ok := byName[entry.Source]
		if !ok {
			return nil, fmt.Errorf("%w: gate entry names unknown source %q", ErrConfig, entry.Source)
		}
		if entry.Source == ReferenceSource {
			return nil, fmt.Errorf("%w: %s is the reference and takes no gate entry", ErrConfig, ReferenceSource)
		}
		if !entry.Pool.Valid() || !Serves(source, entry.Pool) {
			return nil, fmt.Errorf("%w: source %s does not serve pool %q", ErrConfig, entry.Source, entry.Pool)
		}
		key := gateKey(entry.Source, entry.Pool)
		if _, dup := gate.admitted[key]; dup {
			return nil, fmt.Errorf("%w: duplicate gate entry for %s %s", ErrConfig, entry.Source, entry.Pool)
		}
		switch entry.State {
		case GateUnverified, "":
			gate.admitted[key] = false
		case GatePassed:
			if entry.Report == "" {
				return nil, fmt.Errorf("%w: %s %s is passed without a report file", ErrConfig, entry.Source, entry.Pool)
			}
			report, err := readReport(entry.Report)
			if err != nil {
				return nil, fmt.Errorf("%w: %s %s report: %v", ErrConfig, entry.Source, entry.Pool, err)
			}
			if err := report.backs(entry.Source, source.Host(), entry.Pool); err != nil {
				return nil, fmt.Errorf("%w: %s %s report: %v", ErrConfig, entry.Source, entry.Pool, err)
			}
			gate.admitted[key] = true
		default:
			return nil, fmt.Errorf("%w: gate state %q must be unverified or passed", ErrConfig, entry.State)
		}
	}
	return gate, nil
}

// backs reports why the report cannot back a passed entry, or nil.
func (r Report) backs(source string, host Host, pool Pool) error {
	switch {
	case r.Version != ReportVersion:
		return fmt.Errorf("version %d is not %d", r.Version, ReportVersion)
	case r.Source != source || r.Pool != pool:
		return fmt.Errorf("the report is for %s %s", r.Source, r.Pool)
	case r.Host != host:
		return fmt.Errorf("the report read the %s host, the source reads the %s host", r.Host, host)
	case r.Reference != ReferenceSource && !r.hasMajorityEvidence():
		return fmt.Errorf("the reference is %q, not %s", r.Reference, ReferenceSource)
	case r.Verdict != VerdictPass:
		return fmt.Errorf("the verdict is %q", r.Verdict)
	case r.MinOverlap < DefaultMinOverlap || r.Overlap < r.MinOverlap:
		return fmt.Errorf("overlap %d (minimum %d) is too small to prove equivalence", r.Overlap, r.MinOverlap)
	case r.MismatchCount != 0 || r.MissingAtCandidate != 0 || r.DuplicateConflicts != 0 || r.Matched != r.Overlap:
		return fmt.Errorf("the report records differences")
	}
	return nil
}

func (r Report) hasMajorityEvidence() bool {
	if r.Reference != majorityReference || len(r.ReferenceSet) < 2 ||
		len(r.MajorityMinutes) != r.ReferenceBars || r.ReferenceBars != r.Matched ||
		len(r.UnresolvedMinutes)*20 > len(r.MajorityMinutes)+len(r.UnresolvedMinutes) {
		return false
	}
	seen := make(map[string]bool, len(r.ReferenceSet))
	for _, source := range r.ReferenceSet {
		if source == "" || source == r.Source || seen[source] {
			return false
		}
		seen[source] = true
	}
	return seen[ReferenceSource]
}

// Admitted reports whether source may serve pool now. The reference is
// admitted for every pool it serves unless it was demoted.
func (g *Gate) Admitted(source Source, pool Pool) bool {
	if !Serves(source, pool) {
		return false
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	key := gateKey(source.Name(), pool)
	if _, demoted := g.demoted[key]; demoted {
		return false
	}
	if source.Name() == ReferenceSource {
		// Only a live-host reference may serve or judge; a paper-host KIS
		// reader is not real data either.
		return source.Host() == HostLive
	}
	return g.admitted[key]
}

// Demote removes source from pool for the rest of the process. It is one
// way; the reason is kept for Demoted.
func (g *Gate) Demote(source string, pool Pool, reason string) {
	g.mu.Lock()
	defer g.mu.Unlock()
	key := gateKey(source, pool)
	if _, done := g.demoted[key]; !done {
		g.demoted[key] = reason
	}
}

// Demoted returns the demotion reasons keyed "source|pool".
func (g *Gate) Demoted() map[string]string {
	g.mu.Lock()
	defer g.mu.Unlock()
	out := make(map[string]string, len(g.demoted))
	for key, reason := range g.demoted {
		out[key] = reason
	}
	return out
}
