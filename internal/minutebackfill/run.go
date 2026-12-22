package minutebackfill

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"slices"
	"sync"
	"time"

	"github.com/mgh3326/fillwire/internal/kst"
	"github.com/mgh3326/fillwire/internal/marketminute"
	"github.com/mgh3326/fillwire/internal/sourcepool"
)

type SourceVenue struct {
	Source string
	Scope
}

type Manifest struct {
	Job
	Source, TR, Adjustment, Batch string
	Verification                  Verification
	Status, Reason                string
	// ComparedWith marks a failed cross-check and CrossCheckedWith a passed
	// one. Both are audit records that store no bars and complete no job.
	ComparedWith, CrossCheckedWith string
	FetchedAt                      time.Time
	Calls                          int
	History
}

func (m Manifest) Coverage() map[string]int {
	segments := make(map[string]int)
	for _, bar := range m.Bars {
		// Crypto has no sessions, so its bars carry no segment.
		if bar.SessionSegment != "" {
			segments[bar.SessionSegment]++
		}
	}
	return segments
}

func (m Manifest) checksum() (string, int64, error) {
	if m.Status == "error" {
		return "", 0, nil
	}
	hash := sha256.New()
	var bytes int64
	for _, bar := range m.Bars {
		row, err := marketminute.MarshalRow(bar)
		if err != nil {
			return "", 0, err
		}
		hash.Write(row)
		io.WriteString(hash, "\n")
		bytes += int64(len(row) + 1)
	}
	return fmt.Sprintf("%x", hash.Sum(nil)), bytes, nil
}

type Store interface {
	Done(context.Context, Job) (bool, error)
	// CrossChecks holds the latest recorded comparison of each source and
	// venue: true passed, false mismatched.
	CrossChecks(context.Context) (map[SourceVenue]bool, error)
	Save(context.Context, Manifest) error
}

// PiReader reports the stored minute starts for one job from pi's operational
// store. Implementations must be read-only.
type PiReader interface {
	Times(context.Context, Job) ([]time.Time, error)
}

type RunOptions struct {
	Jobs       []Job
	Sources    []Source
	Batch      string
	CrossCheck int
	// Recheck ignores the recorded comparisons of a source and venue and
	// admits it only if this run's cross-check passes.
	Recheck []SourceVenue
	// SkipPresentInPi enables a read-only completeness check against pi before
	// a job is fetched. Pi is unused when the option is false.
	SkipPresentInPi bool
	Pi              PiReader
}

type Summary struct {
	Completed, Skipped, Failed int
	Excluded                   map[SourceVenue]string
	// Counts are observations, including sample reads. A later fetch of the
	// same job is counted separately.
	Dropped, ClosingMismatches map[SourceVenue]int
}

// Run checks a sample before starting workers so a failing source cannot
// commit bars for a venue while its sample is still being checked.
func (e Environment) Run(ctx context.Context, store Store, opts RunOptions) (Summary, error) {
	summary := Summary{
		Excluded: make(map[SourceVenue]string), Dropped: make(map[SourceVenue]int),
		ClosingMismatches: make(map[SourceVenue]int),
	}
	if e.Calendar == nil || opts.CrossCheck < 1 || opts.Batch == "" {
		return summary, errors.New("calendar, batch and a positive cross-check count are required")
	}
	readers := make([]reader, 0, len(opts.Sources))
	names := make(map[string]bool)
	for _, source := range opts.Sources {
		if names[source.Name] {
			return summary, errors.New("duplicate history source")
		}
		names[source.Name] = true
		if source.Name == sourcepool.SourceKIS {
			if err := e.CheckDaytime(); err != nil {
				return summary, err
			}
		}
		r, err := e.reader(source)
		if err != nil {
			return summary, err
		}
		readers = append(readers, r)
	}
	var pending, requested []Job
	seen := make(map[Job]bool)
	for _, job := range opts.Jobs {
		if _, _, err := job.Bounds(); err != nil {
			return summary, err
		}
		if seen[job] {
			continue
		}
		seen[job] = true
		if opts.SkipPresentInPi {
			if opts.Pi == nil {
				return summary, errors.New("pi reader is required when skipping present days")
			}
			present, err := completeInPi(ctx, e.Calendar, opts.Pi, job)
			if err != nil {
				return summary, err
			}
			if present {
				requested = append(requested, job)
				if err := store.Save(ctx, Manifest{Job: job, Source: "PI", TR: "READ_ONLY", Adjustment: "UNKNOWN",
					Batch: opts.Batch, Status: "skipped", Reason: "present_in_pi", FetchedAt: e.clock().Now()}); err != nil {
					return summary, err
				}
				summary.Skipped++
				continue
			}
		}
		requested = append(requested, job)
		done, err := store.Done(ctx, job)
		if err != nil {
			return summary, err
		}
		if done {
			summary.Skipped++
		} else {
			pending = append(pending, job)
		}
	}

	checked, err := store.CrossChecks(ctx)
	if err != nil {
		return summary, err
	}
	for key, passed := range checked {
		if !passed && !slices.Contains(opts.Recheck, key) {
			summary.Excluded[key] = "recorded OHLCV mismatch"
		}
	}
	if err := e.crossCheck(ctx, store, requested, pending, readers, opts, checked, &summary); err != nil {
		return summary, err
	}

	queues := make([][]Job, len(readers))
	next := make(map[Scope]int)
	for _, job := range pending {
		var eligible []int
		for i, r := range readers {
			if r.supports(job) && summary.Excluded[SourceVenue{r.Name, job.Scope}] == "" {
				eligible = append(eligible, i)
			}
		}
		if len(eligible) == 0 {
			if err := store.Save(ctx, Manifest{Job: job, Source: "NONE", TR: "NONE", Adjustment: "UNKNOWN",
				Batch: opts.Batch, Status: "error", Reason: "no_admitted_source", FetchedAt: e.clock().Now()}); err != nil {
				return summary, err
			}
			summary.Failed++
			continue
		}
		i := eligible[next[job.Scope]%len(eligible)]
		next[job.Scope]++
		queues[i] = append(queues[i], job)
	}

	type outcome struct {
		completed, failed int
		dropped           map[SourceVenue]int
		err               error
	}
	results := make(chan outcome, len(readers))
	var workers sync.WaitGroup
	workCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	for i, jobs := range queues {
		if len(jobs) == 0 {
			continue
		}
		r := readers[i]
		workers.Go(func() {
			out := outcome{dropped: make(map[SourceVenue]int)}
			defer func() {
				if out.err == ErrUpbitBlocked {
					cancel()
				}
				results <- out
			}()
			for _, job := range jobs {
				if workCtx.Err() != nil {
					return
				}
				m := r.manifest(workCtx, job, opts.Batch)
				if workCtx.Err() != nil {
					return
				}
				// Save the failed attempt before stopping on a ban.
				var halt error
				for _, reason := range []error{ErrDaytime, ErrUpbitBlocked} {
					if errors.Is(m.Err, reason) {
						halt = reason
					}
				}
				if halt != nil && m.Calls == 0 {
					out.err = halt
					return
				}
				m.filterBars(out.dropped)
				if err := store.Save(workCtx, m); err != nil {
					out.err = err
					cancel()
					return
				}
				if m.Status == "error" {
					out.failed++
				} else {
					out.completed++
				}
				if halt != nil {
					out.err = halt
					return
				}
			}
		})
	}
	workers.Wait()
	close(results)
	var runErr error
	for out := range results {
		summary.Completed += out.completed
		summary.Failed += out.failed
		for key, count := range out.dropped {
			summary.Dropped[key] += count
		}
		runErr = errors.Join(runErr, out.err)
	}
	return summary, errors.Join(runErr, ctx.Err())
}

func (r reader) manifest(ctx context.Context, job Job, batch string) Manifest {
	history, calls := r.fetch(ctx, job)
	m := Manifest{Job: job, Source: r.Name, TR: r.TR, Adjustment: r.Adjustment, Batch: batch,
		Verification: r.Evidence[job.Scope], FetchedAt: r.env.clock().Now(), Calls: calls, History: history}
	switch {
	case history.Err != nil:
		m.Status, m.Reason = "error", "history_fetch_failed"
		if history.End != "" {
			m.Reason = history.End
		}
		if errors.Is(history.Err, ErrDaytime) {
			m.Reason = "daytime_refused"
		}
	case len(history.Bars) == 0:
		m.Status, m.Reason = "empty", "no_bars_on_date"
	default:
		m.Status = "ok"
	}
	return m
}

// crossCheck compares each verified non-reference source with KIS for KR.
// US currently has one integrated reader, so there is no independent pair.
//
// A source KIS cannot be compared with in this run (every day it would take is
// outside KIS retention) is admitted only on an earlier recorded pass.
func (e Environment) crossCheck(ctx context.Context, store Store, requested, pending []Job, readers []reader,
	opts RunOptions, checked map[SourceVenue]bool, summary *Summary,
) error {
	excluded := summary.Excluded
	reference := slices.IndexFunc(readers, func(r reader) bool { return r.Name == sourcepool.SourceKIS })
	if reference < 0 {
		for _, r := range readers {
			for scope := range r.Evidence {
				if scope.Market == "kr" {
					excluded[SourceVenue{r.Name, scope}] = "KIS reference required for KR"
				}
			}
		}
		return nil
	}
	cache, open := make(map[Job]Manifest), make(map[Job]bool, len(pending))
	for _, job := range pending {
		open[job] = true
	}
	for _, r := range readers {
		if r.Name == sourcepool.SourceKIS {
			continue
		}
		passed, sampled := make(map[Scope]Manifest), make(map[Scope]int)
		// A recheck also samples completed days: KIS may already have filled
		// every day it still serves.
		for _, job := range requested {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			key := SourceVenue{r.Name, job.Scope}
			if !open[job] && !slices.Contains(opts.Recheck, key) {
				continue
			}
			if excluded[key] != "" || !r.supports(job) || !readers[reference].supports(job) || sampled[job.Scope] >= opts.CrossCheck {
				continue
			}
			sampled[job.Scope]++
			base, ok := cache[job]
			if !ok {
				base = readers[reference].manifest(ctx, job, opts.Batch)
				base.filterBars(summary.Dropped)
				cache[job] = base
			}
			if base.Status == "error" {
				excluded[key] = "reference sample unavailable"
				continue
			}
			candidate := r.manifest(ctx, job, opts.Batch)
			if candidate.Status == "error" {
				excluded[key] = "candidate sample unavailable"
				continue
			}
			candidate.filterBars(summary.Dropped)
			if job.Market == "kr" && job.Venue == "KRX" && closingMismatch(base.Bars, candidate.Bars) {
				summary.ClosingMismatches[key]++
			}
			reason, compared := compare(job.Venue, base.Bars, candidate.Bars)
			candidate.Bars = nil // Cross-check manifests are audit records only.
			if reason != "" {
				excluded[key] = reason
				candidate.Status, candidate.Reason, candidate.ComparedWith = "error", reason, base.Source
				if err := store.Save(ctx, candidate); err != nil {
					return err
				}
				continue
			}
			if compared > 0 {
				candidate.Status, candidate.Reason, candidate.CrossCheckedWith = "error", "cross_check_passed", base.Source
				passed[job.Scope] = candidate
			}
		}
		for scope := range sampled {
			key := SourceVenue{r.Name, scope}
			if excluded[key] != "" {
				continue
			}
			record, ok := passed[scope]
			if !ok {
				excluded[key] = "sample has no comparable bars"
				continue
			}
			if err := store.Save(ctx, record); err != nil {
				return err
			}
		}
		for _, key := range opts.Recheck {
			if key.Source == r.Name && sampled[key.Scope] == 0 && excluded[key] == "" {
				excluded[key] = "recheck found no day to compare with KIS"
			}
		}
		for _, job := range pending {
			key := SourceVenue{r.Name, job.Scope}
			if job.Market == "kr" && r.supports(job) && sampled[job.Scope] == 0 && excluded[key] == "" && !checked[key] {
				excluded[key] = "no successful cross-check with KIS"
			}
		}
	}
	return nil
}

func comparedSegment(venue, segment string) bool {
	switch venue {
	case "KRX":
		return sourcepool.PoolKRXRegular.AcceptsSegment(segment) || segment == marketminute.SegmentKRXAfter
	case "NXT":
		return sourcepool.PoolNXT.AcceptsSegment(segment)
	default:
		return false
	}
}

func isKSTMinute(bar marketminute.Bar, hour, minute int) bool {
	at := bar.TimeUTC.In(kst.Zone)
	return at.Hour() == hour && at.Minute() == minute
}

func (m *Manifest) filterBars(dropped map[SourceVenue]int) {
	if m.Market != "kr" || m.Status != "ok" {
		return
	}
	kept := make([]marketminute.Bar, 0, len(m.Bars))
	for _, bar := range m.Bars {
		if comparedSegment(m.Venue, bar.SessionSegment) ||
			m.Venue == "KRX" && (isKSTMinute(bar, 15, 30) ||
				m.Source == sourcepool.SourceKiwoom && isKSTMinute(bar, 15, 35)) {
			kept = append(kept, bar)
		}
	}
	if count := len(m.Bars) - len(kept); count > 0 {
		dropped[SourceVenue{m.Source, m.Scope}] += count
	}
	m.Bars = kept
	if len(kept) == 0 {
		m.Status, m.Reason = "empty", "no_bars_on_date"
	}
}

func closingMismatch(want, got []marketminute.Bar) bool {
	isClose := func(bar marketminute.Bar) bool { return isKSTMinute(bar, 15, 30) }
	i, j := slices.IndexFunc(want, isClose), slices.IndexFunc(got, isClose)
	return i >= 0 && j >= 0 && len(sourcepool.DifferingFields(want[i], got[j])) > 0
}

func sessionMinutes(venue string, bars []marketminute.Bar) []marketminute.Bar {
	var out []marketminute.Bar
	for _, bar := range bars {
		if comparedSegment(venue, bar.SessionSegment) {
			out = append(out, bar)
		}
	}
	return out
}

// compare returns why got differs from want inside the venue's sessions, or
// "" and the number of minutes that matched.
func compare(venue string, want, got []marketminute.Bar) (string, int) {
	want, got = sessionMinutes(venue, want), sessionMinutes(venue, got)
	for i := 0; i < min(len(want), len(got)); i++ {
		if !want[i].TimeUTC.Equal(got[i].TimeUTC) {
			return fmt.Sprintf("minute_set_mismatch at %s versus %s", want[i].TimeUTC.UTC().Format(time.RFC3339), got[i].TimeUTC.UTC().Format(time.RFC3339)), 0
		}
		if fields := sourcepool.DifferingFields(want[i], got[i]); len(fields) != 0 {
			return fmt.Sprintf("ohlcv_mismatch at %s fields=%v", want[i].TimeUTC.UTC().Format(time.RFC3339), fields), 0
		}
	}
	if len(want) != len(got) {
		return fmt.Sprintf("minute_count_mismatch reference=%d candidate=%d", len(want), len(got)), 0
	}
	return "", len(want)
}

// Probe reads a supported sample without requiring verification or a database.
func (e Environment) Probe(ctx context.Context, source Source, jobs []Job) ([]Manifest, error) {
	r, err := e.reader(source)
	if err != nil {
		return nil, err
	}
	if r.Name == sourcepool.SourceKIS {
		if err := e.CheckDaytime(); err != nil {
			return nil, err
		}
	}
	results := make([]Manifest, 0, len(jobs))
	for _, job := range jobs {
		if ctx.Err() != nil {
			return results, ctx.Err()
		}
		results = append(results, r.manifest(ctx, job, ""))
	}
	return results, nil
}
