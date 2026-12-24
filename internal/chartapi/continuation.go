package chartapi

import (
	"context"
	"errors"
	"slices"
	"time"

	"github.com/mgh3326/fillwire/internal/ratebudget"
)

type fillKey struct {
	series Series
	span   Range
}

type fillJob struct {
	key        fillKey
	adapter    Adapter
	done       chan struct{}
	result     fillResult
	missing    []time.Time
	retryAfter time.Time
	continuing bool
	noProgress int
}

func (s *Service) startFill(adapter Adapter, series Series, span Range, missing []time.Time, waitBound time.Time) *fillJob {
	if s.onFillStart != nil {
		s.onFillStart()
	}
	s.fillMu.Lock()
	defer s.fillMu.Unlock()
	key := fillKey{series: series, span: span}
	if job := s.foreground[key]; job != nil {
		return job
	}
	// A forming slot or a slot already answered by a prior attempt may be
	// inside the original span without being part of the remaining work.
	matches := func(job *fillJob) bool {
		if job == nil || job.key.series != series {
			return false
		}
		for _, slot := range missing {
			if _, ok := slices.BinarySearchFunc(job.missing, slot, time.Time.Compare); !ok {
				return false
			}
		}
		return true
	}
	if matches(s.background) {
		return s.background
	}
	for _, job := range s.queue {
		if matches(job) {
			return job
		}
	}

	job := &fillJob{key: key, adapter: adapter, done: make(chan struct{})}
	if err := s.ctx.Err(); err != nil {
		job.result.fetchErr = err
		close(job.done)
		return job
	}
	// A continuation needs a destination for its bars after the response.
	if series.Interval == Interval1m && s.modeFor(series) != WriteDry {
		job.continuing = !adapter.Schedule.FinalAt(missing[0]).After(s.now())
	}
	s.foreground[key] = job
	s.workers.Add(1)
	go func() {
		defer s.workers.Done()
		result := s.fill(adapter, series, span, missing, waitBound)
		state, _ := fillState(result, span)
		s.fillMu.Lock()
		defer s.fillMu.Unlock()
		delete(s.foreground, key)
		job.result = result
		close(job.done)
		eligible := job.continuing
		job.continuing = false
		if !eligible || result.busy || s.ctx.Err() != nil ||
			(state != FillRateLimited && state != FillTimeout && time.Now().Before(waitBound)) {
			return
		}
		job.missing = remainingMinutes(adapter, missing, result, s.now())
		if len(job.missing) == 0 {
			return
		}
		if delay := continuationDelay(result.fetchErr); delay > 0 {
			job.retryAfter = time.Now().Add(delay)
		}
		s.enqueue(job)
	}()
	return job
}

// enqueue runs under fillMu. The waiting queue excludes the worker's one
// active job. Jobs larger than the whole queue cannot displace other work.
func (s *Service) enqueue(job *fillJob) {
	if len(job.missing) > s.maxQueuedMinutes {
		s.logDropped(job)
		return
	}
	for len(s.queue) >= s.maxQueuedSpans || s.queuedMinutes+len(job.missing) > s.maxQueuedMinutes {
		dropped := s.removeQueued(0)
		dropped.continuing = false
		s.logDropped(dropped)
	}
	job.continuing = true
	s.queue = append(s.queue, job)
	s.queuedMinutes += len(job.missing)
	if !s.draining {
		s.draining = true
		s.workers.Add(1)
		go s.drainFills()
	}
	select {
	case s.queueChanged <- struct{}{}:
	default:
	}
}

func (s *Service) removeQueued(index int) *fillJob {
	job := s.queue[index]
	s.queue = slices.Delete(s.queue, index, index+1)
	s.queuedMinutes -= len(job.missing)
	return job
}

func (s *Service) logDropped(job *fillJob) {
	s.logger.Warn("chart background fill dropped", "series", job.key.series.Key(),
		"span_from", job.key.span.From, "span_until", job.key.span.Until, "minutes", len(job.missing))
}

func (s *Service) drainFills() {
	defer s.workers.Done()
	for {
		s.fillMu.Lock()
		if len(s.queue) == 0 || s.ctx.Err() != nil {
			s.draining = false
			s.fillMu.Unlock()
			return
		}
		var earliest time.Time
		for i, job := range s.queue {
			if !job.retryAfter.After(time.Now()) {
				s.background = s.removeQueued(i)
				break
			}
			if earliest.IsZero() || job.retryAfter.Before(earliest) {
				earliest = job.retryAfter
			}
		}
		job := s.background
		s.fillMu.Unlock()

		if job == nil {
			timer := time.NewTimer(time.Until(earliest))
			select {
			case <-s.ctx.Done():
			case <-s.queueChanged:
			case <-timer.C:
			}
			timer.Stop()
			continue
		}

		attempt := s.continueFill(job)
		s.fillMu.Lock()
		s.background = nil
		job.continuing = false
		if len(attempt.remaining) > 0 && s.ctx.Err() == nil {
			if len(attempt.remaining) < len(job.missing) {
				job.noProgress = 0
			} else if !attempt.deferred {
				job.noProgress++
			}
			job.missing = attempt.remaining
			if job.noProgress < 8 {
				job.retryAfter = time.Now().Add(attempt.delay)
				s.enqueue(job)
			} else {
				s.logDropped(job)
			}
		}
		s.fillMu.Unlock()
	}
}

type fillAttempt struct {
	remaining []time.Time
	delay     time.Duration
	// Deferred attempts blocked on local capacity rather than upstream progress.
	deferred bool
}

func (s *Service) continueFill(job *fillJob) fillAttempt {
	missing := job.missing
	// Fetch one contiguous run of unresolved minutes.
	sched := job.adapter.Schedule
	n := 1
	for n < len(missing) && sched.Next(missing[n-1]).Equal(missing[n]) {
		n++
	}
	span := Range{From: missing[0], Until: sched.Next(missing[n-1])}
	result := s.fill(job.adapter, job.key.series, span, missing[:n], time.Time{})
	remaining := remainingMinutes(job.adapter, missing[:n], result, s.now())
	delay := continuationDelay(result.fetchErr)
	if result.busy || errors.Is(result.writeErr, context.DeadlineExceeded) {
		delay = max(delay, time.Second)
	} else if (result.fetchErr != nil && delay == 0) || result.writeErr != nil {
		return fillAttempt{}
	}
	if len(remaining) == n && delay == 0 {
		delay = time.Second
	}
	remaining = append(remaining, missing[n:]...)
	var refusal *ratebudget.Refusal
	deferred := result.busy || errors.As(result.fetchErr, &refusal) && refusal.RetryAfter > 0
	return fillAttempt{remaining: remaining, delay: delay, deferred: deferred}
}

func continuationDelay(err error) time.Duration {
	var refusal *ratebudget.Refusal
	var upstream RateLimitError
	switch {
	case errors.As(err, &refusal):
		return max(10*time.Millisecond, refusal.RetryAfter)
	case errors.As(err, &upstream) && upstream.RateLimited(), errors.Is(err, context.DeadlineExceeded):
		return time.Second
	default:
		return 0
	}
}

func remainingMinutes(adapter Adapter, missing []time.Time, result fillResult, now time.Time) []time.Time {
	bars := indexBars(result.fetched.Bars)
	var remaining []time.Time
	for _, slot := range missing {
		finalAt := adapter.Schedule.FinalAt(slot)
		if finalAt.After(now) {
			continue
		}
		_, fetched := bars[slot.UnixNano()]
		if !finalAt.After(result.fetched.AsOf) &&
			((fetched && result.writeErr == nil) || (!fetched && inRanges(result.fetched.Covered, slot))) {
			continue
		}
		remaining = append(remaining, slot)
	}
	if len(remaining) == 0 {
		return nil
	}
	// An unserved slot is left out only when continuing would repeat the read
	// that failed; a narrower one may be served.
	ask := Range{From: remaining[0], Until: adapter.Schedule.Next(remaining[len(remaining)-1])}
	return slices.DeleteFunc(remaining, func(slot time.Time) bool {
		_, fetched := bars[slot.UnixNano()]
		failed, unserved := rangeOf(result.fetched.Unserved, slot)
		return !fetched && unserved && !adapter.Schedule.FinalAt(slot).After(result.fetched.AsOf) && repeats(ask, failed)
	})
}
