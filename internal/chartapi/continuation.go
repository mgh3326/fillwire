package chartapi

import (
	"context"
	"errors"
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
	// Successful writes may move the edges of a later request's missing span.
	matches := func(job *fillJob) bool {
		return job != nil && job.key.series == series && job.key.span.Contains(span.From) &&
			!span.Until.After(job.key.span.Until)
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
		dropped := s.popQueued()
		dropped.continuing = false
		s.logDropped(dropped)
	}
	job.continuing = true
	s.queue = append(s.queue, job)
	s.queuedMinutes += len(job.missing)
	if s.background == nil {
		s.background = s.popQueued()
		s.workers.Add(1)
		go s.drainFills(s.background)
	}
}

func (s *Service) popQueued() *fillJob {
	job := s.queue[0]
	s.queue[0] = nil
	s.queue = s.queue[1:]
	s.queuedMinutes -= len(job.missing)
	return job
}

func (s *Service) logDropped(job *fillJob) {
	s.logger.Warn("chart background fill dropped", "series", job.key.series.Key(),
		"span_from", job.key.span.From, "span_until", job.key.span.Until, "minutes", len(job.missing))
}

func (s *Service) drainFills(job *fillJob) {
	defer s.workers.Done()
	for job != nil {
		s.continueFill(job)
		s.fillMu.Lock()
		job.continuing = false
		s.background = nil
		if len(s.queue) > 0 {
			s.background = s.popQueued()
		}
		job = s.background
		s.fillMu.Unlock()
	}
}

func (s *Service) continueFill(job *fillJob) {
	missing := job.missing
	retryAfter := job.retryAfter
	for len(missing) > 0 && s.ctx.Err() == nil {
		if delay := time.Until(retryAfter); delay > 0 {
			timer := time.NewTimer(delay)
			select {
			case <-s.ctx.Done():
				timer.Stop()
				return
			case <-timer.C:
			}
		}
		// Fetch one contiguous run of unresolved minutes. This avoids
		// rereading completed pages when there are holes inside the span.
		sched := job.adapter.Schedule
		n := 1
		for n < len(missing) && sched.Next(missing[n-1]).Equal(missing[n]) {
			n++
		}
		span := Range{From: missing[0], Until: sched.Next(missing[n-1])}
		result := s.fill(job.adapter, job.key.series, span, missing[:n], time.Time{})
		remaining := remainingMinutes(job.adapter, missing[:n], result, s.now())
		delay := continuationDelay(result.fetchErr)
		if (result.fetchErr != nil && delay == 0) || result.writeErr != nil {
			return
		}
		if len(remaining) == n && delay == 0 {
			delay = time.Second
		}
		retryAfter = time.Now().Add(delay)
		missing = append(remaining, missing[n:]...)
	}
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
	return remaining
}
