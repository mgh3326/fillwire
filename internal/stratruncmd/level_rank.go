package stratruncmd

import (
	"context"
	"fmt"
	"io"
	"slices"
	"time"
)

// levelRanker is the one place an entry is released. Plans that triggered
// together are filtered by the plan's own checks (already applied in step),
// the per-plan and account notional limits, and only then ranked by score.
type levelRanker struct {
	limit     int64 // account notional limit in won; 0 means no limit
	executors []*levelExecutor
}

func (r *levelRanker) admit(ctx context.Context, now time.Time) error {
	var committed int64
	var candidates []*levelExecutor
	for _, e := range r.executors {
		s := e.state
		if s.Entry.Seq > 0 && !s.Done {
			committed += s.Plan.notional()
		}
		if e.wants && s.Entry.Seq == 0 && s.Pending == nil && !s.Done && !s.Superseded &&
			(r.limit == 0 || s.Plan.notional() <= r.limit) {
			candidates = append(candidates, e)
		}
	}
	slices.SortFunc(candidates, func(a, b *levelExecutor) int {
		switch {
		case rankBefore(a.state.Plan, b.state.Plan):
			return -1
		case rankBefore(b.state.Plan, a.state.Plan):
			return 1
		}
		return 0
	})
	for _, e := range candidates {
		n := e.state.Plan.notional()
		if r.limit > 0 && committed+n > r.limit {
			continue
		}
		committed += n
		if err := e.submitEntry(ctx, now); err != nil {
			return err
		}
	}
	for _, e := range r.executors {
		e.wants = false
	}
	return nil
}

// levelRefresher re-reads the plan batch so a newer version, or a plan the
// batch no longer carries, supersedes the version being watched. A version not
// reconfirmed within three intervals stops being allowed to trigger.
type levelRefresher struct {
	opts      options
	executors []*levelExecutor
	warn      io.Writer
	next      time.Time
	inflight  bool
	results   chan levelRefreshResult
}

type levelRefreshResult struct {
	plans []levelPlan
	err   error
}

func newLevelRefresher(opts options, executors []*levelExecutor, warn io.Writer) *levelRefresher {
	return &levelRefresher{opts: opts, executors: executors, warn: warn, results: make(chan levelRefreshResult, 1)}
}

func (r *levelRefresher) poll(ctx context.Context, now time.Time) {
	if r.opts.plansRefresh <= 0 {
		return
	}
	select {
	case res := <-r.results:
		r.inflight = false
		if res.err != nil {
			fmt.Fprintf(r.warn, "stratrun: level plan refresh failed: %v\n", res.err)
		} else {
			r.apply(res.plans, now)
		}
	default:
	}
	if r.inflight || now.Before(r.next) {
		return
	}
	r.inflight, r.next = true, now.Add(r.opts.plansRefresh)
	go func() {
		fetchCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
		plans, _, err := loadLevelPlans(fetchCtx, r.opts)
		r.results <- levelRefreshResult{plans, err}
	}()
}

func (r *levelRefresher) apply(plans []levelPlan, now time.Time) {
	served := map[string]levelPlan{}
	for _, p := range plans {
		served[p.Symbol] = p
	}
	for _, e := range r.executors {
		cur := e.state.Plan
		sp, ok := served[cur.Symbol]
		switch {
		case e.state.Done || e.state.Superseded:
		case !ok || sp.Version > cur.Version:
			e.state.Superseded = true
			if err := e.save(e.state); err != nil {
				e.warning("cannot persist superseded plan: " + err.Error())
			}
			e.warning(fmt.Sprintf("plan version %d is superseded; no new entry", cur.Version))
		case sp.Version == cur.Version && sp.ID == cur.ID:
			e.currentUntil = now.Add(3 * r.opts.plansRefresh)
		}
	}
}
