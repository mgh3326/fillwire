package eventscheduler

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"sync"
	"time"
)

// Source is one polled collector. Poll receives the cursor stored by the
// previous successful or failed cycle (a JSON object, "{}" initially) and
// returns the next cursor plus a small JSON-serializable summary. Returning an
// error records a failed cycle; any non-nil next cursor is still persisted with
// the failure so provider-level progress is not lost.
type Source interface {
	Poll(ctx context.Context, previous json.RawMessage) (next json.RawMessage, summary any, err error)
}

// cycleLeaser is implemented by sources that fence writes across processes
// and by their scheduler store. A nil release without error means contention.
type cycleLeaser interface {
	AcquireCycle(context.Context, string) (context.Context, func(), error)
}

// Spec binds one source to its poll interval.
type Spec struct {
	Name     string
	Interval time.Duration
	Source   Source
	// OrderedDailyCheckpoint bounds checkpoint retries and rejects superseded writes.
	OrderedDailyCheckpoint bool
}

// Skip is implemented by a Poll summary that reports a scheduled skip: the
// source did not run because it is outside its window, it is a non-trading
// day, or it already ran. A skipped cycle updates last_attempt_at and
// last_summary only. It writes no checkpoint and keeps the cursor,
// last_success_at, last_error and consecutive_failures of the last real cycle.
type Skip interface {
	SkipReason() string
}

// adaptiveIntervalSource may adjust the delay after each completed poll.
// Session based collectors use it to match different pre/post and regular
// market cadences while keeping one checkpoint loop.
type adaptiveIntervalSource interface{ IntervalAfterPoll() time.Duration }

// Checkpoint is the fillwire_scheduler.checkpoints row for one source.
type Checkpoint struct {
	Source              string
	Cursor              json.RawMessage
	LastAttemptAt       *time.Time
	LastSuccessAt       *time.Time
	LastError           string
	ConsecutiveFailures int
}

// Store persists checkpoints. SaveFailure keeps the supplied cursor; a nil or
// empty cursor preserves the existing row's cursor.
type Store interface {
	Load(ctx context.Context, source string) (Checkpoint, error)
	SaveSuccess(ctx context.Context, source string, cursor json.RawMessage, attemptAt time.Time) error
	SaveFailure(ctx context.Context, source string, cursor json.RawMessage, attemptAt time.Time, code string) error
	// SaveDaily reports whether the attempt fields were written. An older
	// success can still advance LastSuccessAt when written is false.
	SaveDaily(ctx context.Context, source string, cursor json.RawMessage, attemptAt time.Time, code string) (written bool, err error)
}

// errorCoder is the closed failure code a source error exposes for the
// checkpoint and health endpoint.
type errorCoder interface {
	Code() string
}

func errorCode(err error) string {
	if err == nil {
		return ""
	}
	var coded errorCoder
	if errors.As(err, &coded) {
		if c := coded.Code(); c != "" {
			return c
		}
	}
	return "error"
}

// SourceStatus is one source's health snapshot.
type SourceStatus struct {
	DisabledReason      string          `json:"disabled_reason,omitempty"`
	Enabled             bool            `json:"enabled"`
	State               string          `json:"state"`
	LastAttemptAt       *time.Time      `json:"last_attempt_at,omitempty"`
	LastSuccessAt       *time.Time      `json:"last_success_at,omitempty"`
	LastError           string          `json:"last_error,omitempty"`
	ConsecutiveFailures int             `json:"consecutive_failures"`
	Cursor              json.RawMessage `json:"cursor"`
	LastSummary         any             `json:"last_summary,omitempty"`
}

// Scheduler runs enabled sources and keeps their health state.
type Scheduler struct {
	store  Store
	logger *slog.Logger
	clock  func() time.Time

	mu       sync.Mutex
	statuses map[string]*SourceStatus
	order    []string
}

// NewScheduler builds a scheduler. clock nil uses time.Now; logger nil discards.
func NewScheduler(store Store, logger *slog.Logger, clock func() time.Time) *Scheduler {
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}
	if clock == nil {
		clock = time.Now
	}
	return &Scheduler{store: store, logger: logger, clock: clock, statuses: map[string]*SourceStatus{}}
}

// SetDisabled registers a source name whose health entry is always disabled.
func (s *Scheduler) SetDisabled(name string) {
	s.SetDisabledWithReason(name, "")
}

// SetDisabledWithReason includes the reason in the disabled health entry.
func (s *Scheduler) SetDisabledWithReason(name, reason string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.statuses[name]; !ok {
		s.order = append(s.order, name)
	}
	s.statuses[name] = &SourceStatus{Enabled: false, State: "disabled", DisabledReason: reason, Cursor: json.RawMessage(`{}`)}
}

// Run starts one goroutine per spec and blocks until every loop stops (ctx is
// canceled or a loop returns). A source cycle error does not stop the loop.
func (s *Scheduler) Run(ctx context.Context, specs []Spec) {
	var wg sync.WaitGroup
	for _, spec := range specs {
		s.register(spec.Name)
		wg.Add(1)
		go func(spec Spec) {
			defer wg.Done()
			s.loop(ctx, spec)
		}(spec)
	}
	wg.Wait()
}

func (s *Scheduler) register(name string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.statuses[name]; !ok {
		s.order = append(s.order, name)
	}
	s.statuses[name] = &SourceStatus{Enabled: true, State: "starting", Cursor: json.RawMessage(`{}`)}
}

func (s *Scheduler) loop(ctx context.Context, spec Spec) {
	defer func() {
		if r := recover(); r != nil {
			s.logger.Error("source loop panicked", "source", spec.Name, "panic", fmt.Sprint(r))
		}
		s.mu.Lock()
		if st := s.statuses[spec.Name]; st != nil {
			st.State = "stopped"
		}
		s.mu.Unlock()
	}()
	s.mu.Lock()
	if st := s.statuses[spec.Name]; st != nil {
		st.State = "running"
	}
	s.mu.Unlock()

	if schedule, ok := spec.Source.(dailyScheduledSource); ok {
		s.runDaily(ctx, spec, schedule, waitDaily)
		return
	}
	timer := time.NewTimer(0)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
		}
		s.cycle(ctx, spec)
		if ctx.Err() != nil {
			return
		}
		interval := spec.Interval
		if adaptive, ok := spec.Source.(adaptiveIntervalSource); ok && adaptive.IntervalAfterPoll() > 0 {
			interval = adaptive.IntervalAfterPoll()
		}
		timer.Reset(interval)
	}
}

func (s *Scheduler) cycle(ctx context.Context, spec Spec) {
	s.runCycle(ctx, spec, nil)
}

func (s *Scheduler) runCycle(serviceCtx context.Context, spec Spec, daily *dailyState) {
	ctx := serviceCtx
	attemptAt := s.clock().UTC()
	if source, exclusive := spec.Source.(cycleLeaser); exclusive {
		store, ok := s.store.(cycleLeaser)
		if !ok {
			s.recordFailure(spec.Name, attemptAt, nil, "checkpoint_lease", nil)
			return
		}
		// Acquire in the same order on every worker. A checkpoint connection
		// loss alone must not let a replacement race a live writer.
		for _, lease := range []cycleLeaser{store, source} {
			leasedCtx, release, err := lease.AcquireCycle(ctx, spec.Name)
			if err != nil {
				s.recordFailure(spec.Name, attemptAt, nil, "checkpoint_lease", nil)
				s.logger.Error("collection lease failed", "source", spec.Name, "code", "checkpoint_lease")
				return
			}
			if release == nil {
				return
			}
			defer release()
			ctx = leasedCtx
		}
		serviceCtx = ctx
	}
	if daily != nil {
		slotCtx, cancel := s.slotContext(ctx, spec, daily.Slot)
		defer cancel()
		ctx = slotCtx
	}
	loadCtx, cancel := spec.checkpointContext(ctx)
	cp, err := s.store.Load(loadCtx, spec.Name)
	cancel()
	if err != nil {
		s.recordFailure(spec.Name, attemptAt, nil, "checkpoint_load", nil)
		s.logger.Error("checkpoint load failed", "source", spec.Name, "code", "checkpoint_load")
		if daily != nil {
			daily.checkpointRetryAt = s.clock().Add(spec.checkpointRetryDelay())
		}
		return
	}
	previous := cp.Cursor
	if daily != nil {
		var saved dailyState
		if json.Unmarshal(previous, &saved) == nil && saved.Slot.Equal(daily.Slot) {
			if saved.Completed {
				daily.Completed = true
				s.restoreDailyHealth(spec, cp)
				return
			}
			previous = saved.SourceCursor
		} else if len(daily.SourceCursor) > 0 {
			previous = daily.SourceCursor
		} else if len(previous) > 0 {
			previous = json.RawMessage(`{}`)
		}
		attemptAt = s.clock().UTC()
		if attemptAt.Before(daily.Slot) {
			return
		}
		if spec.OrderedDailyCheckpoint {
			if ctx.Err() != nil {
				return
			}
			if saved.Slot.After(daily.Slot) ||
				(cp.LastSuccessAt != nil && !cp.LastSuccessAt.Before(daily.Slot)) {
				daily.Completed = true
				s.restoreDailyHealth(spec, cp)
				return
			}
			if saved.Slot.Equal(daily.Slot) && saved.Attempts > daily.Attempts {
				*daily = saved
				s.restoreDailyHealth(spec, cp)
				return
			}
		}
		daily.Attempts++
		daily.checkpointRetryAt = time.Time{}
		ctx = WithScheduledSlot(ctx, daily.Slot)
	}
	if len(previous) == 0 {
		previous = json.RawMessage(`{}`)
	}
	next, summary, pollErr := spec.Source.Poll(ctx, previous)
	if pollErr != nil && serviceCtx.Err() != nil {
		return
	}
	slotExpired := errors.Is(ctx.Err(), context.DeadlineExceeded)
	var retry interface{ RetryCheckpoint() }
	if daily != nil && spec.OrderedDailyCheckpoint && !slotExpired && errors.As(pollErr, &retry) {
		daily.Attempts--
		daily.checkpointRetryAt = s.clock().Add(checkpointRetryDelay)
		code := errorCode(pollErr)
		s.recordFailure(spec.Name, attemptAt, nil, code, nil)
		s.logger.Warn("source checkpoint operation failed", "source", spec.Name, "code", code)
		return
	}
	if daily == nil && pollErr == nil {
		if skip, ok := summary.(Skip); ok {
			s.recordSkip(spec.Name, attemptAt, summary, skip.SkipReason())
			return
		}
	}
	cursor := next
	if len(cursor) == 0 {
		cursor = previous
	}
	if daily != nil {
		daily.SourceCursor = cursor
		daily.LastAttempt = s.clock().UTC()
		// Record completion in the persisted encoding only. The in-memory
		// slot remains pending until SaveSuccess acknowledges that encoding.
		record := *daily
		record.Completed = pollErr == nil
		encoded, err := json.Marshal(record)
		if err != nil {
			s.recordFailure(spec.Name, attemptAt, nil, "checkpoint_encode", summary)
			return
		}
		cursor = encoded
	}
	checkpointCtx := ctx
	if daily != nil && spec.OrderedDailyCheckpoint {
		// A finished poll gets a fresh checkpoint timeout even if its slot expires.
		checkpointCtx = serviceCtx
	}
	if pollErr != nil {
		code := errorCode(pollErr)
		var saveErr error
		if daily != nil && spec.OrderedDailyCheckpoint {
			var written bool
			writeCtx, cancel := spec.checkpointContext(checkpointCtx)
			written, saveErr = s.store.SaveDaily(writeCtx, spec.Name, cursor, attemptAt, code)
			cancel()
			if saveErr == nil && !written {
				s.restoreSupersedingDaily(checkpointCtx, spec, daily)
				return
			}
		} else {
			saveErr = s.store.SaveFailure(ctx, spec.Name, cursor, attemptAt, code)
		}
		if saveErr != nil {
			s.logger.Error("checkpoint save failed", "source", spec.Name, "code", "checkpoint_save")
			code = "checkpoint_save"
		}
		s.recordFailure(spec.Name, attemptAt, cursor, code, summary)
		s.logger.Warn("source cycle failed", "source", spec.Name, "code", code, "summary", summary)
		return
	}
	poll := successfulPoll{attemptAt: attemptAt, cursor: cursor, summary: summary}
	saved := s.saveSuccessfulPoll(checkpointCtx, spec, daily, poll)
	if daily != nil {
		daily.Completed = saved
		if !saved {
			daily.pending = &poll
			daily.checkpointRetryAt = s.clock().Add(spec.checkpointRetryDelay())
		}
	}
}

func (s *Scheduler) saveSuccessfulPoll(ctx context.Context, spec Spec, daily *dailyState, poll successfulPoll) bool {
	name := spec.Name
	var err error
	if daily != nil && spec.OrderedDailyCheckpoint {
		var written bool
		writeCtx, cancel := spec.checkpointContext(ctx)
		written, err = s.store.SaveDaily(writeCtx, name, poll.cursor, poll.attemptAt, "")
		cancel()
		if err == nil && !written {
			s.restoreSupersedingDaily(ctx, spec, daily)
			return true
		}
	} else {
		err = s.store.SaveSuccess(ctx, name, poll.cursor, poll.attemptAt)
	}
	if err != nil {
		s.recordFailure(name, poll.attemptAt, poll.cursor, "checkpoint_save", poll.summary)
		s.logger.Error("checkpoint save failed", "source", name, "code", "checkpoint_save", "summary", poll.summary)
		return false
	}
	s.mu.Lock()
	if st := s.statuses[name]; st != nil {
		st.LastAttemptAt = new(poll.attemptAt)
		st.LastSuccessAt = new(poll.attemptAt)
		st.LastError = ""
		st.ConsecutiveFailures = 0
		st.Cursor = append(json.RawMessage(nil), poll.cursor...)
		st.LastSummary = poll.summary
	}
	s.mu.Unlock()
	s.logger.Info("source cycle", "source", name, "summary", poll.summary)
	return true
}

func (s *Scheduler) recordFailure(name string, attemptAt time.Time, cursor json.RawMessage, code string, summary any) {
	s.mu.Lock()
	defer s.mu.Unlock()
	st := s.statuses[name]
	if st == nil {
		return
	}
	st.LastAttemptAt = new(attemptAt)
	st.LastError = code
	st.ConsecutiveFailures++
	if len(cursor) > 0 {
		st.Cursor = append(json.RawMessage(nil), cursor...)
	}
	if summary != nil {
		st.LastSummary = summary
	}
}

func (s *Scheduler) recordSkip(name string, attemptAt time.Time, summary any, reason string) {
	s.mu.Lock()
	if st := s.statuses[name]; st != nil {
		st.LastAttemptAt = new(attemptAt)
		st.LastSummary = summary
	}
	s.mu.Unlock()
	s.logger.Info("source cycle skipped", "source", name, "reason", reason, "summary", summary)
}

// Health writes the JSON health document. It is 503 when an enabled source
// loop is not running; disabled sources are reported and do not affect status.
func (s *Scheduler) Health(w http.ResponseWriter, _ *http.Request) {
	s.mu.Lock()
	statuses := make(map[string]SourceStatus, len(s.statuses))
	code := http.StatusOK
	for name, st := range s.statuses {
		cp := *st
		if len(cp.Cursor) > 0 {
			cp.Cursor = append(json.RawMessage(nil), cp.Cursor...)
		}
		statuses[name] = cp
		if cp.Enabled && cp.State != "running" {
			code = http.StatusServiceUnavailable
		}
	}
	s.mu.Unlock()
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(struct {
		Sources map[string]SourceStatus `json:"sources"`
	}{Sources: statuses})
}

// ServeHealth listens on addr and serves GET /healthz until ctx is canceled.
func (s *Scheduler) ServeHealth(ctx context.Context, addr string) error {
	listener, err := net.Listen("tcp", addr)
	if err != nil {
		return errors.New("event-scheduler: health listen failed")
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", s.Health)
	server := &http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second, IdleTimeout: 30 * time.Second}
	done := make(chan error, 1)
	go func() { done <- server.Serve(listener) }()
	select {
	case <-ctx.Done():
		_ = server.Close()
		err = <-done
	case err = <-done:
		_ = server.Close()
	}
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return errors.New("event-scheduler: health server failed")
}
