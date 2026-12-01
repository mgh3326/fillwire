package krdiscovery

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"sync"
	"time"

	"github.com/mgh3326/fillwire/internal/ctxwait"
	"github.com/mgh3326/fillwire/internal/marketminute"
	"github.com/mgh3326/fillwire/internal/ratebudget"
)

// Fetcher reads one page of a ranking surface; next asks for the
// continuation page. RankClient is the production one.
type Fetcher interface {
	Fetch(ctx context.Context, s Surface, next bool) RankResult
}

// maxPages bounds the continuation pages read for one surface.
const maxPages = 10

// maxPending bounds the events kept for a record writer that keeps failing.
const maxPending = 10000

type RunnerConfig struct {
	Fetcher Fetcher
	// Limiter and Key are the process's shared KIS budget; Key.Endpoint is
	// RankEndpoint.
	Limiter  *ratebudget.Limiter
	Key      ratebudget.Key
	Calendar TradingDay
	// Bands split each venue's ranking; nil means DefaultBands.
	Bands []Band
	Rule  Config
	// Records receives one JSON line per event and per pass; nil discards.
	Records io.Writer
	// StatePath, when set, is rewritten after every pass.
	StatePath string
	// PassBudget bounds one pass's waiting for the budget (default 40s), so
	// a pass never runs into the next minute's.
	PassBudget time.Duration
	Now        func() time.Time
	Sleep      func(context.Context, time.Duration) error
}

// SurfaceReport is one ranking read in a pass line.
type SurfaceReport struct {
	Surface string `json:"surface"`
	// Status is ok, empty or error.
	Status  string `json:"status"`
	Error   string `json:"error,omitempty"`
	Rows    int    `json:"rows"`
	Pages   int    `json:"pages,omitempty"`
	Skipped int    `json:"skipped,omitempty"`
	// Saturated means the last row read still crossed the threshold (against
	// the previous close or the open) and KIS offered no further page: more
	// movers may sit past it, and a finer band would reach them.
	Saturated bool `json:"saturated,omitempty"`
}

// PassReport is the pass line written after every pass.
type PassReport struct {
	Kind     string          `json:"kind"`
	At       time.Time       `json:"at"`
	Window   string          `json:"window"`
	Surfaces []SurfaceReport `json:"surfaces,omitempty"`
	Movers   int             `json:"movers"`
	Events   int             `json:"events"`
	Promoted int             `json:"promoted"`
	Complete bool            `json:"complete"`
	// Pending counts records not yet written (a failing record writer);
	// promotions among them are not published until they are written.
	Pending int `json:"pending_records,omitempty"`
	// DroppedRecords counts records given up after maxPending.
	DroppedRecords int `json:"dropped_records,omitempty"`
}

// Runner runs the discovery loop. Active is safe to call from other
// goroutines while Run is running.
type Runner struct {
	cfg      RunnerConfig
	promoter *Promoter

	mu     sync.Mutex
	active []Promoted

	// pending are events whose record line is not written yet, oldest
	// first; unrecorded are symbols whose promote event is among them.
	pending    []Event
	unrecorded map[string]bool
}

// NewRunner validates the wiring.
func NewRunner(cfg RunnerConfig) (*Runner, error) {
	if cfg.Fetcher == nil || cfg.Limiter == nil {
		return nil, errors.New("krdiscovery: fetcher and limiter are required")
	}
	if cfg.Bands == nil {
		cfg.Bands = DefaultBands
	}
	if cfg.PassBudget <= 0 {
		cfg.PassBudget = 40 * time.Second
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	if cfg.Sleep == nil {
		cfg.Sleep = ctxwait.Sleep
	}
	return &Runner{cfg: cfg, promoter: NewPromoter(cfg.Rule), unrecorded: map[string]bool{}}, nil
}

// Active returns the promoted set of the last pass, strongest first.
func (r *Runner) Active() []Promoted {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]Promoted(nil), r.active...)
}

// Run passes once at every minute boundary (plus two seconds, so the
// ranking reflects the minute that just closed) until ctx ends. A pass
// failure is reported through report and does not stop the loop. The next
// pass is scheduled from this pass's start, so a slow pass never shifts the
// cadence; PassBudget keeps a pass inside its minute.
func (r *Runner) Run(ctx context.Context, report func(PassReport, error)) error {
	for {
		start := r.cfg.Now()
		pass, err := r.Pass(ctx)
		if ctx.Err() != nil {
			return nil
		}
		if report != nil {
			report(pass, err)
		}
		now := r.cfg.Now()
		next := nextPass(start, now)
		if err := r.cfg.Sleep(ctx, next.Sub(now)); err != nil {
			return nil
		}
	}
}

// nextPass is the first minute boundary (+2s) after start that is not yet
// past at now.
func nextPass(start, now time.Time) time.Time {
	next := start.Truncate(time.Minute).Add(time.Minute + 2*time.Second)
	for !next.After(now) {
		next = next.Add(time.Minute)
	}
	return next
}

// Pass reads every surface of the current window, applies the promotion
// rule, writes the records and the state file, and returns the pass line.
// The error reports a record or state write failure; read failures are in
// the report.
func (r *Runner) Pass(ctx context.Context) (PassReport, error) {
	start := r.cfg.Now()
	window := WindowAt(start, r.cfg.Calendar)
	report := PassReport{Kind: "pass", At: start.UTC(), Window: window.Label, Complete: true}
	deadline := start.Add(r.cfg.PassBudget)
	// Every request of the pass, token lookup and HTTP included, ends by
	// the pass budget.
	passCtx, cancel := context.WithTimeout(ctx, r.cfg.PassBudget)
	defer cancel()
	threshold := r.promoter.Config().Threshold
	var movers []Mover
	distinct := map[string]bool{}
	failed := map[Venue]bool{}
	for _, surface := range Surfaces(window, r.cfg.Bands) {
		line, parsed := r.readSurface(passCtx, surface, deadline, threshold)
		if ctx.Err() != nil {
			return report, ctx.Err()
		}
		if line.Status == "error" {
			report.Complete = false
			failed[surface.Venue] = true
		}
		for _, m := range parsed {
			distinct[m.Symbol] = true
		}
		movers = append(movers, parsed...)
		report.Surfaces = append(report.Surfaces, line)
	}
	report.Movers = len(distinct)
	events := r.promoter.Observe(start, window, movers, failed)
	report.Events = len(events)

	writeErr := r.record(events, &report)
	active := r.publishable()
	r.mu.Lock()
	r.active = active
	r.mu.Unlock()
	report.Promoted = len(active)
	if r.cfg.Records != nil {
		if err := json.NewEncoder(r.cfg.Records).Encode(report); err != nil && writeErr == nil {
			writeErr = err
		}
	}
	if r.cfg.StatePath != "" {
		state := State{GeneratedAt: r.cfg.Now().UTC(), Day: sessionDay(start), Window: window.Label, Threshold: threshold, Promoted: active}
		if err := WriteState(r.cfg.StatePath, state); err != nil && writeErr == nil {
			writeErr = err
		}
	}
	return report, writeErr
}

// readSurface reads a surface and its continuation pages. Rows of the pages
// read are kept even when a later page fails; the surface is then an error,
// which holds quiet demotions on its venue.
func (r *Runner) readSurface(ctx context.Context, surface Surface, deadline time.Time, threshold float64) (SurfaceReport, []Mover) {
	line := SurfaceReport{Surface: surface.String(), Status: "ok"}
	var rows []map[string]any
	for page := 0; ; page++ {
		if page == maxPages {
			line.Status, line.Error = "error", "page_limit"
			break
		}
		result := r.read(ctx, surface, page > 0, deadline)
		if result.Err != nil {
			line.Status, line.Error = "error", errorClass(result.Err)
			break
		}
		line.Pages++
		rows = append(rows, result.Rows...)
		if !result.More {
			break
		}
	}
	parsed, skipped := ParseRows(surface, rows)
	line.Rows, line.Skipped = len(rows), skipped
	if line.Status == "ok" && len(rows) == 0 {
		line.Status = "empty"
	}
	if n := len(parsed); n > 0 && line.Status == "ok" {
		last := parsed[n-1]
		crosses := func(change float64) bool {
			return (surface.Direction == Up && change >= threshold) || (surface.Direction == Down && change <= -threshold)
		}
		line.Saturated = crosses(last.ChangePrev) || (last.HasOpen && crosses(last.ChangeOpen))
	}
	return line, parsed
}

// record appends the pending events, then this pass's, in order. On the
// first failed write the rest stay pending for the next pass, so every
// promotion and demotion is recorded with its own time and reason once the
// writer recovers.
func (r *Runner) record(events []Event, report *PassReport) error {
	if r.cfg.Records == nil {
		return nil
	}
	for _, event := range events {
		if event.Kind == KindPromote {
			r.unrecorded[event.Symbol] = true
		}
	}
	r.pending = append(r.pending, events...)
	encoder := json.NewEncoder(r.cfg.Records)
	var err error
	written := 0
	for _, event := range r.pending {
		if err = encoder.Encode(event); err != nil {
			break
		}
		if event.Kind == KindPromote {
			delete(r.unrecorded, event.Symbol)
		}
		written++
	}
	r.pending = r.pending[written:]
	if over := len(r.pending) - maxPending; over > 0 {
		for _, dropped := range r.pending[:over] {
			if dropped.Kind == KindPromote {
				delete(r.unrecorded, dropped.Symbol)
			}
		}
		r.pending = r.pending[over:]
		report.DroppedRecords = over
	}
	report.Pending = len(r.pending)
	return err
}

// publishable is the promoted set without promotions whose record is not
// written yet.
func (r *Runner) publishable() []Promoted {
	active := r.promoter.Active()
	out := active[:0]
	for _, p := range active {
		if !r.unrecorded[p.Symbol] {
			out = append(out, p)
		}
	}
	return out
}

// read takes a budget slot, waiting out refusals until deadline, then reads.
func (r *Runner) read(ctx context.Context, surface Surface, next bool, deadline time.Time) RankResult {
	for {
		if !r.cfg.Now().Before(deadline) {
			return RankResult{Err: errBudget}
		}
		err := r.cfg.Limiter.Acquire(r.cfg.Key)
		if err == nil {
			break
		}
		code := ratebudget.CodeOf(err)
		if code == "" {
			return RankResult{Err: err}
		}
		wait := time.Second
		var refusal *ratebudget.Refusal
		if errors.As(err, &refusal) && refusal.RetryAfter > 0 {
			wait = refusal.RetryAfter
		}
		if r.cfg.Now().Add(wait).After(deadline) {
			return RankResult{Err: errBudget}
		}
		if err := r.cfg.Sleep(ctx, wait); err != nil {
			return RankResult{Err: err}
		}
	}
	result := r.cfg.Fetcher.Fetch(ctx, surface, next)
	if result.Err != nil && localFailure(result.Err) {
		// A missing token is this process's failure, not KIS's: it must not
		// open the endpoint circuit.
		return result
	}
	outcome := ratebudget.Outcome{StatusCode: result.StatusCode, Err: result.Err, RetryAfter: result.RetryAfter, RateLimited: result.RateLimited}
	if result.StatusCode == 200 && errors.Is(result.Err, marketminute.ErrResponseRefused) {
		// KIS answered and refused this query (an rt_cd other than a rate
		// limit): the endpoint is healthy. Counting it as a failure would
		// close the shared ranking bucket, so a venue KIS refuses every
		// minute (NX is unverified) would delay the other venue's reads.
		outcome.Err = nil
	}
	r.cfg.Limiter.Observe(r.cfg.Key, outcome)
	return result
}

var errBudget = errors.New("krdiscovery: rate budget exhausted for this pass")

func localFailure(err error) bool {
	return errors.Is(err, marketminute.ErrTokenUnavailable) || errors.Is(err, marketminute.ErrCredentialHost) ||
		errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)
}

func errorClass(err error) string {
	if errors.Is(err, errBudget) || errors.Is(err, context.DeadlineExceeded) {
		return "budget"
	}
	if code := ratebudget.CodeOf(err); code != "" {
		return string(code)
	}
	return marketminute.ErrorClass(err)
}
