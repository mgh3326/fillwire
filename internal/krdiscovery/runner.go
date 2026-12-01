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

// Fetcher reads one ranking surface. RankClient is the production one.
type Fetcher interface {
	Fetch(ctx context.Context, s Surface) RankResult
}

// RunnerConfig wires one discovery loop.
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
	Skipped int    `json:"skipped,omitempty"`
	// Saturated means the page's last row still crossed the threshold: more
	// movers may sit past the page, and a finer band would reach them.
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
}

// Runner runs the discovery loop. Active is safe to call from other
// goroutines while Run is running.
type Runner struct {
	cfg      RunnerConfig
	promoter *Promoter

	mu     sync.Mutex
	active []Promoted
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
	return &Runner{cfg: cfg, promoter: NewPromoter(cfg.Rule)}, nil
}

// Active returns the promoted set of the last pass, strongest first.
func (r *Runner) Active() []Promoted {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]Promoted(nil), r.active...)
}

// Run passes once at every minute boundary (plus two seconds, so the
// ranking reflects the minute that just closed) until ctx ends. A pass
// failure is reported through report and does not stop the loop.
func (r *Runner) Run(ctx context.Context, report func(PassReport, error)) error {
	for {
		pass, err := r.Pass(ctx)
		if ctx.Err() != nil {
			return nil
		}
		if report != nil {
			report(pass, err)
		}
		now := r.cfg.Now()
		next := now.Truncate(time.Minute).Add(time.Minute + 2*time.Second)
		if err := r.cfg.Sleep(ctx, next.Sub(now)); err != nil {
			return nil
		}
	}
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
	threshold := r.promoter.Config().Threshold
	var movers []Mover
	distinct := map[string]bool{}
	for _, surface := range Surfaces(window, r.cfg.Bands) {
		line := SurfaceReport{Surface: surface.String()}
		result := r.read(ctx, surface, deadline)
		if result.Err != nil {
			line.Status, line.Error = "error", errorClass(result.Err)
			report.Complete = false
			report.Surfaces = append(report.Surfaces, line)
			if ctx.Err() != nil {
				return report, ctx.Err()
			}
			continue
		}
		parsed, skipped := ParseRows(surface, result.Rows)
		line.Rows, line.Skipped = len(result.Rows), skipped
		line.Status = "ok"
		if len(result.Rows) == 0 {
			line.Status = "empty"
		}
		if n := len(parsed); n > 0 {
			last := parsed[n-1].ChangePrev
			line.Saturated = (surface.Direction == Up && last >= threshold) || (surface.Direction == Down && last <= -threshold)
		}
		for _, m := range parsed {
			distinct[m.Symbol] = true
		}
		movers = append(movers, parsed...)
		report.Surfaces = append(report.Surfaces, line)
	}
	report.Movers = len(distinct)
	events := r.promoter.Observe(start, window.Label, movers, report.Complete)
	active := r.promoter.Active()
	r.mu.Lock()
	r.active = active
	r.mu.Unlock()
	report.Events, report.Promoted = len(events), len(active)

	var writeErr error
	if r.cfg.Records != nil {
		encoder := json.NewEncoder(r.cfg.Records)
		for _, event := range events {
			if err := encoder.Encode(event); err != nil && writeErr == nil {
				writeErr = err
			}
		}
		if err := encoder.Encode(report); err != nil && writeErr == nil {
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

// read takes a budget slot, waiting out refusals until deadline, then reads.
func (r *Runner) read(ctx context.Context, surface Surface, deadline time.Time) RankResult {
	for {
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
	result := r.cfg.Fetcher.Fetch(ctx, surface)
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
	if errors.Is(err, errBudget) {
		return "budget"
	}
	if code := ratebudget.CodeOf(err); code != "" {
		return string(code)
	}
	return marketminute.ErrorClass(err)
}
