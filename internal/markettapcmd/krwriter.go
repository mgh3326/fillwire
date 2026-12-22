package markettapcmd

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"time"

	"github.com/mgh3326/fillwire/internal/krcandles"
	"github.com/mgh3326/fillwire/internal/krdiscovery"
	"github.com/mgh3326/fillwire/internal/marketminute"
	"github.com/mgh3326/fillwire/internal/minutepg"
)

// krWriter is the hk 7492 KR minute writer wiring: the poller's ReadSink,
// the optional shadow file, the optional database pool (write mode, and the
// nxt_eligible lookup in any mode) and the auto_trader targets source.
type krWriter struct {
	mode   krcandles.Mode
	sink   *krcandles.PollerSink
	shadow *krcandles.ShadowWriter
	file   *rotatingShadow
	pool   *krcandles.Pool
	// privileges is set in write mode only.
	privileges *minutepg.Monitor

	targetsURL    string
	targetsHeader string
	targetsToken  string
	// static is the -targets file list. Its NTX entries are checked against
	// nxt_eligible before every poll, like the URL list.
	static []marketminute.Target
	// discovered, when set, is the hk 7713 promoted set; prepare appends it
	// after the auto_trader (or file) targets every poll.
	discovered func() []krdiscovery.Promoted
}

// krTargetsReport says where this poll's KR targets came from.
type krTargetsReport struct {
	Symbols int `json:"symbols"`
	Targets int `json:"targets"`
	// NXTSource is payload, database, or unavailable (NTX not read).
	NXTSource string `json:"nxt_source"`
	NXT       int    `json:"nxt_eligible"`
	// Discovered counts promoted symbols (hk 7713) appended after the list;
	// a promoted symbol already on the list is not counted again.
	Discovered        int `json:"discovered,omitempty"`
	DiscoveredTargets int `json:"discovered_targets,omitempty"`
}

// validateKRWriterOptions checks the writer flags without touching the
// network or the file system.
func validateKRWriterOptions(opts *options, mode krcandles.Mode) error {
	if mode == krcandles.ModeShadow && opts.krWriterOut == "" {
		return errors.New("-kr-writer shadow needs -kr-writer-out")
	}
	if mode != krcandles.ModeShadow && opts.krWriterOut != "" {
		return errors.New("-kr-writer-out is only for -kr-writer shadow")
	}
	if mode == krcandles.ModeWrite && opts.krWriterDSNEnv == "" {
		return errors.New("-kr-writer write needs -kr-writer-dsn-env")
	}
	if opts.krWriterDSNEnv != "" && os.Getenv(opts.krWriterDSNEnv) == "" {
		return errors.New("the -kr-writer-dsn-env environment variable is unset")
	}
	if opts.krTargetsURL != "" {
		if err := krcandles.ValidateTargetsURL(opts.krTargetsURL); err != nil {
			return err
		}
		if opts.krTargetsTokenEnv != "" && os.Getenv(opts.krTargetsTokenEnv) == "" {
			return errors.New("the -kr-targets-token-env environment variable is unset")
		}
	}
	return nil
}

// krReport is one poll's "market-tap kr writer" report.
type krReport struct {
	Mode              krcandles.Mode   `json:"mode"`
	Targets           *krTargetsReport `json:"targets,omitempty"`
	Result            krcandles.Result `json:"result"`
	Failures          int              `json:"failed_reads"`
	MissingPrivileges []string         `json:"missing_privileges,omitempty"`
}

// logReport logs the poll's report and one WARN line per refused bar it names.
func (w *krWriter) logReport(logger *slog.Logger, targets *krTargetsReport, missing []string) krReport {
	report := krReport{Mode: w.mode, Targets: targets, Result: w.sink.Result(), Failures: w.sink.Failures(), MissingPrivileges: missing}
	for _, refused := range report.Result.Refusals {
		logger.Warn("분봉 행 거부", "symbol", refused.Symbol, "venue", refused.Venue, "minute", refused.Minute, "class", refused.Class)
	}
	encoded, _ := json.Marshal(report)
	logger.Info("market-tap kr writer", "report", string(encoded))
	return report
}

// onceKRFailures is why a one-shot run must not exit 0: refused bars and
// reads that were not written.
func onceKRFailures(report krReport) []string {
	var reasons []string
	if reason := onceRefusal(report.Result.Refused, krcandles.Table); reason != "" {
		reasons = append(reasons, reason)
	}
	if report.Failures > 0 {
		reasons = append(reasons, fmt.Sprintf("%d KR reads were not written to %s", report.Failures, krcandles.Table))
	}
	return reasons
}

// newKRWriter builds the writer. A wrong database role is a configuration
// error (exit 78); a failed connection is a run failure (exit 1).
func newKRWriter(ctx context.Context, opts *options, mode krcandles.Mode, calendar *marketminute.Calendar, logger *slog.Logger) (*krWriter, int, error) {
	w := &krWriter{mode: mode, targetsURL: opts.krTargetsURL, targetsHeader: opts.krTargetsTokenHeader}
	if opts.krTargetsTokenEnv != "" {
		w.targetsToken = os.Getenv(opts.krTargetsTokenEnv)
	}
	if opts.krWriterDSNEnv != "" {
		pool, err := krcandles.OpenPool(ctx, os.Getenv(opts.krWriterDSNEnv), opts.krWriterRole)
		if err != nil {
			if errors.Is(err, krcandles.ErrRole) {
				return nil, ExitConfiguration, err
			}
			return nil, 1, err
		}
		w.pool = pool
	}
	var writer krcandles.Writer
	switch mode {
	case krcandles.ModeDry:
		writer = krcandles.DryWriter{}
	case krcandles.ModeShadow:
		file, err := openRotatingShadow(opts.krWriterOut, time.Now)
		if err != nil {
			w.close()
			return nil, ExitConfiguration, errors.New("KR writer shadow output is not writable")
		}
		w.file = file
		w.shadow = krcandles.NewShadowWriter(file, nil)
		writer = w.shadow
	case krcandles.ModeWrite:
		pg, err := krcandles.NewPGWriter(w.pool, calendar, nil)
		if err != nil {
			w.close()
			return nil, ExitConfiguration, err
		}
		writer = pg
		w.privileges = &minutepg.Monitor{Logger: logger, Check: w.pool.MissingPrivileges}
		w.privileges.Poll(ctx)
	default:
		return nil, ExitConfiguration, fmt.Errorf("KR writer mode %q", mode)
	}
	w.sink = krcandles.NewPollerSinkWithCalendar(writer, calendar)
	return w, 0, nil
}

// prepare refreshes the targets from auto_trader (when a URL is set),
// appends the discovered movers, and opens this poll's batch.
func (w *krWriter) prepare(ctx context.Context, poller *marketminute.Poller, now time.Time) (*krTargetsReport, error) {
	var report *krTargetsReport
	var plan []marketminute.Target
	var snapshot *marketminute.TargetSnapshot
	var backfill []string
	if w.targetsURL != "" {
		set, err := krcandles.FetchTargets(ctx, nil, w.targetsURL, w.targetsHeader, w.targetsToken)
		if err != nil {
			return nil, err
		}
		fetchedAt := time.Now().UTC()
		snapshot = marketminute.NewTargetSnapshot(set.ComputedAt, set.AgeSeconds, set.Symbols, fetchedAt)
		report = &krTargetsReport{Symbols: len(set.Symbols)}
		backfill = set.Backfill
		nxt := map[string]bool{}
		switch {
		case set.NXTEligible != nil:
			report.NXTSource = "payload"
			listed := make(map[string]bool, len(set.Symbols))
			for _, symbol := range set.Symbols {
				listed[symbol] = true
			}
			for _, symbol := range set.NXTEligible {
				nxt[symbol] = listed[symbol]
			}
		case w.pool != nil:
			found, err := w.pool.NXTEligible(ctx, set.Symbols)
			if err != nil {
				report.NXTSource = "unavailable"
				break
			}
			report.NXTSource = "database"
			nxt = found
		default:
			report.NXTSource = "unavailable"
		}
		for _, eligible := range nxt {
			if eligible {
				report.NXT++
			}
		}
		plan = krcandles.PlanTargets(set.Symbols, nxt)
		report.Targets = len(plan)
	} else {
		report, plan = w.checkStaticNTX(ctx)
	}
	if w.discovered != nil {
		if report == nil {
			report = &krTargetsReport{Targets: len(plan)}
		}
		plan = w.appendDiscovered(ctx, plan, report)
	}
	if err := poller.SetTargetPlan(plan, snapshot, backfill); err != nil {
		return report, err
	}
	w.sink.StartBatch(now)
	return report, nil
}

// appendDiscovered adds the promoted symbols that are not already on the
// plan, strongest first, after every listed target: auto_trader's targets
// keep their place and order. A promoted symbol reads NTX when the
// discovery loop saw it on an NXT ranking, or when the symbol universe says
// it is nxt_eligible.
func (w *krWriter) appendDiscovered(ctx context.Context, plan []marketminute.Target, report *krTargetsReport) []marketminute.Target {
	listed := make(map[string]bool, len(plan))
	for _, target := range plan {
		listed[target.Symbol] = true
	}
	var symbols, unknown []string
	nxt := map[string]bool{}
	for _, promoted := range w.discovered() {
		if listed[promoted.Symbol] {
			continue
		}
		listed[promoted.Symbol] = true
		symbols = append(symbols, promoted.Symbol)
		if promoted.NXT {
			nxt[promoted.Symbol] = true
		} else {
			unknown = append(unknown, promoted.Symbol)
		}
	}
	if len(unknown) > 0 && w.pool != nil {
		if found, err := w.pool.NXTEligible(ctx, unknown); err == nil {
			for symbol, eligible := range found {
				nxt[symbol] = nxt[symbol] || eligible
			}
		}
	}
	added := krcandles.PlanTargets(symbols, nxt)
	report.Discovered, report.DiscoveredTargets = len(symbols), len(added)
	report.Targets += len(added)
	return append(plan, added...)
}

// checkStaticNTX keeps a file-backed list's NTX targets only for symbols the
// database marks nxt_eligible, so a stale file never sends an NX request for
// an ineligible symbol. Without an answer no NTX target is read. A list
// without NTX targets is returned as it is, with no report.
func (w *krWriter) checkStaticNTX(ctx context.Context) (*krTargetsReport, []marketminute.Target) {
	var ntx []string
	for _, target := range w.static {
		if target.Venue == krcandles.VenueNTX {
			ntx = append(ntx, target.Symbol)
		}
	}
	if len(ntx) == 0 {
		return nil, append([]marketminute.Target(nil), w.static...)
	}
	report := &krTargetsReport{NXTSource: "unavailable"}
	eligible := map[string]bool{}
	if w.pool != nil {
		if found, err := w.pool.NXTEligible(ctx, ntx); err == nil {
			report.NXTSource, eligible = "database", found
		}
	}
	kept := make([]marketminute.Target, 0, len(w.static))
	symbols := map[string]bool{}
	for _, target := range w.static {
		symbols[target.Symbol] = true
		if target.Venue == krcandles.VenueNTX && !eligible[target.Symbol] {
			continue
		}
		if target.Venue == krcandles.VenueNTX {
			report.NXT++
		}
		kept = append(kept, target)
	}
	report.Symbols, report.Targets = len(symbols), len(kept)
	return report, kept
}

func (w *krWriter) flush() error {
	if w.shadow != nil {
		return w.shadow.Flush()
	}
	return nil
}

func (w *krWriter) close() {
	if w.file != nil {
		w.file.Close()
	}
	if w.pool != nil {
		w.pool.Close()
	}
}
