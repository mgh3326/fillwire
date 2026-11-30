package markettapcmd

import (
	"context"
	"errors"
	"fmt"
	"os"
	"time"

	"github.com/mgh3326/fillwire/internal/krcandles"
	"github.com/mgh3326/fillwire/internal/marketminute"
)

// krWriter is the hk 7492 KR minute writer wiring: the poller's ReadSink,
// the optional shadow file, the optional database pool (write mode, and the
// nxt_eligible lookup in any mode) and the auto_trader targets source.
type krWriter struct {
	mode   krcandles.Mode
	sink   *krcandles.PollerSink
	shadow *krcandles.ShadowWriter
	file   *os.File
	pool   *krcandles.Pool

	targetsURL    string
	targetsHeader string
	targetsToken  string
	// static is the -targets file list. Its NTX entries are checked against
	// nxt_eligible before every poll, like the URL list.
	static []marketminute.Target
}

// krTargetsReport says where this poll's KR targets came from.
type krTargetsReport struct {
	Symbols int `json:"symbols"`
	Targets int `json:"targets"`
	// NXTSource is payload, database, or unavailable (NTX not read).
	NXTSource string `json:"nxt_source"`
	NXT       int    `json:"nxt_eligible"`
	// BackfillSkipped counts movers the payload asked to page back for; the
	// earlier-page read is not implemented here (hk 7492 ESC answer Q1 A).
	BackfillSkipped int `json:"backfill_skipped,omitempty"`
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

// newKRWriter builds the writer. A wrong database role is a configuration
// error (exit 78); a failed connection is a run failure (exit 1).
func newKRWriter(ctx context.Context, opts *options, mode krcandles.Mode, calendar *marketminute.Calendar) (*krWriter, int, error) {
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
		file, err := os.OpenFile(opts.krWriterOut, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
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
	default:
		return nil, ExitConfiguration, fmt.Errorf("KR writer mode %q", mode)
	}
	w.sink = krcandles.NewPollerSink(writer)
	return w, 0, nil
}

// prepare refreshes the targets from auto_trader (when a URL is set) and
// opens this poll's batch.
func (w *krWriter) prepare(ctx context.Context, poller *marketminute.Poller, now time.Time) (*krTargetsReport, error) {
	var report *krTargetsReport
	if w.targetsURL != "" {
		set, err := krcandles.FetchTargets(ctx, nil, w.targetsURL, w.targetsHeader, w.targetsToken)
		if err != nil {
			return nil, err
		}
		report = &krTargetsReport{Symbols: len(set.Symbols), BackfillSkipped: len(set.Backfill)}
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
		plan := krcandles.PlanTargets(set.Symbols, nxt)
		report.Targets = len(plan)
		if err := poller.SetTargets(plan); err != nil {
			return report, err
		}
	}
	if w.targetsURL == "" {
		var err error
		report, err = w.checkStaticNTX(ctx, poller)
		if err != nil {
			return report, err
		}
	}
	w.sink.StartBatch(now)
	return report, nil
}

// checkStaticNTX keeps a file-backed list's NTX targets only for symbols the
// database marks nxt_eligible, so a stale file never sends an NX request for
// an ineligible symbol. Without an answer no NTX target is read.
func (w *krWriter) checkStaticNTX(ctx context.Context, poller *marketminute.Poller) (*krTargetsReport, error) {
	var ntx []string
	for _, target := range w.static {
		if target.Venue == krcandles.VenueNTX {
			ntx = append(ntx, target.Symbol)
		}
	}
	if len(ntx) == 0 {
		return nil, nil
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
	return report, poller.SetTargets(kept)
}

func (w *krWriter) flush() error {
	if w.shadow != nil {
		return w.shadow.Flush()
	}
	return nil
}

// close flushes the shadow buffer first, so an error exit does not drop
// lines the run already produced.
func (w *krWriter) close() {
	if w.shadow != nil {
		w.shadow.Flush()
	}
	if w.file != nil {
		w.file.Close()
	}
	if w.pool != nil {
		w.pool.Close()
	}
}
