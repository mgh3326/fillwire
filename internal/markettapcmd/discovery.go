package markettapcmd

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/mgh3326/fillwire/internal/krdiscovery"
	"github.com/mgh3326/fillwire/internal/marketminute"
	"github.com/mgh3326/fillwire/internal/ratebudget"
)

// validateDiscoveryOptions checks the hk 7713 flags without touching the
// network or the file system, and returns the price bands.
func validateDiscoveryOptions(opts *options, krOn bool) ([]krdiscovery.Band, error) {
	if !opts.krDiscovery {
		if opts.krDiscoveryOut != "" || opts.krDiscoveryState != "" {
			return nil, errors.New("-kr-discovery-out and -kr-discovery-state need -kr-discovery")
		}
		return nil, nil
	}
	if !krOn {
		return nil, errors.New("-kr-discovery feeds the KR writer; set -kr-writer")
	}
	if opts.krDiscoveryOut == "" {
		return nil, errors.New("-kr-discovery needs -kr-discovery-out (the promotion record)")
	}
	if err := checkDiscoveryPaths(opts); err != nil {
		return nil, err
	}
	// NaN fails every comparison, so it is refused by name.
	if math.IsNaN(opts.krDiscoveryThreshold) || opts.krDiscoveryThreshold <= 0 || opts.krDiscoveryThreshold >= 30 {
		return nil, errors.New("-kr-discovery-threshold must be above 0 and below 30 (percent)")
	}
	if opts.krDiscoveryQuiet <= 0 {
		return nil, errors.New("-kr-discovery-quiet must be positive")
	}
	if opts.krDiscoveryMax < 1 || opts.krDiscoveryMax > 200 {
		return nil, errors.New("-kr-discovery-max must be 1..200")
	}
	return parseBands(opts.krDiscoveryBands)
}

// checkDiscoveryPaths refuses a discovery record or state path that is the
// same file as another input or output of the run. The state file is
// replaced by rename, so on another file it would unlink an input after
// startup read it, or a log whose open descriptor then writes to the
// unlinked file. Paths are compared absolute with symlinks resolved.
func checkDiscoveryPaths(opts *options) error {
	others := []struct{ flag, path string }{
		{"-out", opts.out}, {"-kr-writer-out", opts.krWriterOut}, {"-db-shadow-out", opts.dbShadowOut},
		{"-targets", opts.targets}, {"-calendar", opts.calendar}, {"-us-venues", opts.usVenues},
	}
	mine := []struct{ flag, path string }{{"-kr-discovery-out", opts.krDiscoveryOut}, {"-kr-discovery-state", opts.krDiscoveryState}}
	canonical := map[string]string{}
	identity := map[string]os.FileInfo{}
	for _, entry := range append(others, mine...) {
		if entry.path == "" {
			continue
		}
		canonical[entry.flag] = canonicalPath(entry.path)
		// An existing file is also compared by identity, which catches hard
		// links that no path comparison can.
		if info, err := os.Stat(canonical[entry.flag]); err == nil {
			identity[entry.flag] = info
		}
	}
	for i, own := range mine {
		if own.path == "" {
			continue
		}
		for _, other := range append(others, mine[i+1:]...) {
			if other.path == "" {
				continue
			}
			same := canonical[own.flag] == canonical[other.flag]
			if a, b := identity[own.flag], identity[other.flag]; a != nil && b != nil && os.SameFile(a, b) {
				same = true
			}
			if same {
				return fmt.Errorf("%s and %s must be different files", own.flag, other.flag)
			}
		}
	}
	return nil
}

// canonicalPath is path made absolute with every symlink resolved,
// including a terminal symlink whose target does not exist yet (opening it
// would create that target): the directory part is resolved by
// EvalSymlinks, then the final name is followed link by link.
func canonicalPath(path string) string {
	abs, err := filepath.Abs(path)
	if err != nil {
		return filepath.Clean(path)
	}
	for range 40 {
		if dir, err := filepath.EvalSymlinks(filepath.Dir(abs)); err == nil {
			abs = filepath.Join(dir, filepath.Base(abs))
		}
		info, err := os.Lstat(abs)
		if err != nil || info.Mode()&os.ModeSymlink == 0 {
			return abs
		}
		target, err := os.Readlink(abs)
		if err != nil {
			return abs
		}
		if !filepath.IsAbs(target) {
			target = filepath.Join(filepath.Dir(abs), target)
		}
		abs = filepath.Clean(target)
	}
	return abs
}

// parseBands turns ascending KRW cut points "5000,20000,100000" into the
// ranges [0,5000] [5000,20000] [20000,100000] [100000,open). Empty is one
// open range.
func parseBands(raw string) ([]krdiscovery.Band, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return []krdiscovery.Band{{}}, nil
	}
	var bands []krdiscovery.Band
	var low int64
	for _, part := range strings.Split(raw, ",") {
		cut, err := strconv.ParseInt(strings.TrimSpace(part), 10, 64)
		if err != nil || cut <= low {
			return nil, fmt.Errorf("-kr-discovery-bands %q must be ascending positive KRW prices", raw)
		}
		bands = append(bands, krdiscovery.Band{Low: low, High: cut})
		low = cut
	}
	if len(bands) > 8 {
		return nil, errors.New("-kr-discovery-bands allows at most 8 cut points")
	}
	return append(bands, krdiscovery.Band{Low: low}), nil
}

// newDiscovery builds the discovery runner on the process's KIS budget and
// token source. The record file is opened for append.
func newDiscovery(opts *options, bands []krdiscovery.Band, limiter *ratebudget.Limiter, tokens marketminute.TokenSource,
	reject func(context.Context, string) error, calendar *marketminute.Calendar, client *marketminute.Client) (*krdiscovery.Runner, func(), error) {
	records, err := os.OpenFile(opts.krDiscoveryOut, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		return nil, nil, errors.New("-kr-discovery-out is not writable")
	}
	if opts.krDiscoveryState != "" {
		// Fail at start, not at the first pass, when the state directory is
		// wrong.
		if err := krdiscovery.WriteState(opts.krDiscoveryState, krdiscovery.State{GeneratedAt: time.Now().UTC(), Window: "starting", Threshold: opts.krDiscoveryThreshold}); err != nil {
			records.Close()
			return nil, nil, errors.New("-kr-discovery-state is not writable")
		}
	}
	sink, err := krdiscovery.NewFileSink(records)
	if err != nil {
		records.Close()
		return nil, nil, errors.New("-kr-discovery-out is not readable for its size")
	}
	runner, err := krdiscovery.NewRunner(krdiscovery.RunnerConfig{
		Fetcher: &krdiscovery.RankClient{
			Token: tokens, Reject: reject, AppKey: client.AppKey, AppSecret: client.AppSecret, Host: client.Host,
		},
		Limiter:   limiter,
		Key:       ratebudget.Key{Provider: opts.provider, AccountRef: opts.accountRef, Endpoint: krdiscovery.RankEndpoint},
		Calendar:  calendar,
		Bands:     bands,
		Rule:      krdiscovery.Config{Threshold: opts.krDiscoveryThreshold, QuietAfter: opts.krDiscoveryQuiet, Max: opts.krDiscoveryMax},
		Records:   sink,
		StatePath: opts.krDiscoveryState,
	})
	if err != nil {
		records.Close()
		return nil, nil, err
	}
	return runner, func() { records.Close() }, nil
}

// logDiscoveryPass logs each pass line; a record or state write failure is
// an error, not a stop.
func logDiscoveryPass(logger *slog.Logger) func(krdiscovery.PassReport, error) {
	return func(pass krdiscovery.PassReport, err error) {
		encoded, _ := json.Marshal(pass)
		if err != nil {
			logger.Error("market-tap kr discovery write failed", "error", err.Error(), "report", string(encoded))
			return
		}
		logger.Info("market-tap kr discovery", "report", string(encoded))
	}
}
