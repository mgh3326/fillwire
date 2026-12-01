package markettapcmd

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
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
	if opts.krDiscoveryState != "" && filepath.Clean(opts.krDiscoveryState) == filepath.Clean(opts.krDiscoveryOut) {
		return nil, errors.New("-kr-discovery-state and -kr-discovery-out must be different files")
	}
	if opts.krDiscoveryThreshold <= 0 || opts.krDiscoveryThreshold >= 30 {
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
	runner, err := krdiscovery.NewRunner(krdiscovery.RunnerConfig{
		Fetcher: &krdiscovery.RankClient{
			Token: tokens, Reject: reject, AppKey: client.AppKey, AppSecret: client.AppSecret, Host: client.Host,
		},
		Limiter:   limiter,
		Key:       ratebudget.Key{Provider: opts.provider, AccountRef: opts.accountRef, Endpoint: krdiscovery.RankEndpoint},
		Calendar:  calendar,
		Bands:     bands,
		Rule:      krdiscovery.Config{Threshold: opts.krDiscoveryThreshold, QuietAfter: opts.krDiscoveryQuiet, Max: opts.krDiscoveryMax},
		Records:   records,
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
