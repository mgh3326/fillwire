package markettapcmd

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"os"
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
		if opts.krDiscoveryDir != "" {
			return nil, errors.New("-kr-discovery-dir needs -kr-discovery")
		}
		return nil, nil
	}
	if !krOn {
		return nil, errors.New("-kr-discovery feeds the KR writer; set -kr-writer")
	}
	if opts.krDiscoveryDir == "" {
		return nil, errors.New("-kr-discovery needs -kr-discovery-dir (the promotion record directory)")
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

// checkRecordIdentity refuses a record file that is the same file as any
// other input or output of the run, compared by the opened file's identity
// (fstat) against each path's (stat, following links). A file just created
// with O_EXCL cannot be one of them; the check keeps that true by
// construction rather than by path strings.
func checkRecordIdentity(record *os.File, opts *options) error {
	mine, err := record.Stat()
	if err != nil {
		return err
	}
	for _, other := range []struct{ flag, path string }{
		{"-out", opts.out}, {"-kr-writer-out", opts.krWriterOut}, {"-db-shadow-out", opts.dbShadowOut},
		{"-targets", opts.targets}, {"-calendar", opts.calendar}, {"-us-venues", opts.usVenues},
	} {
		if other.path == "" {
			continue
		}
		if info, err := os.Stat(other.path); err == nil && os.SameFile(mine, info) {
			return fmt.Errorf("the discovery record file is the same file as %s", other.flag)
		}
	}
	return nil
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
// token source, with this start's own record file.
func newDiscovery(opts *options, bands []krdiscovery.Band, limiter *ratebudget.Limiter, tokens marketminute.TokenSource,
	reject func(context.Context, string) error, calendar *marketminute.Calendar, client *marketminute.Client) (*krdiscovery.Runner, func(), error) {
	records, err := krdiscovery.OpenRecordFile(opts.krDiscoveryDir, time.Now())
	if err != nil {
		return nil, nil, fmt.Errorf("-kr-discovery-dir: %w", err)
	}
	discard := func() {
		records.Close()
		os.Remove(records.Name())
	}
	if err := checkRecordIdentity(records, opts); err != nil {
		discard()
		return nil, nil, err
	}
	sink, err := krdiscovery.NewFileSink(records)
	if err != nil {
		discard()
		return nil, nil, errors.New("-kr-discovery-dir: record file unreadable")
	}
	runner, err := krdiscovery.NewRunner(krdiscovery.RunnerConfig{
		Fetcher: &krdiscovery.RankClient{
			Token: tokens, Reject: reject, AppKey: client.AppKey, AppSecret: client.AppSecret, Host: client.Host,
		},
		Limiter:  limiter,
		Key:      ratebudget.Key{Provider: opts.provider, AccountRef: opts.accountRef, Endpoint: krdiscovery.RankEndpoint},
		Calendar: calendar,
		Bands:    bands,
		Rule:     krdiscovery.Config{Threshold: opts.krDiscoveryThreshold, QuietAfter: opts.krDiscoveryQuiet, Max: opts.krDiscoveryMax},
		Records:  sink,
	})
	if err != nil {
		discard()
		return nil, nil, err
	}
	return runner, func() { records.Close() }, nil
}

// logDiscoveryPass logs each pass line; a record write failure is an error,
// not a stop.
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
