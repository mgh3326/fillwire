package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"

	"github.com/mgh3326/fillwire/internal/symboluniverse"
)

func runUniverseReplay(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	flags := flag.NewFlagSet("event-scheduler universe-replay", flag.ContinueOnError)
	flags.SetOutput(stderr)
	marketFlag := flags.String("market", "", "kr, us or upbit")
	captures := flags.String("captures", "", "directory containing captured provider responses")
	beforePath := flags.String("before", "", "AT table JSON immediately before the scheduled run")
	afterPath := flags.String("after", "", "AT table JSON after the scheduled run (optional comparison)")
	observedFlag := flags.String("observed-at", "", "Upbit capture timestamp, matching the AT observation (RFC3339)")
	approval := flags.String("approved-snapshot-sha256", "", "independently confirmed snapshot digest (offline comparison only)")
	fromFlag := flags.String("from", "", "full comparison window start (RFC3339, inclusive)")
	toFlag := flags.String("to", "", "full comparison window end (RFC3339, exclusive)")
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return exitOK
		}
		return exitUsage
	}
	market := symboluniverse.Market(*marketFlag)
	if flags.NArg() != 0 || *captures == "" || *beforePath == "" ||
		(market != symboluniverse.KR && market != symboluniverse.US && market != symboluniverse.Upbit) {
		flags.Usage()
		return exitUsage
	}
	var observed, from, to time.Time
	if market == symboluniverse.Upbit {
		var err error
		observed, err = time.Parse(time.RFC3339Nano, *observedFlag)
		if err != nil {
			fmt.Fprintln(stderr, "Upbit 재생에는 RFC3339 -observed-at 값이 필요합니다.")
			return exitUsage
		}
	}
	if *afterPath != "" {
		var fromErr, toErr error
		from, fromErr = time.Parse(time.RFC3339Nano, *fromFlag)
		to, toErr = time.Parse(time.RFC3339Nano, *toFlag)
		source := symboluniverse.Source{Market: market}
		slot := source.NextPoll(from.Add(-time.Nanosecond))
		if fromErr != nil || toErr != nil || to.Sub(from) < 24*time.Hour || !slot.Before(to) ||
			source.NextPoll(slot).Before(to) ||
			(market == symboluniverse.Upbit && (observed.Before(slot) || !observed.Before(to))) {
			fmt.Fprintln(stderr, "대조 창에는 최소 24시간, 예약 시각 한 번, Upbit 관측 시각이 포함되어야 합니다.")
			return exitUsage
		}
	} else if *fromFlag != "" || *toFlag != "" {
		fmt.Fprintln(stderr, "-from 및 -to에는 -after가 필요합니다.")
		return exitUsage
	}
	readRows := func(path string) (map[string]symboluniverse.Row, error) {
		file, err := os.Open(path)
		if err != nil {
			return nil, err
		}
		defer file.Close()
		return symboluniverse.ReadRows(market, file)
	}
	before, err := readRows(*beforePath)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return exitFailed
	}
	var after map[string]symboluniverse.Row
	if *afterPath != "" {
		after, err = readRows(*afterPath)
		if err != nil {
			fmt.Fprintln(stderr, err)
			return exitFailed
		}
	}
	snapshot, err := symboluniverse.Snapshot(ctx, market, func(_ context.Context, name, _ string) ([]byte, error) {
		return os.ReadFile(filepath.Join(*captures, name))
	}, func() time.Time { return observed })
	if err != nil {
		fmt.Fprintln(stderr, err)
		return exitFailed
	}
	approved, err := symboluniverse.ValidateApprovedSnapshot(market, snapshot, before, *approval)
	var quarantine *symboluniverse.CoverageError
	if err != nil {
		fmt.Fprintln(stderr, err)
		if !errors.As(err, &quarantine) {
			return exitFailed
		}
	}
	result := symboluniverse.Replay(market, snapshot, before, after, from, to)
	result.Quarantine = quarantine
	if approved {
		result.Counts.ApprovedSnapshotSHA256 = *approval
	}
	encoder := json.NewEncoder(stdout)
	encoder.SetIndent("", "  ")
	if err := encoder.Encode(result); err != nil {
		return exitFailed
	}
	if quarantine != nil {
		return exitFailed
	}
	if result.Comparison != nil && len(result.Comparison.Mismatches) != 0 {
		return exitDifference
	}
	return exitOK
}
