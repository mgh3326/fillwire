package binancefills

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

func (s *spool) enqueueRetry(b batch) error {
	raw, err := json.Marshal(b)
	if err != nil {
		return errSpool
	}
	dir := filepath.Join(s.dir, "retry")
	if os.MkdirAll(dir, 0700) != nil || syncDir(s.dir) != nil {
		return errSpool
	}
	return writeState(dir, sha(raw)+".json", string(raw))
}

// Retries use their own cursor-free queue so a blocked batch never holds the
// main journal's cursor. A crash between enqueue and ack can replay a fill.
func (d delivery) runRetries(ctx context.Context, s *spool, log *slog.Logger) error {
	for ctx.Err() == nil {
		if err := d.retryPass(ctx, s, log); err != nil {
			return err
		}
		wait(ctx, 5*time.Second)
	}
	return nil
}

func (d delivery) retryPass(ctx context.Context, s *spool, log *slog.Logger) error {
	dir := filepath.Join(s.dir, "retry")
	entries, err := os.Open(dir)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return errSpool
	}
	defer entries.Close()
	for ctx.Err() == nil {
		names, err := entries.Readdirnames(32)
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return errSpool
		}
		for _, name := range names {
			// writeState's fsync-and-rename publishes only finalized files.
			if strings.HasPrefix(name, ".") || !strings.HasSuffix(name, ".json") {
				continue
			}
			if ctx.Err() != nil {
				return nil
			}
			if err := d.retryFile(ctx, s, log, dir, name); err != nil {
				return err
			}
			wait(ctx, 250*time.Millisecond)
		}
	}
	return nil
}

func (d delivery) retryFile(ctx context.Context, s *spool, log *slog.Logger, dir, name string) error {
	path := filepath.Join(dir, name)
	raw, err := os.ReadFile(path)
	if err != nil {
		return errSpool
	}
	var b batch
	if json.Unmarshal(raw, &b) != nil || b.SourceRunID == "" ||
		len(b.Fills) == 0 || len(b.Fills) > batchSize {
		return s.quarantine(log, dir, name, len(raw))
	}
	results, err := d.send(ctx, b)
	if err != nil {
		if ctx.Err() == nil {
			log.Warn("Binance 보류 체결 전송 재시도", "pending", len(b.Fills))
		}
		return nil
	}
	pending, err := finishBatch(s, b, results, log)
	if err != nil {
		return err
	}
	switch len(pending.Fills) {
	case 0:
		if os.Remove(path) != nil {
			return errSpool
		}
		return syncDir(dir)
	case len(b.Fills):
		return nil
	default:
		raw, err := json.Marshal(pending)
		if err != nil {
			return errSpool
		}
		return writeState(dir, name, string(raw))
	}
}

// quarantine sets a corrupt retry file aside unchanged. The gap line is synced
// before the rename: a crash between them can repeat the line, never lose it.
func (s *spool) quarantine(log *slog.Logger, dir, name string, size int) error {
	path := filepath.Join(dir, name)
	info, err := os.Stat(path)
	if err != nil {
		return errSpool
	}
	if err := s.recordGap("", time.Time{}, info.ModTime(), "retry_corrupt"); err != nil {
		return err
	}
	aside := filepath.Join(s.dir, "retry-corrupt")
	if os.MkdirAll(aside, 0700) != nil || syncDir(s.dir) != nil {
		return errSpool
	}
	// Rename replaces an existing file. The journal lock leaves this goroutine
	// as the only writer, so a free name stays free until the rename.
	target := filepath.Join(aside, name)
	for n := 1; ; n++ {
		_, err := os.Lstat(target)
		if errors.Is(err, os.ErrNotExist) {
			break
		}
		if err != nil {
			return errSpool
		}
		target = filepath.Join(aside, name+"."+strconv.Itoa(n))
	}
	if os.Rename(path, target) != nil {
		return errSpool
	}
	log.Error("Binance 손상 retry 파일 격리", "file", filepath.Base(target), "bytes", size)
	if err := syncDir(aside); err != nil {
		return err
	}
	return syncDir(dir)
}
