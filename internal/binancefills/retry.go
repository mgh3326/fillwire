package binancefills

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"os"
	"path/filepath"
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
	var b batch
	if err != nil || json.Unmarshal(raw, &b) != nil || b.SourceRunID == "" ||
		len(b.Fills) == 0 || len(b.Fills) > batchSize {
		return errSpool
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
