// Package binancefills captures live Binance fills through read-only streams.
package binancefills

import (
	"context"
	"crypto/rand"
	"errors"
	"log/slog"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"time"

	"golang.org/x/sync/errgroup"
)

type Config struct {
	APIKey, SecretKey, AccountAlias string
	ATOrigin, IngestToken           string
	Directory                       string
}

type Recorder struct {
	exchange    exchange
	delivery    delivery
	dir         string
	fingerprint string
	logger      *slog.Logger
	connected   [2]atomic.Bool
}

func New(cfg Config, logger *slog.Logger) (*Recorder, error) {
	if strings.TrimSpace(cfg.APIKey) == "" || strings.TrimSpace(cfg.SecretKey) == "" ||
		strings.TrimSpace(cfg.AccountAlias) == "" || strings.TrimSpace(cfg.IngestToken) == "" ||
		strings.TrimSpace(cfg.Directory) == "" {
		return nil, errors.New("binance-fills: API 키, 비밀 키, 계정 별칭, ingest 토큰과 spool 디렉터리가 필요합니다")
	}
	origin, err := url.Parse(cfg.ATOrigin)
	if err != nil || (origin.Scheme != "http" && origin.Scheme != "https") ||
		origin.Hostname() == "" || origin.User != nil || origin.Fragment != "" ||
		origin.RawQuery != "" || origin.ForceQuery || (origin.EscapedPath() != "" && origin.EscapedPath() != "/") {
		return nil, errors.New("binance-fills: AT origin은 HTTP(S) origin이어야 합니다")
	}
	origin.Path = ingestPath
	return &Recorder{
		exchange: exchange{client: directClient(10 * time.Second), key: cfg.APIKey, secret: cfg.SecretKey, now: time.Now},
		delivery: delivery{client: directClient(10 * time.Second), endpoint: origin.String(), token: cfg.IngestToken},
		dir:      cfg.Directory, fingerprint: sha([]byte(cfg.AccountAlias)), logger: logger,
	}, nil
}

func (r *Recorder) Healthy() bool {
	return r.connected[0].Load() && r.connected[1].Load()
}

func (r *Recorder) Run(ctx context.Context) error {
	s, err := openSpool(r.dir, r.fingerprint)
	if err != nil {
		return err
	}
	defer s.journal.Close()
	runID := rand.Text()
	group, ctx := errgroup.WithContext(ctx)
	for i, p := range []product{spot, usdm} {
		group.Go(func() error { return r.capture(ctx, s, runID, p, &r.connected[i]) })
	}
	group.Go(func() error { return r.delivery.run(ctx, s, r.logger, r.exchange.now) })
	return group.Wait()
}

func (r *Recorder) capture(ctx context.Context, s *spool, runID string, p product, connected *atomic.Bool) error {
	marker := string(p) + ".watermark"
	last := r.exchange.now().UTC()
	raw, err := os.ReadFile(filepath.Join(s.dir, marker))
	switch {
	case err == nil:
		last, err = time.Parse(time.RFC3339Nano, string(raw))
		if err != nil {
			last = time.Unix(0, 0).UTC()
		}
	case !errors.Is(err, os.ErrNotExist):
		return errSpool
	}
	checkpoint := func() error {
		last = r.exchange.now().UTC()
		return writeState(s.dir, marker, last.Format(time.RFC3339Nano))
	}
	delay := time.Second
	for ctx.Err() == nil {
		started := r.exchange.now()
		err := r.session(ctx, p, func(raw []byte) error {
			f, err := parseFrame(p, raw, s.fingerprint, r.exchange.now())
			if err != nil || f == nil {
				return err
			}
			return s.append(runID, *f)
		}, func() error {
			if err := s.recordGap(p, last, r.exchange.now(), "stream_reconnect"); err != nil {
				return err
			}
			if err := checkpoint(); err != nil {
				return err
			}
			connected.Store(true)
			return nil
		}, checkpoint)
		connected.Store(false)
		if errors.Is(err, errSpool) {
			return errSpool
		}
		if ctx.Err() != nil {
			return nil
		}
		if err := s.recordGap(p, last, r.exchange.now(), "stream_disconnected"); err != nil {
			return err
		}
		if r.exchange.now().Sub(started) >= time.Minute {
			delay = time.Second
		}
		r.logger.Warn("Binance 체결 스트림 재연결", "streams", 1)
		wait(ctx, delay)
		delay = min(delay*2, 30*time.Second)
	}
	return nil
}

func (r *Recorder) session(ctx context.Context, p product, consume func([]byte) error, ready, checkpoint func() error) error {
	conn, key, err := r.exchange.connect(ctx, p)
	if err != nil {
		return err
	}
	defer conn.CloseNow()
	if p == spot {
		if err := r.exchange.subscribeSpot(ctx, conn, consume); err != nil {
			return err
		}
	}
	if err := ready(); err != nil {
		return err
	}
	sessionCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	maintenance := make(chan error, 1)
	go func() {
		maintenance <- r.exchange.maintain(sessionCtx, conn, key, checkpoint)
		cancel()
	}()
	for {
		raw, err := readFrame(sessionCtx, conn)
		if err == nil {
			err = consume(raw)
		}
		if err != nil {
			cancel()
			return errors.Join(err, <-maintenance)
		}
	}
}
