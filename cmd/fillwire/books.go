package main

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"os"
	"strings"
	"sync/atomic"
	"time"

	"github.com/mgh3326/fillwire/internal/bookfeed"
	"github.com/mgh3326/fillwire/internal/gokis/kis"
	"github.com/mgh3326/fillwire/internal/gokis/kis/ws"
	"github.com/mgh3326/fillwire/internal/kisread"
	"github.com/mgh3326/fillwire/internal/recording"
	"github.com/redis/go-redis/v9"
)

type bookSettings struct {
	Enabled           bool   `toml:"enabled"`
	Symbol            string `toml:"symbol"`
	AccessTokenEnv    string `toml:"access_token_env"`
	AccessTokenSource string `toml:"access_token_source"`
}

// booksToken resolves the per-call access token source for the book producer.
func booksToken(ctx context.Context, cfg runtimeConfig, r redis.UniversalClient) (func() string, error) {
	return kisReadToken(ctx, cfg.KIS.Endpoint, cfg.appKey, cfg.Books.AccessTokenEnv, cfg.Books.AccessTokenSource, r)
}

// kisReadToken resolves the per-call access token source shared by the KIS
// read-only lanes. The env source reads the named variable lazily, matching the
// historical behavior; the redis source performs one GET of the token_keys.py
// cache key per call and treats a missing, malformed, or near-expiry entry as
// absent.
func kisReadToken(ctx context.Context, endpoint, appKey, env, source string, r redis.UniversalClient) (func() string, error) {
	if strings.TrimSpace(source) != "redis" {
		return func() string { return os.Getenv(env) }, nil
	}
	host := kis.HostLive
	if endpoint == "mock" {
		host = kis.HostVTS
	}
	key, err := kisread.AccessTokenKey(endpoint == "mock", host, appKey)
	if err != nil {
		return nil, errors.New("books: invalid KIS token cache key")
	}
	cached, err := kisread.NewCachedToken(r, key)
	if err != nil {
		return nil, errors.New("books: invalid KIS token cache")
	}
	return func() string {
		token, err := cached.Token(ctx)
		if err != nil {
			return ""
		}
		return token
	}, nil
}

func startBooks(ctx context.Context, cfg runtimeConfig, logger *slog.Logger) (func(ws.Event), func(), error) {
	if !cfg.Books.Enabled {
		return nil, func() {}, nil
	}
	source := strings.TrimSpace(cfg.Books.AccessTokenSource)
	envSet := strings.TrimSpace(cfg.Books.AccessTokenEnv) != ""
	if !bookfeed.SymbolOK(cfg.Books.Symbol) || (source != "" && source != "env" && source != "redis") || envSet == (source == "redis") {
		return nil, nil, errors.New("books: symbol and exactly one token source required")
	}
	options, err := redis.ParseURL(cfg.Redis.URL)
	if err != nil {
		return nil, nil, errors.New("books: invalid Redis URL")
	}
	options.PoolSize = 2
	options.ReadTimeout = time.Second
	options.WriteTimeout = time.Second
	options.DialTimeout = time.Second
	r := redis.NewClient(options)
	runCtx, cancel := context.WithCancel(ctx)
	token, err := booksToken(runCtx, cfg, r)
	if err != nil {
		cancel()
		_ = r.Close()
		return nil, nil, err
	}
	rest := &kisread.Client{Mock: cfg.KIS.Endpoint == "mock", AppKey: cfg.appKey, AppSecret: cfg.appSecret, Token: token}
	events := make(chan ws.Event, 32)
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = bookfeed.Run(runCtx, r, rest, cfg.Books.Symbol, cfg.KIS.Endpoint == "mock", events, func(error) { logger.Warn("book producer could not publish a fresh snapshot") })
	}()
	var archive *recording.Sink
	var archiveEvents chan kisArchiveEvent
	var archiveDone chan struct{}
	var archiveDrops atomic.Uint64
	var archivePending atomic.Uint64
	var archiveLastWarning atomic.Int64
	var archiveLastWriteWarning atomic.Int64
	var archiveErrors atomic.Uint64
	var archiveLastError atomic.Value
	if cfg.recording.enabled {
		archive, err = recording.NewSink(cfg.recording.directory, "kis")
		if err != nil {
			logger.Error("KIS 호가 기록 저장소를 열지 못해 파일 보존을 비활성화합니다", "reason", err.Error())
		} else {
			archiveEvents = make(chan kisArchiveEvent, 256)
			archiveDone = make(chan struct{})
			go func() {
				defer close(archiveDone)
				var writeFailures uint64
				for event := range archiveEvents {
					if err := archive.Append("kis", cfg.Books.Symbol, event.at, event.record); err != nil {
						writeFailures++
						archiveErrors.Add(1)
						archiveLastError.Store(err.Error())
						warnArchiveAppendFailure(logger, "kis", &archiveLastWriteWarning, writeFailures, err)
						continue
					}
					if writeFailures > 0 {
						marker, _ := json.Marshal(archiveGapRecord{Kind: "archive_gap", Market: cfg.Books.Symbol, ReceivedAt: event.at.UTC(), Dropped: writeFailures})
						if err := archive.Append("kis", cfg.Books.Symbol, event.at, json.RawMessage(marker)); err != nil {
							writeFailures++
							archiveErrors.Add(1)
							archiveLastError.Store(err.Error())
							warnArchiveAppendFailure(logger, "kis", &archiveLastWriteWarning, writeFailures, err)
						} else {
							writeFailures = 0
						}
					}
				}
			}()
		}
	}
	enqueueArchive := func(event kisArchiveEvent) {
		if archiveEvents == nil {
			return
		}
		if pending := archivePending.Swap(0); pending > 0 {
			marker, _ := json.Marshal(archiveGapRecord{Kind: "archive_gap", Market: cfg.Books.Symbol, ReceivedAt: event.at.UTC(), Dropped: pending})
			select {
			case archiveEvents <- kisArchiveEvent{event.at, marker}:
			default:
				archivePending.Add(pending + 1)
				archiveDrops.Add(1)
				now := time.Now().UnixNano()
				last := archiveLastWarning.Load()
				if now-last >= int64(30*time.Second) && archiveLastWarning.CompareAndSwap(last, now) {
					logger.Warn("KIS 호가 보존 큐 초과, 누락 구간을 기록합니다", "dropped", archiveDrops.Load())
				}
				return
			}
		}
		select {
		case archiveEvents <- event:
		default:
			archivePending.Add(1)
			archiveDrops.Add(1)
			now := time.Now().UnixNano()
			last := archiveLastWarning.Load()
			if now-last >= int64(30*time.Second) && archiveLastWarning.CompareAndSwap(last, now) {
				logger.Warn("KIS 호가 보존 큐 초과, 누락 구간을 기록합니다", "dropped", archiveDrops.Load())
			}
		}
	}
	return func(e ws.Event) {
			if archiveEvents != nil {
				at := e.ReceivedAt
				if at.IsZero() {
					at = time.Now().UTC()
				}
				line, marshalErr := json.Marshal(struct {
					Kind       string    `json:"kind"`
					Market     string    `json:"market"`
					ReceivedAt time.Time `json:"received_at"`
					Raw        []byte    `json:"raw,omitempty"`
					Fields     []string  `json:"fields,omitempty"`
				}{"book", cfg.Books.Symbol, at, e.Raw, e.Fields})
				if marshalErr == nil {
					enqueueArchive(kisArchiveEvent{at, json.RawMessage(line)})
				}
			}
			select {
			case events <- e:
			default:
			}
		}, func() {
			cancel()
			<-done
			r.Close()
			if archiveEvents != nil {
				if dropped := archivePending.Swap(0); dropped > 0 {
					at := time.Now().UTC()
					marker, _ := json.Marshal(archiveGapRecord{Kind: "archive_gap", Market: cfg.Books.Symbol, ReceivedAt: at, Dropped: dropped})
					archiveEvents <- kisArchiveEvent{at, marker}
				}
				close(archiveEvents)
				<-archiveDone
				if failed := archiveErrors.Load(); failed > 0 {
					logger.Error("KIS 호가 파일 기록 실패", "failed", failed, "reason", archiveLastError.Load())
				}
			}
			if archive != nil {
				if err := archive.Close(); err != nil {
					logger.Error("KIS 호가 파일 닫기에 실패했습니다", "reason", err.Error())
				}
			}
		}, nil
}

type kisArchiveEvent struct {
	at     time.Time
	record json.RawMessage
}
