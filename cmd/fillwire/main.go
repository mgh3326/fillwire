package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/mgh3326/fillwire/internal/alert"
	"github.com/mgh3326/fillwire/internal/decode"
	"github.com/mgh3326/fillwire/internal/exitcode"
	"github.com/mgh3326/fillwire/internal/gokis/kis"
	"github.com/mgh3326/fillwire/internal/gokis/kis/ws"
	"github.com/mgh3326/fillwire/internal/holdingsrefresh"
	"github.com/mgh3326/fillwire/internal/kisfutures"
	"github.com/mgh3326/fillwire/internal/quote"
	"github.com/mgh3326/fillwire/internal/ratebudget"
	"github.com/mgh3326/fillwire/internal/reader"
	"github.com/mgh3326/fillwire/internal/sink"
	"github.com/mgh3326/fillwire/internal/stream"
	"github.com/mgh3326/fillwire/internal/tokenfetch"
	"github.com/redis/go-redis/v9"
)

func main() {
	os.Exit(dispatch(os.Args[1:]))
}

func runCLI(args []string) int {
	if len(args) > 0 && args[0] == "upbit" {
		if err := runUpbitCommand(args[1:]); err != nil && !errors.Is(err, context.Canceled) {
			if errors.Is(err, flag.ErrHelp) {
				return 0
			}
			fmt.Fprintln(os.Stderr, err)
			return exitcode.Failure
		}
		return 0
	}
	if len(args) > 0 && args[0] == "coverage" {
		if err := runCoverageCommand(args[1:]); err != nil {
			if errors.Is(err, flag.ErrHelp) {
				return 0
			}
			fmt.Fprintln(os.Stderr, err)
			return exitcode.Usage
		}
		return 0
	}
	flags := flag.NewFlagSet("fillwire", flag.ContinueOnError)
	configPath := flags.String("config", "fillwire.toml", "path to fillwire TOML configuration")
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return exitcode.Usage
	}
	logger := slog.New(slog.NewTextHandler(os.Stderr, nil))
	alerter := alert.FromEnv(logger, alert.DefaultRateLimit)
	cfg, err := loadConfig(*configPath)
	if err != nil {
		logger.Error("startup configuration failed", "reason", err.Error())
		return exitCodeWithAlert(reader.ErrApprovalConfig, alerter)
	}
	alerter.SetRateLimit(cfg.alertRateLimit)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, cfg, logger, alerter); err != nil && !errors.Is(err, context.Canceled) {
		logger.Error("fillwire stopped", "reason", safeRuntimeError(err))
		return exitCodeWithAlert(err, alerter)
	}
	return 0
}

func exitCodeWithAlert(err error, alerter alert.Alerter) int {
	code := reader.ProcessExitCode(err)
	if alerter != nil {
		if code == reader.ExitCodeConfiguration {
			alerter.Alert(context.Background(), "configuration", "fillwire configuration failure; operator action required")
		}
		if code == 1 {
			alerter.Alert(context.Background(), "transient", "fillwire transient failure; retry or restart required")
		}
	}
	return code
}

func run(ctx context.Context, cfg runtimeConfig, logger *slog.Logger, alerter alert.Alerter) error {
	return runWithDependencies(ctx, cfg, logger, runDependencies{alerter: alerter})
}

type fillSource func(context.Context, chan<- ws.Event, func(), func()) error

type runDependencies struct {
	sharedFills      fillSource
	approvalRedis    redis.UniversalClient
	approvalFallback ws.ApprovalKeyProvider
	gatewaydEnsurer  reader.GatewaydEnsurer
	approvalFetcher  tokenfetch.Fetcher
	dialer           ws.Dialer
	alerter          alert.Alerter

	// Quote lane test seams. They are never shared with the fills fields above.
	quoteToken    quote.TokenSource
	quoteFetcher  tokenfetch.Fetcher
	quoteDialer   quote.Dialer
	quoteClock    quote.Clock
	quoteRetryMin time.Duration
	quoteRetryMax time.Duration
	quotePing     time.Duration

	// Futures lane test seams. Nil or zero means the public KIS master, the
	// wall clock and the default pacing.
	futuresMaster   kisfutures.MasterSource
	futuresNow      func() time.Time
	futuresInterval time.Duration

	// sessionSlots, when set, is the shared KIS session subscription budget
	// the book-and-trade recorder built; the futures lane reserves its
	// registrations on it instead of building its own.
	sessionSlots *ratebudget.Slots
}

type kisApprovalIssuer struct{ client *kis.Client }
type approvalFallbackIssuer struct{ provider ws.ApprovalKeyProvider }

// cacheOnlyIssuer satisfies the ApprovalProvider contract for cache-only
// mode, which requires a non-nil issuer it never calls.
type cacheOnlyIssuer struct{}

func (cacheOnlyIssuer) Issue(context.Context) (string, error) {
	return "", reader.ErrApprovalUnavailable
}

func (i approvalFallbackIssuer) Issue(ctx context.Context) (string, error) {
	return i.provider.Reissue(ctx)
}
func (i kisApprovalIssuer) Issue(ctx context.Context) (string, error) {
	result, err := i.client.IssueApprovalKey(ctx)
	if err != nil || result.ApprovalKey == "" {
		if ctx.Err() != nil {
			return "", ctx.Err()
		}
		return "", reader.ErrApprovalUnavailable
	}
	return result.ApprovalKey, nil
}

func newKISApproval(cfg runtimeConfig, logger *slog.Logger, dependencies runDependencies, approvalRedis redis.UniversalClient) (ws.ApprovalKeyProvider, *reader.ApprovalProvider, error) {
	var err error
	// Only approval_mode "" issues approval keys, through the KIS REST
	// client; cache-only reads the shared cache and gatewayd delegates to
	// the ensure endpoint, so neither constructs an issuing client.
	var issuer reader.ApprovalIssuer
	if cfg.KIS.ApprovalMode == "" {
		kisHost := kis.HostLive
		if cfg.KIS.Endpoint == "mock" {
			kisHost = kis.HostVTS
		}
		kisClient, err := kis.NewClient(kis.Config{
			Host:           kisHost,
			AppKey:         cfg.appKey,
			AppSecret:      cfg.appSecret,
			RequestTimeout: reader.ApprovalIssueTimeout,
		})
		if err != nil {
			return nil, nil, fmt.Errorf("%w: KIS REST client", reader.ErrApprovalConfig)
		}
		issuer = kisApprovalIssuer{client: kisClient}
	}
	if dependencies.approvalFallback != nil {
		issuer = approvalFallbackIssuer{dependencies.approvalFallback}
	}
	if issuer == nil && cfg.KIS.ApprovalMode == reader.ApprovalModeCacheOnly {
		issuer = cacheOnlyIssuer{}
	}
	margin := cfg.refreshMargin
	if margin == 0 {
		margin = reader.DefaultRefreshMargin
	}
	var approval *reader.ApprovalProvider
	var approvalSource ws.ApprovalKeyProvider
	var approvalAlert func(func())
	switch cfg.KIS.ApprovalMode {
	case reader.ApprovalModeGatewaydFetch:
		// The key lives in memory and comes from gatewayd's /fetch: no Redis
		// access for it, no lock, no local issuer.
		fetcher := dependencies.approvalFetcher
		if fetcher == nil {
			client, err := tokenfetch.NewClient(cfg.KIS.Gatewayd.URL, cfg.gatewaydToken)
			if err != nil {
				return nil, nil, fmt.Errorf("%w: gatewayd fetch client", reader.ErrApprovalConfig)
			}
			fetcher = client
		}
		fetchApproval, err := reader.NewApprovalProviderGatewaydFetch(fetcher, cfg.KIS.AccountMode, margin, logger)
		if err != nil {
			return nil, nil, err
		}
		approvalSource, approvalAlert = fetchApproval, fetchApproval.SetTransientAlert
	case reader.ApprovalModeGatewayd:
		ensurer := dependencies.gatewaydEnsurer
		if ensurer == nil {
			var err error
			ensurer, err = reader.NewGatewaydClient(cfg.KIS.Gatewayd.URL, cfg.KIS.Gatewayd.TokenHeader, cfg.gatewaydToken)
			if err != nil {
				return nil, nil, fmt.Errorf("%w: gatewayd client", reader.ErrApprovalConfig)
			}
		}
		approval, err = reader.NewApprovalProviderGatewayd(approvalRedis, ensurer, cfg.KIS.AccountMode, margin, logger)
	default:
		approval, err = reader.NewApprovalProviderConfig(approvalRedis, issuer, cfg.KIS.ApprovalMode, cfg.KIS.AccountMode, margin, logger)
	}
	if err != nil {
		return nil, nil, err
	}
	if approval != nil {
		approvalSource, approvalAlert = approval, approval.SetTransientAlert
	}
	if dependencies.alerter != nil {
		approvalAlert(func() {
			dependencies.alerter.Alert(context.Background(), "transient", "fillwire approval refresh failed; retrying while cached key remains valid")
		})
	}

	return approvalSource, approval, nil
}

func runWithDependencies(ctx context.Context, cfg runtimeConfig, logger *slog.Logger, dependencies runDependencies) error {
	redisOptions, err := redis.ParseURL(cfg.Redis.URL)
	if err != nil {
		return fmt.Errorf("%w: invalid Redis URL", reader.ErrApprovalConfig)
	}
	redisClient := redis.NewClient(redisOptions)
	defer redisClient.Close()
	approvalRedis := dependencies.approvalRedis
	if approvalRedis == nil {
		approvalRedis = redisClient
	}

	var approvalSource ws.ApprovalKeyProvider
	var approval *reader.ApprovalProvider
	if dependencies.sharedFills == nil {
		approvalSource, approval, err = newKISApproval(cfg, logger, dependencies, approvalRedis)
		if err != nil {
			return err
		}
	}

	bookEvent, stopBooks, err := startBooks(ctx, cfg, logger)
	if err != nil {
		return err
	}
	defer stopBooks()
	var bookSymbols []string
	if cfg.Books.Enabled {
		bookSymbols = []string{cfg.Books.Symbol}
	}
	// The futures lane reserves its registrations before the quote lane admits
	// any symbol, on the budget the two lanes then share.
	futures, sessionSlots, stopFutures := startKisFutures(cfg, logger, dependencies)
	defer stopFutures()
	kisQuotes, stopKisQuotes := startKisQuotes(ctx, cfg, logger, bookSymbols, sessionSlots)
	defer stopKisQuotes()
	var onSession func(context.Context, reader.Session)
	var onQuote, onFutures func(ws.Event)
	if futures != nil {
		onFutures = futures.Handle
	}
	if kisQuotes != nil {
		onQuote = kisQuotes.Handle
	}
	if futures != nil || kisQuotes != nil {
		onSession = func(sessionCtx context.Context, s reader.Session) {
			// Attach of the futures lane returns at once; the quote lane's
			// returns after its registration pass.
			if futures != nil {
				futures.Attach(sessionCtx, s)
			}
			if kisQuotes != nil {
				kisQuotes.Attach(sessionCtx, s)
			}
		}
	}

	counters := decode.NewCounters()
	decoder := decode.New(decode.Config{
		AccountMode: cfg.KIS.AccountMode,
		Venue:       cfg.KIS.Venue,
		DupTrackMax: cfg.KIS.DupTrackMax,
		Counters:    counters,
		Logger:      logger,
	})
	queue, err := stream.New(redisClient, stream.Config{
		Key:          cfg.Stream.Key,
		MaxLen:       cfg.Stream.MaxLen,
		Group:        cfg.Stream.Group,
		Consumer:     cfg.Stream.Consumer,
		BatchSize:    cfg.Ingest.Batch,
		Block:        cfg.readBlock,
		ClaimMinIdle: cfg.claimMinIdle,
		Counters:     counters,
		Logger:       logger,
	})
	if err != nil {
		return err
	}
	ingestClient, err := sink.NewClient(sink.HTTPConfig{URL: cfg.Ingest.URL, Token: cfg.ingestToken, TokenHeader: cfg.Ingest.TokenHeader, Timeout: cfg.timeout})
	if err != nil {
		return err
	}
	runner, err := sink.NewRunner(queue, ingestClient, sink.Config{
		RetryMin: cfg.retryMin,
		RetryMax: cfg.retryMax,
		Factor:   cfg.Retry.Factor,
		Logger:   logger,
		Counters: counters,
	})
	if err != nil {
		return err
	}

	events := make(chan ws.Event, cfg.Channel.Buffer)
	records := make(chan decode.Record, cfg.Channel.Buffer)
	readerCtx, stopReader := context.WithCancel(context.Background())
	defer stopReader()
	refreshDone := make(chan error, 1)
	if dependencies.sharedFills == nil && cfg.KIS.ApprovalMode == "" {
		go func() {
			if err := approval.RefreshLoop(readerCtx); err != nil {
				refreshDone <- err
			}
		}()
	}
	runnerCtx, stopRunner := context.WithCancel(context.Background())
	defer stopRunner()
	pipeline := newIngressPipeline(ctx, events, records, decoder, queue)
	readerDone := make(chan error, 1)
	runnerDone := make(chan error, 1)
	dialer := dependencies.dialer
	if dialer == nil {
		dialer = ws.NewDialer()
	}

	// The reconcile trigger runs off the fills path: Fire only spawns a
	// goroutine, and nothing it does can reach the select below.
	reconcileCtx, stopReconcile := context.WithCancel(context.Background())
	defer stopReconcile()
	reconciler, err := startReconcile(reconcileCtx, cfg, logger)
	if err != nil {
		return err
	}
	var onSubscribed, onReconnected func()
	if reconciler != nil {
		onSubscribed = func() { reconciler.Fire("startup") }
		onReconnected = func() { reconciler.Fire("reconnect") }
	}
	if futures != nil {
		trigger := onReconnected
		onReconnected = func() {
			futures.Reconnected()
			if trigger != nil {
				trigger()
			}
		}
	}
	go func() {
		defer close(events)
		if dependencies.sharedFills != nil {
			readerDone <- runAttempt(func() error {
				return dependencies.sharedFills(readerCtx, events, onSubscribed, onReconnected)
			})
			return
		}
		readerDone <- reader.New(reader.Config{
			OnSubscribed:  onSubscribed,
			OnReconnected: onReconnected,
			BookSymbols:   bookSymbols,
			OnBook:        bookEvent,
			OnSession:     onSession,
			OnQuote:       onQuote,
			OnFutures:     onFutures,
			Endpoint:      cfg.KIS.Endpoint,
			HTSID:         cfg.KIS.HTSID,
			Approval:      approvalSource,
			Dialer:        dialer,
			EventBuffer:   cfg.KIS.EventBuffer,
			Logger:        logger,
		}).Run(readerCtx, events)
	}()
	ingressDone := pipeline.start()
	go func() {
		runnerDone <- runner.Run(runnerCtx)
	}()
	// The quote lane starts after the fills pipeline and never feeds the
	// select below: its failures cannot stop fillwire.
	quotes := startQuoteLane(cfg, logger, dependencies)
	upbitRecorder := startUpbitLane(cfg.upbit, logger)
	defer upbitRecorder.halt()
	refresh := holdingsrefresh.New(ingestClient, logger)
	// Deferred first, so it runs after the lanes that use the sender stop.
	var orderDone *tossOrderDoneSender
	if cfg.tossWS.BookFinishedOrders {
		client, err := sink.NewClient(sink.HTTPConfig{URL: cfg.Ingest.URL, Token: cfg.ingestToken,
			TokenHeader: cfg.Ingest.TokenHeader, Timeout: 5 * time.Second})
		if err != nil {
			return err
		}
		orderDone = newTossOrderDoneSender(client, logger)
	}
	defer drainOrderSignals(refresh, orderDone)
	stopHoldings := cfg.holdings.start(ctx, refresh)
	defer stopHoldings()
	stopTossWS := startTossWS(ctx, cfg.tossWS, logger, refresh, orderDone)
	defer stopTossWS()
	defer quotes.halt()

	var (
		stopErr         error
		readerFinished  bool
		ingressFinished bool
		runnerFinished  bool
	)
	select {
	case <-ctx.Done():
	case stopErr = <-readerDone:
		readerFinished = true
		if stopErr == nil {
			stopErr = reader.ErrEventsClosed
		}
	case stopErr = <-ingressDone:
		ingressFinished = true
	case stopErr = <-runnerDone:
		runnerFinished = true
	case stopErr = <-refreshDone:
	}

	quotes.halt()
	quotesDeadline := time.Now().Add(quoteStopTimeout)

	// The promoted lane removes its subscriptions while the connection is
	// still open; the fills socket is closed next. Handle after this point is
	// a no-op because the lane holds no symbols.
	stopKisQuotes()
	// The same for the futures lane, which first writes its closed bars.
	stopFutures()

	// Stop the socket first. The bounded events and records channels remain
	// live until the separate drain context expires, so a received fill gets an
	// XADD opportunity even after SIGTERM has canceled the parent context.
	stopReader()
	stopRunner()
	if !readerFinished {
		if err := <-readerDone; err != nil && stopErr == nil {
			stopErr = err
		}
	}

	drainCtx, cancelDrain := context.WithTimeout(context.Background(), cfg.drainTimeout)
	pipeline.beginDrain(drainCtx)
	stopAtDrainDeadline := context.AfterFunc(drainCtx, pipeline.stop)
	if !ingressFinished {
		select {
		case err := <-ingressDone:
			ingressFinished = true
			if err != nil && !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) && stopErr == nil {
				stopErr = err
			}
		case <-drainCtx.Done():
			pipeline.stop()
			remainingEvents, remainingRecords := len(events), len(records)
			remaining := uint64(remainingEvents + remainingRecords)
			counters.AddDrainDropped(remaining)
			logger.Error("shutdown stream drain expired", "events_remaining", remainingEvents, "records_remaining", remainingRecords)
		}
	}
	stopAtDrainDeadline()
	cancelDrain()
	pipeline.stop()

	if !runnerFinished {
		select {
		case err := <-runnerDone:
			if err != nil && !errors.Is(err, context.Canceled) && stopErr == nil {
				stopErr = err
			}
		case <-time.After(cfg.timeout):
			logger.Error("ingest runner did not stop before shutdown timeout")
		}
	}
	stopReconcile()
	reconciler.Wait()
	quotes.wait(quotesDeadline, logger)
	return stopErr
}

// ingressPipeline owns decode-to-XADD work. Its worker context is rooted in
// Background rather than the process signal context: shutdown swaps XADD to a
// bounded drain context before it can be canceled.
type ingressPipeline struct {
	shutdownCtx context.Context
	workerCtx   context.Context
	stopWorker  context.CancelFunc

	mu       sync.RWMutex
	drainCtx context.Context

	events  <-chan ws.Event
	records chan decode.Record
	decoder *decode.Decoder
	queue   *stream.Queue
}

func newIngressPipeline(shutdownCtx context.Context, events <-chan ws.Event, records chan decode.Record, decoder *decode.Decoder, queue *stream.Queue) *ingressPipeline {
	workerCtx, stopWorker := context.WithCancel(context.Background())
	return &ingressPipeline{
		shutdownCtx: shutdownCtx,
		workerCtx:   workerCtx,
		stopWorker:  stopWorker,
		events:      events,
		records:     records,
		decoder:     decoder,
		queue:       queue,
	}
}

func (p *ingressPipeline) start() <-chan error {
	done := make(chan error, 1)
	go func() { done <- p.run() }()
	return done
}

func (p *ingressPipeline) beginDrain(ctx context.Context) {
	p.mu.Lock()
	p.drainCtx = ctx
	p.mu.Unlock()
}

func (p *ingressPipeline) enqueueContext() context.Context {
	p.mu.RLock()
	ctx := p.drainCtx
	p.mu.RUnlock()
	if ctx != nil {
		return ctx
	}
	return p.workerCtx
}

func (p *ingressPipeline) stop() { p.stopWorker() }

func (p *ingressPipeline) run() error {
	if p.shutdownCtx == nil || p.decoder == nil || p.queue == nil {
		return errors.New("ingress: pipeline dependencies are required")
	}
	decoderDone := make(chan struct{})
	go func() {
		defer close(decoderDone)
		defer close(p.records)
		for {
			if p.workerCtx.Err() != nil {
				return
			}
			select {
			case <-p.workerCtx.Done():
				return
			case event, open := <-p.events:
				if !open {
					return
				}
				record, ok := p.decoder.Decode(event)
				if !ok {
					continue
				}
				if !sendRecord(p.workerCtx, p.records, record) {
					return
				}
			}
		}
	}()

	defer p.stop()
	for {
		if p.workerCtx.Err() != nil {
			<-decoderDone
			return p.workerCtx.Err()
		}
		select {
		case <-p.workerCtx.Done():
			<-decoderDone
			return p.workerCtx.Err()
		case record, open := <-p.records:
			if !open {
				<-decoderDone
				return nil
			}
			enqueueCtx := p.enqueueContext()
			if _, err := p.queue.Enqueue(enqueueCtx, record); err != nil {
				p.stop()
				<-decoderDone
				if enqueueCtx.Err() != nil {
					return enqueueCtx.Err()
				}
				return fmt.Errorf("ingress: XADD: %w", err)
			}
		}
	}
}

func sendRecord(ctx context.Context, records chan<- decode.Record, record decode.Record) bool {
	if ctx.Err() != nil {
		return false
	}
	select {
	case records <- record:
		return true
	case <-ctx.Done():
		return false
	}
}

func safeRuntimeError(err error) string {
	text := err.Error()
	if containsSensitiveURL(text) {
		return "redacted startup or transport failure"
	}
	return text
}

func containsSensitiveURL(text string) bool {
	for index := 0; index+2 < len(text); index++ {
		if text[index:index+3] == "://" {
			return true
		}
	}
	return false
}
