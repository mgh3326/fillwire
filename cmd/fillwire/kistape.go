package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/mgh3326/fillwire/internal/gokis/kis/ws"
	"github.com/mgh3326/fillwire/internal/kisfutures"
	"github.com/mgh3326/fillwire/internal/kisquote"
	"github.com/mgh3326/fillwire/internal/kistape"
	"github.com/mgh3326/fillwire/internal/krauction"
	"github.com/mgh3326/fillwire/internal/krcandles"
	"github.com/mgh3326/fillwire/internal/krminutews"
	"github.com/mgh3326/fillwire/internal/marketminute"
	"github.com/mgh3326/fillwire/internal/ratebudget"
	"github.com/mgh3326/fillwire/internal/reader"
	"github.com/mgh3326/fillwire/internal/recording"
	"github.com/pelletier/go-toml/v2"
	"github.com/redis/go-redis/v9"
)

// kisTapeLimitMax bounds registration_limit. KIS's numeric per-key realtime
// registration cap is [unverified]; the operator must set the value, and the
// table refuses anything above the conservative bound.
const kisTapeLimitMax = 40

// kisTapeFileConfig is the [kis_book_tape] table, decoded strictly: an
// unknown key (for example a credential) rejects the lane.
type kisTapeFileConfig struct {
	Enabled           bool    `toml:"enabled"`
	RegistrationLimit int     `toml:"registration_limit"`
	TargetsFile       string  `toml:"targets_file"`
	TargetsURL        string  `toml:"targets_url"`
	RefreshInterval   *string `toml:"refresh_interval"`
	TokenEnv          string  `toml:"token_env"`
	TokenHeader       string  `toml:"token_header"`
	USVenuesFile      string  `toml:"us_venues_file"`
	Directory         string  `toml:"directory"`
	RedisMirror       bool    `toml:"redis_mirror"`
	MaxLen            int64   `toml:"max_len"`
	Buffer            int     `toml:"buffer"`
	NXTCalendar       string  `toml:"nxt_calendar"`
}

// kisTapeSettings is the resolved book-and-trade recorder. When err is set
// the operator enabled it but the settings were rejected; the module fails
// with a configuration error and the other lanes run unchanged.
type kisTapeSettings struct {
	enabled         bool
	err             error
	limit           int
	targetsFile     string
	targetsURL      string
	refreshInterval time.Duration
	tokenEnv        string
	tokenHeader     string
	usVenuesFile    string
	directory       string
	redisMirror     bool
	maxLen          int64
	buffer          int
	nxtCalendar     string
	minuteBars      minuteBarSettings
	// minuteBarsErr rejects only the optional minute writer: the recorder
	// and the shared budget keep running, and the writer stays off.
	minuteBarsErr error
	auction       auctionSettings
	// auctionErr rejects only the optional auction writer, the same way.
	auctionErr error
}

type nxtCalendarStatus struct {
	mu      sync.Mutex
	last    map[string]string
	started map[string]bool
}

var processNXTCalendarStatus = &nxtCalendarStatus{}

// resolveKisTapeSettings never fails the other lanes' configuration.
func resolveKisTapeSettings(contents []byte) kisTapeSettings {
	reject := func(reason string) kisTapeSettings {
		return kisTapeSettings{enabled: true, err: errors.New("kis_book_tape: " + reason)}
	}
	var document map[string]any
	if err := toml.Unmarshal(contents, &document); err != nil {
		return kisTapeSettings{}
	}
	rawTable, present := document["kis_book_tape"]
	if !present {
		return kisTapeSettings{}
	}
	table, ok := rawTable.(map[string]any)
	if !ok {
		return reject("[kis_book_tape] is not a table")
	}
	switch enabled := table["enabled"].(type) {
	case nil:
		return kisTapeSettings{}
	case bool:
		if !enabled {
			return kisTapeSettings{}
		}
	default:
		return reject("enabled must be true or false")
	}
	// The optional minute writer's keys are split off and decoded on their
	// own (kisminutebars.go), so even a wrongly typed minute_bars key only
	// turns the minute writer off; the recorder's keys stay strict.
	minuteTable := splitMinuteBarKeys(table)
	auctionTable := splitAuctionKeys(table)
	encoded, err := toml.Marshal(table)
	if err != nil {
		return reject("invalid [kis_book_tape] table")
	}
	var f kisTapeFileConfig
	decoder := toml.NewDecoder(bytes.NewReader(encoded))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&f); err != nil {
		return reject("invalid or unknown [kis_book_tape] key")
	}
	settings := kisTapeSettings{enabled: true}
	if f.RegistrationLimit < 1 || f.RegistrationLimit > kisTapeLimitMax {
		return reject("registration_limit is required and must be 1..40 (the KIS per-key cap is unverified)")
	}
	settings.limit = f.RegistrationLimit
	settings.targetsFile = strings.TrimSpace(f.TargetsFile)
	settings.targetsURL = strings.TrimSpace(f.TargetsURL)
	if (settings.targetsFile == "") == (settings.targetsURL == "") {
		return reject("exactly one of targets_file or targets_url is required")
	}
	settings.directory = strings.TrimSpace(f.Directory)
	if settings.directory == "" {
		return reject("directory is required")
	}
	if settings.targetsURL != "" {
		settings.refreshInterval = 5 * time.Minute
		if f.RefreshInterval != nil {
			interval, err := time.ParseDuration(*f.RefreshInterval)
			if err != nil || interval < time.Minute {
				return reject("refresh_interval must be a duration of at least 1m")
			}
			settings.refreshInterval = interval
		}
		settings.tokenEnv = strings.TrimSpace(f.TokenEnv)
		if settings.tokenEnv == "" {
			return reject("token_env is required with targets_url (the research-minutes ingest token's environment variable name)")
		}
		if os.Getenv(settings.tokenEnv) == "" {
			return reject("required environment variable " + settings.tokenEnv + " is unset")
		}
		settings.tokenHeader = strings.TrimSpace(f.TokenHeader)
		if settings.tokenHeader == "" {
			settings.tokenHeader = kistape.DefaultTargetsTokenHeader
		}
		settings.usVenuesFile = strings.TrimSpace(f.USVenuesFile)
	} else if f.RefreshInterval != nil {
		return reject("refresh_interval applies only with targets_url")
	} else if f.TokenEnv != "" || f.TokenHeader != "" || f.USVenuesFile != "" {
		return reject("token_env, token_header and us_venues_file apply only with targets_url")
	}
	settings.redisMirror = f.RedisMirror
	settings.maxLen = f.MaxLen
	if settings.maxLen == 0 {
		settings.maxLen = kistape.DefaultMaxLen
	}
	if settings.maxLen <= 0 {
		return reject("max_len must be positive")
	}
	settings.buffer = f.Buffer
	if settings.buffer == 0 {
		settings.buffer = kistape.DefaultBuffer
	}
	if settings.buffer <= 0 {
		return reject("buffer must be positive")
	}
	settings.nxtCalendar = strings.TrimSpace(f.NXTCalendar)
	minuteBars, err := resolveMinuteBarSettings(minuteTable)
	if err != nil {
		settings.minuteBarsErr = errors.New("kis_book_tape: " + err.Error())
		settings.minuteBars = minuteBarSettings{mode: krcandles.ModeOff}
	} else {
		settings.minuteBars = minuteBars
	}
	auction, err := resolveAuctionSettings(auctionTable)
	if err != nil {
		settings.auctionErr = errors.New("kis_book_tape: " + err.Error())
		settings.auction = auctionSettings{mode: krcandles.ModeOff}
	} else {
		settings.auction = auction
	}
	return settings
}

func loadNXTCalendar(path string) (*marketminute.Calendar, error) {
	if path == "" {
		return nil, nil
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	return marketminute.LoadCalendar(data)
}

func logNXTCalendarStatus(path string, calendarErr error, logger *slog.Logger) {
	processNXTCalendarStatus.log(path, calendarErr, logger)
}

// newKISTapeLane builds the recorder's lane. It is a seam: a test replaces it
// to see the config runKISTape hands over, without a KIS session.
var newKISTapeLane = kistape.New

func nxtCalendarForKISTape(path string, logger *slog.Logger) *marketminute.Calendar {
	calendar, err := loadNXTCalendar(path)
	logNXTCalendarStatus(path, err, logger)
	return calendar
}

func kistapeLaneConfig(settings kisTapeSettings, targets []kistape.Target, fetchTargets func(context.Context) ([]kistape.Target, error),
	session string, slots *ratebudget.Slots, sink *recording.Sink, mirror redis.Cmdable, logger *slog.Logger,
	calendar *marketminute.Calendar) kistape.Config {
	return kistape.Config{
		Targets:                 targets,
		FetchTargets:            fetchTargets,
		RefreshInterval:         settings.refreshInterval,
		Slots:                   slots,
		Session:                 session,
		Sink:                    sink,
		Redis:                   mirror,
		MaxLen:                  settings.maxLen,
		Buffer:                  settings.buffer,
		Logger:                  logger,
		Calendar:                calendar,
		PreserveAfternoonTrades: settings.minuteBars.mode != krcandles.ModeOff,
	}
}

func (s *nxtCalendarStatus) log(path string, calendarErr error, logger *slog.Logger) {
	if path == "" {
		s.mu.Lock()
		if s.started == nil {
			s.started = make(map[string]bool)
		}
		first := !s.started[""]
		s.started[""] = true
		s.mu.Unlock()
		if first {
			logger.Info("NXT 기록 달력이 설정되지 않아 휴장일을 알 수 없습니다")
		}
		return
	}
	state := "success"
	if calendarErr != nil {
		state = "error:" + calendarErr.Error()
	}
	s.mu.Lock()
	if s.last == nil {
		s.last = make(map[string]string)
	}
	previous, seen := s.last[path]
	if seen && previous == state {
		s.mu.Unlock()
		return
	}
	s.last[path] = state
	s.mu.Unlock()
	if calendarErr != nil {
		logger.Error("NXT 기록 달력을 읽지 못해 요일 규칙으로 계속합니다", "error", calendarErr.Error())
	} else {
		logger.Info("NXT 기록 달력을 사용합니다", "path", path)
	}
}

// sessionBudget is the shared KIS session subscription budget. It exists only
// when the book-and-trade recorder is enabled: the recorder's
// registration_limit sizes it, the fixed consumers reserve first (the fills
// and books registrations, the safety margin, and the futures lane's eight
// fixed slots when that lane will run on a live endpoint), and the quote,
// futures and tape lanes then share one accounting so the recorder can never
// evict or starve an existing subscription. err records why the budget could
// not be built; the tape module then fails while the other lanes budget alone
// as before.
type sessionBudget struct {
	slots *ratebudget.Slots
	limit int
	mu    sync.Mutex
	err   error
}

// sharedSessionBudget builds the budget the tape module and the other KIS
// lanes share. Every registration the existing lanes need is reserved here,
// before the supervisor starts any lane concurrently: a later Reserve by the
// futures lane hits the already-held ids instead of demoting a live tape or
// promoted entry mid-startup, and a tape configuration that cannot start
// never starves the other lanes. It returns nil when the recorder is disabled
// or its settings are rejected; the other lanes then budget alone as before.
func sharedSessionBudget(contents []byte, tape, books, futures bool, endpoint string) *sessionBudget {
	if !tape {
		return nil
	}
	settings := resolveKisTapeSettings(contents)
	if !settings.enabled || settings.err != nil {
		return nil
	}
	if settings.targetsFile != "" {
		// A target source the recorder can never read must not shrink the
		// other lanes' registrations: without the budget they budget alone,
		// exactly as when the recorder is disabled.
		if _, err := kistape.LoadTargetsFile(settings.targetsFile); err != nil {
			return &sessionBudget{err: err}
		}
	}
	slots, err := ratebudget.NewSlots(settings.limit)
	if err != nil {
		return &sessionBudget{err: err}
	}
	fixed := []string{"fills"}
	if books {
		fixed = append(fixed, "books")
	}
	if err := kisquote.ReserveSession(slots, fixed); err != nil {
		return &sessionBudget{err: fmt.Errorf("kis_book_tape: registration_limit %d leaves no room for the fixed session reservations: %w", settings.limit, err)}
	}
	// The futures lane runs on the live endpoint only; its eight fixed
	// reservations are held here so its own Reserve pass is a no-op rather
	// than a demotion of entries the tape already admitted.
	if futures && endpoint == "live" {
		for i := 1; i <= kisfutures.Registrations; i++ {
			id := "futures-" + strconv.Itoa(i)
			if demoted, err := slots.Reserve(id, 0); err != nil || demoted != "" {
				return &sessionBudget{err: fmt.Errorf("kis_book_tape: registration_limit %d leaves no room for the %d futures reservations", settings.limit, kisfutures.Registrations)}
			}
		}
	}
	return &sessionBudget{slots: slots, limit: settings.limit}
}

// fail marks the shared budget dead: the recorder can no longer run, so the
// cap stops applying to the other lanes and they budget alone as before.
func (b *sessionBudget) fail(err error) {
	if b == nil {
		return
	}
	b.mu.Lock()
	b.err = err
	b.mu.Unlock()
}

func (b *sessionBudget) slotsOrNil() *ratebudget.Slots {
	if b == nil {
		return nil
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.err != nil {
		return nil
	}
	return b.slots
}

// tapeMirror builds the optional Redis mirror client. Disabled means a nil
// interface — never a typed nil *redis.Client, which a redis.Cmdable would
// report as non-nil and dereference.
func tapeMirror(enabled bool, rawURL string) (redis.Cmdable, func(), error) {
	nop := func() {}
	if !enabled {
		return nil, nop, nil
	}
	if err := validateRedisURL(rawURL); err != nil {
		return nil, nop, err
	}
	options, err := redis.ParseURL(rawURL)
	if err != nil {
		return nil, nop, errors.New("kis_book_tape: invalid Redis URL")
	}
	options.PoolSize = kisQuoteRedisPoolSize
	options.ReadTimeout = kisQuoteRedisTimeout
	options.WriteTimeout = kisQuoteRedisTimeout
	options.DialTimeout = kisQuoteRedisTimeout
	client := redis.NewClient(options)
	return client, func() { client.Close() }, nil
}

// runKISTape runs the book-and-trade recorder module. It shares the session
// the KIS modules already own and subscribes only inside the budget; the
// approval key comes only from the session's existing gatewayd/cache path —
// this module never issues a token.
func runKISTape(ctx context.Context, contents []byte, h *kisHub, logger *slog.Logger, budget *sessionBudget, ready func()) error {
	var input struct {
		KIS   kisSettings   `toml:"kis"`
		Redis redisSettings `toml:"redis"`
	}
	if err := toml.Unmarshal(contents, &input); err != nil {
		return errors.Join(reader.ErrApprovalConfig, errors.New("invalid KIS tape settings"))
	}
	settings := resolveKisTapeSettings(contents)
	if !settings.enabled {
		return errors.New("KIS 기록 모듈이 비활성화된 채 호출되었습니다")
	}
	if settings.err != nil {
		budget.fail(settings.err)
		return errors.Join(reader.ErrApprovalConfig, settings.err)
	}
	nxtCalendar := nxtCalendarForKISTape(settings.nxtCalendar, logger)
	// The recorder runs only inside the shared budget: without it its
	// subscriptions would escape the one accounting the other lanes use.
	if budget == nil || budget.slotsOrNil() == nil {
		err := errors.New("kis_book_tape: shared subscription budget unavailable")
		if budget != nil {
			budget.mu.Lock()
			if budget.err != nil {
				err = budget.err
			}
			budget.mu.Unlock()
		}
		budget.fail(err)
		return errors.Join(reader.ErrApprovalConfig, err)
	}
	var targets []kistape.Target
	var fetchTargets func(context.Context) ([]kistape.Target, error)
	var err error
	if settings.targetsFile != "" {
		targets, err = kistape.LoadTargetsFile(settings.targetsFile)
		if err != nil {
			budget.fail(err)
			return errors.Join(reader.ErrApprovalConfig, err)
		}
	} else {
		var usVenues map[string]string
		if settings.usVenuesFile != "" {
			usVenues, err = kistape.LoadUSVenues(settings.usVenuesFile)
			if err != nil {
				budget.fail(err)
				return errors.Join(reader.ErrApprovalConfig, err)
			}
		}
		token := os.Getenv(settings.tokenEnv)
		fetchTargets = func(ctx context.Context) ([]kistape.Target, error) {
			return kistape.FetchTargets(ctx, nil, settings.targetsURL, settings.tokenHeader, token, usVenues,
				func(msg string, kv ...any) { logger.Warn(msg, kv...) })
		}
		targets, err = fetchTargets(ctx)
		if err != nil {
			// A malformed response is a configuration failure; a transport or
			// upstream failure stays retriable so the supervisor retries.
			if errors.Is(err, kistape.ErrTargetsInvalid) {
				budget.fail(err)
				return errors.Join(reader.ErrApprovalConfig, err)
			}
			return err
		}
	}
	sink, err := recording.NewSink(settings.directory, kistape.StreamBook, kistape.StreamTrade)
	if err != nil {
		budget.fail(err)
		return errors.Join(reader.ErrApprovalConfig, err)
	}
	defer sink.Close()
	mirror, closeMirror, err := tapeMirror(settings.redisMirror, input.Redis.URL)
	if err != nil {
		budget.fail(err)
		return errors.Join(reader.ErrApprovalConfig, err)
	}
	defer closeMirror()
	lane, err := newKISTapeLane(kistapeLaneConfig(settings, targets, fetchTargets, input.KIS.Endpoint,
		budget.slots, sink, mirror, logger, nxtCalendar))
	if err != nil {
		return errors.Join(reader.ErrApprovalConfig, err)
	}
	defer lane.Close()
	handle, reconnected := lane.Handle, lane.Reconnected
	var bars *krminutews.Aggregator
	if settings.minuteBarsErr != nil {
		logger.Error("KR 웹소켓 분봉 설정이 잘못되어 끈 채로 기록기를 계속합니다", "error", settings.minuteBarsErr.Error())
	}
	if settings.minuteBars.mode != krcandles.ModeOff {
		built, closeBars, err := newMinuteBars(ctx, settings.minuteBars, targets, logger)
		if err != nil {
			// The minute bars are an add-on: their failure (a wrong role, an
			// unreadable calendar, an unreachable database) must not stop the
			// book and trade recording or change the shared budget. They stay
			// off until the module restarts; REST covers the minutes.
			var config minuteBarsConfigError
			logger.Error("KR 웹소켓 분봉을 시작하지 못해 끈 채로 기록기를 계속합니다",
				"configuration", errors.As(err, &config), "error", err.Error())
		} else {
			bars = built
			defer closeBars()
		}
	}
	if bars != nil {
		barsCtx, stopBars := context.WithCancel(ctx)
		barsDone := make(chan struct{})
		go func() {
			defer close(barsDone)
			_ = bars.Run(barsCtx)
		}()
		// Stop the writer before closeBars releases its file or pool.
		defer func() {
			stopBars()
			<-barsDone
		}()
		handle = func(event ws.Event) {
			lane.Handle(event)
			bars.Handle(event.TR, event.Raw, event.ReceivedAt)
		}
		reconnected = func() {
			lane.Reconnected()
			bars.Reconnected()
		}
	}
	// The auction writer (hk 7544) is an add-on like the minute bars: its
	// failure leaves the recorder and the shared budget unchanged.
	var auction *krauction.Collector
	if settings.auctionErr != nil {
		logger.Error("KIS 예상체결 기록 설정이 잘못되어 끈 채로 기록기를 계속합니다", "error", settings.auctionErr.Error())
	}
	if settings.auction.mode != krcandles.ModeOff {
		built, closeAuction, err := newAuction(ctx, settings.auction, targets, budget.slots, logger)
		if err != nil {
			var config auctionConfigError
			logger.Error("KIS 예상체결 기록을 시작하지 못해 끈 채로 기록기를 계속합니다",
				"configuration", errors.As(err, &config), "error", err.Error())
		} else {
			auction = built
			defer closeAuction()
			recorded, recordedReconnect := handle, reconnected
			handle = func(event ws.Event) {
				recorded(event)
				auction.Handle(event)
			}
			// After a reconnect go-kis has restored its list; the collector
			// sweeps registrations the restore may have revived.
			reconnected = func() {
				recordedReconnect()
				auction.Reconnected()
			}
		}
	}
	session, err := h.wait(ctx)
	if err != nil {
		return err
	}
	session.mu.Lock()
	session.tape, session.tapeReconnect = handle, reconnected
	session.mu.Unlock()
	defer func() {
		session.mu.Lock()
		session.tape, session.tapeReconnect = nil, nil
		session.mu.Unlock()
	}()
	attached := lane.Attach(ctx, session)
	if attached.Admitted == 0 {
		if attached.Refused > 0 && attached.Failed == 0 {
			err := fmt.Errorf(
				"kis_book_tape: every registration was refused; registration_limit %d leaves no room for the targets", settings.limit)
			budget.fail(err)
			return errors.Join(reader.ErrApprovalConfig, err)
		}
		return fmt.Errorf("kis_book_tape: no subscription succeeded (%d refused, %d failed)", attached.Refused, attached.Failed)
	}
	if attached.Failed > 0 || attached.Refused > 0 {
		logger.Warn("KIS 기록 일부 구독이 시작되지 않았습니다", "admitted", attached.Admitted,
			"refused", attached.Refused, "failed", attached.Failed)
	}
	if auction != nil {
		// Started after the recorder's own registrations, so the recorder
		// keeps its place in the budget. Run removes its registrations on
		// return; the deferred wait runs before closeAuction releases the
		// shadow file or the pool.
		auctionCtx, stopAuction := context.WithCancel(ctx)
		auctionDone := make(chan struct{})
		go func() {
			defer close(auctionDone)
			if err := auction.Run(auctionCtx, session); err != nil {
				logger.Error("KIS 예상체결 기록이 멈췄습니다", "error", err.Error())
			}
		}()
		defer func() {
			stopAuction()
			<-auctionDone
		}()
	}
	ready()
	return session.wait(ctx)
}
