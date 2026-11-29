package main

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"

	"github.com/mgh3326/fillwire/internal/kisquote"
	"github.com/mgh3326/fillwire/internal/kistape"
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
	Enabled           bool   `toml:"enabled"`
	RegistrationLimit int    `toml:"registration_limit"`
	TargetsFile       string `toml:"targets_file"`
	TargetsURL        string `toml:"targets_url"`
	Directory         string `toml:"directory"`
	RedisMirror       bool   `toml:"redis_mirror"`
	MaxLen            int64  `toml:"max_len"`
	Buffer            int    `toml:"buffer"`
}

// kisTapeSettings is the resolved book-and-trade recorder. When err is set
// the operator enabled it but the settings were rejected; the module fails
// with a configuration error and the other lanes run unchanged.
type kisTapeSettings struct {
	enabled     bool
	err         error
	limit       int
	targetsFile string
	targetsURL  string
	directory   string
	redisMirror bool
	maxLen      int64
	buffer      int
}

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
	return settings
}

// sessionBudget is the shared KIS session subscription budget. It exists only
// when the book-and-trade recorder is enabled: the recorder's
// registration_limit sizes it, the fixed consumers reserve first, and the
// quote, futures and tape lanes then share one accounting so the recorder can
// never evict or starve an existing subscription.
type sessionBudget struct {
	slots *ratebudget.Slots
	limit int
}

// sharedSessionBudget builds the budget the tape module and the other KIS
// lanes share. It returns nil when the recorder is disabled or its settings
// are rejected; the other lanes then budget alone as before.
func sharedSessionBudget(contents []byte, tape, books bool) *sessionBudget {
	if !tape {
		return nil
	}
	settings := resolveKisTapeSettings(contents)
	if !settings.enabled || settings.err != nil {
		return nil
	}
	slots, err := ratebudget.NewSlots(settings.limit)
	if err != nil {
		return nil
	}
	fixed := []string{"fills"}
	if books {
		fixed = append(fixed, "books")
	}
	if err := kisquote.ReserveSession(slots, fixed); err != nil {
		return nil
	}
	return &sessionBudget{slots: slots, limit: settings.limit}
}

func (b *sessionBudget) slotsOrNil() *ratebudget.Slots {
	if b == nil {
		return nil
	}
	return b.slots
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
		return errors.Join(reader.ErrApprovalConfig, settings.err)
	}
	var targets []kistape.Target
	var err error
	if settings.targetsFile != "" {
		targets, err = kistape.LoadTargetsFile(settings.targetsFile)
	} else {
		targets, err = kistape.FetchTargets(ctx, nil, settings.targetsURL)
	}
	if err != nil {
		return errors.Join(reader.ErrApprovalConfig, err)
	}
	slots := budget.slotsOrNil()
	if slots == nil {
		// The shared budget was not built (for example a direct call); the
		// lane still accounts for the fixed consumers so it can never evict
		// or starve an existing subscription.
		var input2 struct {
			Books struct {
				Enabled bool `toml:"enabled"`
			} `toml:"books"`
		}
		_ = toml.Unmarshal(contents, &input2)
		slots, err = ratebudget.NewSlots(settings.limit)
		if err == nil {
			fixed := []string{"fills"}
			if input2.Books.Enabled {
				fixed = append(fixed, "books")
			}
			err = kisquote.ReserveSession(slots, fixed)
		}
		if err != nil {
			return errors.Join(reader.ErrApprovalConfig, err)
		}
	}
	sink, err := recording.NewSink(settings.directory, kistape.StreamBook, kistape.StreamTrade)
	if err != nil {
		return errors.Join(reader.ErrApprovalConfig, err)
	}
	defer sink.Close()
	var mirror *redis.Client
	if settings.redisMirror {
		if err := validateRedisURL(input.Redis.URL); err != nil {
			return errors.Join(reader.ErrApprovalConfig, err)
		}
		options, err := redis.ParseURL(input.Redis.URL)
		if err != nil {
			return errors.Join(reader.ErrApprovalConfig, errors.New("kis_book_tape: invalid Redis URL"))
		}
		options.PoolSize = kisQuoteRedisPoolSize
		options.ReadTimeout = kisQuoteRedisTimeout
		options.WriteTimeout = kisQuoteRedisTimeout
		options.DialTimeout = kisQuoteRedisTimeout
		mirror = redis.NewClient(options)
		defer mirror.Close()
	}
	lane, err := kistape.New(kistape.Config{
		Targets: targets,
		Slots:   slots,
		Session: input.KIS.Endpoint,
		Sink:    sink,
		Redis:   mirror,
		MaxLen:  settings.maxLen,
		Buffer:  settings.buffer,
		Logger:  logger,
	})
	if err != nil {
		return errors.Join(reader.ErrApprovalConfig, err)
	}
	defer lane.Close()
	session, err := h.wait(ctx)
	if err != nil {
		return err
	}
	session.mu.Lock()
	session.tape, session.tapeReconnect = lane.Handle, lane.Reconnected
	session.mu.Unlock()
	defer func() {
		session.mu.Lock()
		session.tape, session.tapeReconnect = nil, nil
		session.mu.Unlock()
	}()
	lane.Attach(ctx, session)
	ready()
	return session.wait(ctx)
}
