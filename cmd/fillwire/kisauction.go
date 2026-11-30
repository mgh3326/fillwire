package main

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"os"
	"strings"

	"github.com/mgh3326/fillwire/internal/kistape"
	"github.com/mgh3326/fillwire/internal/krauction"
	"github.com/mgh3326/fillwire/internal/krcandles"
	"github.com/mgh3326/fillwire/internal/marketminute"
	"github.com/mgh3326/fillwire/internal/ratebudget"
	"github.com/pelletier/go-toml/v2"
)

// auctionSettings are the [kis_book_tape] auction_* keys (hk 7544): KIS
// expected executions during the KRX auctions, written to
// research.kr_auction_observations. Off unless auction names a mode.
type auctionSettings struct {
	mode          krcandles.Mode
	out           string
	dsnEnv        string
	role          string
	calendar      string
	registrations int
}

// auctionFileConfig is the auction_* subset of [kis_book_tape], decoded
// strictly on its own.
type auctionFileConfig struct {
	Auction              string `toml:"auction"`
	AuctionOut           string `toml:"auction_out"`
	AuctionDSNEnv        string `toml:"auction_dsn_env"`
	AuctionRole          string `toml:"auction_role"`
	AuctionCalendar      string `toml:"auction_calendar"`
	AuctionRegistrations int    `toml:"auction_registrations"`
}

// splitAuctionKeys removes every auction key from the tape table and returns
// them as their own table.
func splitAuctionKeys(table map[string]any) map[string]any {
	auction := map[string]any{}
	for key, value := range table {
		if key == "auction" || strings.HasPrefix(key, "auction_") {
			auction[key] = value
			delete(table, key)
		}
	}
	return auction
}

// resolveAuctionSettings decodes and validates the keys without touching
// files or the network. Any error is the auction writer's only.
func resolveAuctionSettings(table map[string]any) (auctionSettings, error) {
	var f auctionFileConfig
	encoded, err := toml.Marshal(table)
	if err != nil {
		return auctionSettings{}, errors.New("invalid auction keys")
	}
	decoder := toml.NewDecoder(bytes.NewReader(encoded))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&f); err != nil {
		return auctionSettings{}, errors.New("invalid or unknown auction key (auction, auction_out, auction_dsn_env, auction_role and auction_calendar are strings; auction_registrations is an integer)")
	}
	mode, err := krcandles.ParseMode(strings.TrimSpace(f.Auction))
	if err != nil {
		return auctionSettings{}, errors.New("auction must be off, dry, shadow or write")
	}
	settings := auctionSettings{
		mode:          mode,
		out:           strings.TrimSpace(f.AuctionOut),
		dsnEnv:        strings.TrimSpace(f.AuctionDSNEnv),
		role:          strings.TrimSpace(f.AuctionRole),
		calendar:      strings.TrimSpace(f.AuctionCalendar),
		registrations: f.AuctionRegistrations,
	}
	if mode == krcandles.ModeOff {
		if settings.out != "" || settings.dsnEnv != "" || settings.role != "" || settings.calendar != "" || settings.registrations != 0 {
			return auctionSettings{}, errors.New("auction_* keys need auction set to dry, shadow or write")
		}
		return settings, nil
	}
	if settings.role == "" {
		settings.role = krcandles.DefaultRole
	}
	if settings.calendar == "" {
		return auctionSettings{}, errors.New("auction needs auction_calendar (the market-tap calendar file)")
	}
	if settings.registrations < 1 || settings.registrations > krauction.MaxRegistrations {
		return auctionSettings{}, errors.New("auction_registrations is required and must be 1..40 (the registrations one auction window may add to the shared session budget)")
	}
	if (mode == krcandles.ModeShadow) != (settings.out != "") {
		return auctionSettings{}, errors.New("auction_out is required with, and only with, auction = \"shadow\"")
	}
	// dry and shadow may name a DSN too: then preferred shares and NXT feeds
	// are planned from public.kr_symbol_universe, as in write mode.
	if mode == krcandles.ModeWrite && settings.dsnEnv == "" {
		return auctionSettings{}, errors.New("auction_dsn_env is required with auction = \"write\"")
	}
	if settings.dsnEnv != "" && os.Getenv(settings.dsnEnv) == "" {
		return auctionSettings{}, errors.New("required environment variable " + settings.dsnEnv + " is unset")
	}
	return settings, nil
}

// auctionConfigError marks a failure the supervisor must not retry.
type auctionConfigError struct{ error }

// auctionTargets returns the tape's KR targets in order: the hk 7492 KR list
// the recorder already subscribes.
func auctionTargets(targets []kistape.Target) []string {
	var out []string
	seen := map[string]bool{}
	for _, target := range targets {
		if target.Market == kistape.MarketKR && target.Venue == krcandles.VenueKRX && !seen[target.Symbol] {
			seen[target.Symbol] = true
			out = append(out, target.Symbol)
		}
	}
	return out
}

// newAuction builds the collector for the tape's KR targets on the shared
// budget. The returned close releases the shadow file or the pool; call it
// only after the collector's Run returned.
func newAuction(ctx context.Context, settings auctionSettings, targets []kistape.Target, slots *ratebudget.Slots, logger *slog.Logger) (*krauction.Collector, func(), error) {
	nop := func() {}
	data, err := os.ReadFile(settings.calendar)
	if err != nil {
		return nil, nop, auctionConfigError{errors.New("kis_book_tape: auction_calendar unreadable")}
	}
	calendar, err := marketminute.LoadCalendar(data)
	if err != nil {
		return nil, nop, auctionConfigError{err}
	}
	symbols := auctionTargets(targets)
	if len(symbols) == 0 {
		return nil, nop, auctionConfigError{errors.New("kis_book_tape: auction needs KR targets")}
	}
	var pool *krcandles.Pool
	if settings.dsnEnv != "" {
		pool, err = krcandles.OpenPool(ctx, os.Getenv(settings.dsnEnv), settings.role)
		if err != nil {
			if errors.Is(err, krcandles.ErrRole) {
				return nil, nop, auctionConfigError{err}
			}
			return nil, nop, err
		}
	}
	closeAll := func() {
		if pool != nil {
			pool.Close()
		}
	}
	var writer krauction.Writer
	switch settings.mode {
	case krcandles.ModeDry:
		writer = krauction.DryWriter{}
	case krcandles.ModeShadow:
		// A file the service may append to but not read cannot show its
		// last byte: assume a torn line, which costs at most one blank line.
		torn, err := krauction.EndsTorn(settings.out)
		if err != nil {
			torn = true
		}
		file, err := os.OpenFile(settings.out, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
		if err != nil {
			closeAll()
			return nil, nop, auctionConfigError{errors.New("kis_book_tape: auction_out is not writable")}
		}
		shadow := krauction.NewShadowWriter(file)
		if torn {
			// A previous process stopped mid-line: start on a new line.
			shadow.StartOnNewLine()
		}
		writer = shadow
		closePool := closeAll
		closeAll = func() {
			file.Close()
			closePool()
		}
	case krcandles.ModeWrite:
		pg, err := krauction.NewPGWriter(pool)
		if err != nil {
			closeAll()
			return nil, nop, auctionConfigError{err}
		}
		writer = pg
	default:
		closeAll()
		return nil, nop, auctionConfigError{errors.New("kis_book_tape: auction mode")}
	}
	var universe krauction.Universe
	if pool != nil {
		universe = krauction.PoolUniverse{Pool: pool}
	}
	collector, err := krauction.New(krauction.Config{
		Targets:  symbols,
		Universe: universe,
		Slots:    slots,
		Limit:    settings.registrations,
		Calendar: calendar,
		Writer:   writer,
		Logger:   logger,
	})
	if err != nil {
		closeAll()
		return nil, nop, auctionConfigError{err}
	}
	return collector, closeAll, nil
}
