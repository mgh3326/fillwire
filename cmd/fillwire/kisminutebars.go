package main

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"os"
	"strings"

	"github.com/mgh3326/fillwire/internal/kistape"
	"github.com/mgh3326/fillwire/internal/krcandles"
	"github.com/mgh3326/fillwire/internal/krminutews"
	"github.com/mgh3326/fillwire/internal/marketminute"
	"github.com/mgh3326/fillwire/internal/minutepg"
	"github.com/pelletier/go-toml/v2"
)

// minuteBarSettings are the [kis_book_tape] minute_bars_* keys (hk 7492):
// closed KRX bars built from the tape's H0STCNT0 feed and written to
// public.kr_candles_1m. Off unless minute_bars names a mode.
type minuteBarSettings struct {
	mode     krcandles.Mode
	out      string
	dsnEnv   string
	role     string
	calendar string
}

// minuteBarsFileConfig is the minute_bars_* subset of [kis_book_tape],
// decoded strictly on its own.
type minuteBarsFileConfig struct {
	MinuteBars         string `toml:"minute_bars"`
	MinuteBarsOut      string `toml:"minute_bars_out"`
	MinuteBarsDSNEnv   string `toml:"minute_bars_dsn_env"`
	MinuteBarsRole     string `toml:"minute_bars_role"`
	MinuteBarsCalendar string `toml:"minute_bars_calendar"`
}

// splitMinuteBarKeys removes every minute_bars key from the tape table and
// returns them as their own table.
func splitMinuteBarKeys(table map[string]any) map[string]any {
	minute := map[string]any{}
	for key, value := range table {
		if key == "minute_bars" || strings.HasPrefix(key, "minute_bars_") {
			minute[key] = value
			delete(table, key)
		}
	}
	return minute
}

// resolveMinuteBarSettings decodes and validates the keys without touching
// files or the network. A wrong type or an unknown minute_bars_* key is an
// error of the minute writer only.
func resolveMinuteBarSettings(table map[string]any) (minuteBarSettings, error) {
	var f minuteBarsFileConfig
	encoded, err := toml.Marshal(table)
	if err != nil {
		return minuteBarSettings{}, errors.New("invalid minute_bars keys")
	}
	decoder := toml.NewDecoder(bytes.NewReader(encoded))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&f); err != nil {
		return minuteBarSettings{}, errors.New("invalid or unknown minute_bars key (minute_bars, minute_bars_out, minute_bars_dsn_env, minute_bars_role and minute_bars_calendar are strings)")
	}
	mode, err := krcandles.ParseMode(strings.TrimSpace(f.MinuteBars))
	if err != nil {
		return minuteBarSettings{}, errors.New("minute_bars must be off, dry, shadow or write")
	}
	settings := minuteBarSettings{
		mode:     mode,
		out:      strings.TrimSpace(f.MinuteBarsOut),
		dsnEnv:   strings.TrimSpace(f.MinuteBarsDSNEnv),
		role:     strings.TrimSpace(f.MinuteBarsRole),
		calendar: strings.TrimSpace(f.MinuteBarsCalendar),
	}
	if mode == krcandles.ModeOff {
		if settings.out != "" || settings.dsnEnv != "" || settings.role != "" || settings.calendar != "" {
			return minuteBarSettings{}, errors.New("minute_bars_* keys need minute_bars set to dry, shadow or write")
		}
		return settings, nil
	}
	if settings.role == "" {
		settings.role = krcandles.DefaultRole
	}
	if settings.calendar == "" {
		return minuteBarSettings{}, errors.New("minute_bars needs minute_bars_calendar (the market-tap calendar file)")
	}
	if (mode == krcandles.ModeShadow) != (settings.out != "") {
		return minuteBarSettings{}, errors.New("minute_bars_out is required with, and only with, minute_bars = \"shadow\"")
	}
	if (mode == krcandles.ModeWrite) != (settings.dsnEnv != "") {
		return minuteBarSettings{}, errors.New("minute_bars_dsn_env is required with, and only with, minute_bars = \"write\"")
	}
	if settings.dsnEnv != "" && os.Getenv(settings.dsnEnv) == "" {
		return minuteBarSettings{}, errors.New("required environment variable " + settings.dsnEnv + " is unset")
	}
	return settings, nil
}

// minuteBarsConfigError marks a failure the supervisor must not retry.
type minuteBarsConfigError struct{ error }

// newMinuteBars builds the aggregator for the tape's KR targets. The returned
// close releases the shadow file or the database pool.
func newMinuteBars(ctx context.Context, settings minuteBarSettings, targets []kistape.Target, logger *slog.Logger) (*krminutews.Aggregator, func(), error) {
	nop := func() {}
	data, err := os.ReadFile(settings.calendar)
	if err != nil {
		return nil, nop, minuteBarsConfigError{errors.New("kis_book_tape: minute_bars_calendar unreadable")}
	}
	calendar, err := marketminute.LoadCalendar(data)
	if err != nil {
		return nil, nop, minuteBarsConfigError{err}
	}
	symbols := map[string]bool{}
	for _, target := range targets {
		if target.Market == kistape.MarketKR && target.Venue == krcandles.VenueKRX {
			symbols[target.Symbol] = true
		}
	}
	var writer krcandles.Writer
	closeAll := nop
	switch settings.mode {
	case krcandles.ModeDry:
		writer = krcandles.DryWriter{}
	case krcandles.ModeShadow:
		file, err := os.OpenFile(settings.out, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
		if err != nil {
			return nil, nop, minuteBarsConfigError{errors.New("kis_book_tape: minute_bars_out is not writable")}
		}
		shadow := krcandles.NewShadowWriter(file, nil)
		writer = flushingWriter{shadow}
		closeAll = func() {
			shadow.Flush()
			file.Close()
		}
	case krcandles.ModeWrite:
		pool, err := krcandles.OpenPool(ctx, os.Getenv(settings.dsnEnv), settings.role)
		if err != nil {
			if errors.Is(err, krcandles.ErrRole) {
				return nil, nop, minuteBarsConfigError{err}
			}
			return nil, nop, err
		}
		pg, err := krcandles.NewPGWriter(pool, calendar, nil)
		if err != nil {
			pool.Close()
			return nil, nop, minuteBarsConfigError{err}
		}
		writer = pg
		closeAll = pool.Close
		// The start-up check only: it logs what is missing and the writer
		// runs either way.
		(&minutepg.Monitor{Logger: logger, Check: pool.MissingPrivileges}).Poll(ctx)
	default:
		return nil, nop, minuteBarsConfigError{errors.New("kis_book_tape: minute_bars mode")}
	}
	aggregator, err := krminutews.New(krminutews.Config{Symbols: symbols, Calendar: calendar, Writer: writer, Logger: logger})
	if err != nil {
		closeAll()
		return nil, nop, minuteBarsConfigError{err}
	}
	return aggregator, closeAll, nil
}

// flushingWriter flushes the shadow file after every bar: websocket bars
// arrive one at a time, minutes apart.
type flushingWriter struct{ shadow *krcandles.ShadowWriter }

func (w flushingWriter) WriteRead(ctx context.Context, read krcandles.Read, batch string) (krcandles.Result, error) {
	result, err := w.shadow.WriteRead(ctx, read, batch)
	if err != nil {
		return result, err
	}
	return result, w.shadow.Flush()
}
