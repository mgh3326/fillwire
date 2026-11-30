package main

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"strings"

	"github.com/mgh3326/fillwire/internal/kistape"
	"github.com/mgh3326/fillwire/internal/krcandles"
	"github.com/mgh3326/fillwire/internal/krminutews"
	"github.com/mgh3326/fillwire/internal/marketminute"
)

// minuteBarSettings are the [kis_book_tape] minute_bars_* keys (hk 7492):
// closed KRX bars built from the tape's H0STCNT0 feed and written to
// research.kr_candles_1m. Off unless minute_bars names a mode.
type minuteBarSettings struct {
	mode     krcandles.Mode
	out      string
	dsnEnv   string
	role     string
	calendar string
}

// resolveMinuteBarSettings validates the keys without touching files or the
// network.
func resolveMinuteBarSettings(f kisTapeFileConfig) (minuteBarSettings, error) {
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
