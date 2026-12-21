package main

import (
	"context"
	"errors"
	"os"
	"strings"
	"time"

	"github.com/mgh3326/fillwire/internal/holdingsrefresh"
	"github.com/mgh3326/fillwire/internal/kst"
	"github.com/mgh3326/fillwire/internal/marketminute"
	"github.com/mgh3326/fillwire/internal/sink"
)

const holdingsEquityInterval = 5 * time.Minute
const holdingsCryptoInterval = 15 * time.Minute

type holdingsPeriodic struct {
	calendar *marketminute.Calendar // nil when disabled.
}

func resolveHoldingsPeriodic(contents []byte) (holdingsPeriodic, error) {
	var cfg struct {
		Enabled      bool   `toml:"enabled"`
		CalendarFile string `toml:"calendar_file"`
	}
	if _, err := strictTable(contents, "holdings_refresh", &cfg); err != nil {
		return holdingsPeriodic{}, err
	}
	if !cfg.Enabled {
		return holdingsPeriodic{}, nil
	}
	if strings.TrimSpace(cfg.CalendarFile) == "" {
		return holdingsPeriodic{}, errors.New("holdings_refresh: 활성화하려면 calendar_file이 필요합니다")
	}
	raw, err := os.ReadFile(cfg.CalendarFile)
	if err != nil {
		return holdingsPeriodic{}, errors.New("holdings_refresh: calendar_file을 읽을 수 없습니다")
	}
	calendar, err := marketminute.LoadCalendar(raw)
	if err != nil {
		return holdingsPeriodic{}, err
	}
	return holdingsPeriodic{calendar: calendar}, nil
}

func (p holdingsPeriodic) tick(at time.Time, send func(sink.HoldingsRefresh)) {
	if p.calendar == nil {
		return
	}
	sendFor := func(market string, accounts ...string) {
		for _, account := range accounts {
			send(sink.HoldingsRefresh{AccountMode: account, Market: market, Reason: "periodic"})
		}
	}
	if local := at.In(kst.Zone); 8 <= local.Hour() && local.Hour() < 20 && p.calendar.KRTradingDay(at) {
		sendFor("kr", "kis_live", "toss_live")
	}
	if local := at.In(marketminute.Eastern); 4 <= local.Hour() && local.Hour() < 20 {
		if _, xnys := p.calendar.USRegularClose(local.Format(time.DateOnly)); xnys {
			sendFor("us", "kis_live", "toss_live")
		}
	}
	if at.Truncate(time.Minute).Equal(at.Truncate(holdingsCryptoInterval)) {
		sendFor("crypto", "upbit", "binance_spot")
		sendFor("crypto_futures", "binance_usdm")
	}
}

func (p holdingsPeriodic) run(ctx context.Context, refresh *holdingsrefresh.Sender) {
	if p.calendar == nil {
		return
	}
	for ctx.Err() == nil {
		now := time.Now()
		next := now.Truncate(holdingsEquityInterval).Add(holdingsEquityInterval)
		timer := time.NewTimer(next.Sub(now))
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
			// Skip missed slots after a suspension and use the actual dispatch
			// time to avoid sending after the session has closed.
			at := time.Now()
			if at.Before(next.Add(time.Minute)) && ctx.Err() == nil {
				p.tick(at, func(signal sink.HoldingsRefresh) { refresh.Send(ctx, signal) })
			}
		}
	}
}

func (p holdingsPeriodic) start(ctx context.Context, refresh *holdingsrefresh.Sender) func() {
	if p.calendar == nil {
		return func() {}
	}
	ctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		p.run(ctx, refresh)
	}()
	return func() {
		cancel()
		<-done
	}
}
