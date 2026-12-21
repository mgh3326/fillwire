package kismockws

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/mgh3326/fillwire/internal/decode"
	"github.com/mgh3326/fillwire/internal/gokis/kis/ws"
	"github.com/mgh3326/fillwire/internal/reader"
)

// Fill is one domestic KIS mock execution notice. Values stay as sent.
type Fill struct {
	OrderNo, Symbol string
	Side            string // buy, sell, or empty when KIS sent an unknown code
	Qty, Price      string
	ReceivedAt      time.Time
}

// FillsConfig describes a VTS session that subscribes only the account's
// domestic execution notice. It registers no quotes and records nothing.
type FillsConfig struct {
	HTSID    string
	Approval ws.ApprovalKeyProvider
	Dialer   ws.Dialer
	Logger   *slog.Logger
	// OnConnected runs after the first subscription and after each reconnect.
	// Notices sent while disconnected are lost, so the caller must read the
	// broker again. OnFill receives proven fill notices. Neither may block.
	OnConnected func()
	OnFill      func(Fill)
}

// RunFills holds the session until ctx ends or the stream stops for good.
func RunFills(ctx context.Context, cfg FillsConfig) error {
	if cfg.HTSID == "" || cfg.Approval == nil || cfg.OnFill == nil {
		return errors.New("kismockws: HTS ID, approval provider and fill handler are required")
	}
	return reader.New(reader.Config{
		Endpoint: "mock", HTSID: cfg.HTSID, Approval: cfg.Approval, Dialer: cfg.Dialer,
		EventBuffer: readerOutputBuffer, Logger: cfg.Logger,
		OnSubscribed: cfg.OnConnected, OnReconnected: cfg.OnConnected,
		OnFill: func(_ context.Context, event ws.Event) {
			if fill, ok := decodeFill(event); ok {
				cfg.OnFill(fill)
			}
		},
	}).Run(ctx, nil)
}

// decodeFill drops order, cancel and rejection notices and every frame the
// shared classifier cannot prove to be a fill.
func decodeFill(event ws.Event) (Fill, bool) {
	if event.TR != ws.TRExecutionVTS || event.Execution == nil ||
		decode.ClassifyNotice(event.TR, event.Fields) != decode.NoticeFill {
		return Fill{}, false
	}
	e := event.Execution
	return Fill{OrderNo: e.OrderNo, Symbol: e.Symbol, Side: string(e.Side), Qty: e.Qty, Price: e.Price,
		ReceivedAt: event.ReceivedAt}, true
}
