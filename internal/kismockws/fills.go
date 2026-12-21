package kismockws

import (
	"context"
	"errors"
	"log/slog"
	"sync"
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
	// OnConnected runs once, after KIS acknowledged the subscription. Notices
	// sent before it are lost, so the caller must read the broker again.
	// OnFill receives proven fill notices. Neither may block.
	OnConnected func()
	OnFill      func(Fill)
	// OnDisconnected runs as soon as the socket fails.
	OnDisconnected func()

	subscribeTimeout time.Duration // test seam; zero means the default
}

// ErrFillsLost ends a session whose socket failed or never confirmed its
// subscription. The caller starts a new session.
var ErrFillsLost = errors.New("kismockws: fill notice session lost")

const defaultSubscribeTimeout = 30 * time.Second

// fillsLink serializes the callbacks and allows one socket per session.
type fillsLink struct {
	mu                       sync.Mutex
	dialed, failed, notified bool
	up, down                 func()
	end                      context.CancelFunc
}

func (l *fillsLink) connected() {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.failed || l.notified {
		return
	}
	l.notified = true
	if l.up != nil {
		l.up()
	}
}

func (l *fillsLink) lost() {
	l.mu.Lock()
	defer l.mu.Unlock()
	if !l.failed {
		l.failed = true
		if l.down != nil {
			l.down()
		}
	}
}

// expire ends a session that KIS never acknowledged.
func (l *fillsLink) expire() {
	l.mu.Lock()
	defer l.mu.Unlock()
	if !l.notified {
		l.end()
	}
}

// dialer refuses a second socket. The shared connection would resubscribe on
// it and report success even when KIS refused the subscription; a new session
// reports that failure. Ending here, after the reconnect delay, also lets the
// notices already buffered reach OnFill.
func (l *fillsLink) dialer(inner ws.Dialer) ws.Dialer {
	return ws.DialerFunc(func(ctx context.Context, endpoint string) (ws.Transport, error) {
		l.mu.Lock()
		again := l.dialed
		l.dialed = true
		l.mu.Unlock()
		if again {
			l.end()
			return nil, ErrFillsLost
		}
		transport, err := inner.Dial(ctx, endpoint)
		if err != nil {
			return nil, err
		}
		return &watchedTransport{Transport: transport, lost: l.lost}, nil
	})
}

type watchedTransport struct {
	ws.Transport
	lost func()
}

func (t *watchedTransport) Read(ctx context.Context) ([]byte, error) {
	data, err := t.Transport.Read(ctx)
	if err != nil {
		t.lost()
	}
	return data, err
}

// Close also reports the loss: the connection gives a socket up without
// another Read when it cannot answer a heartbeat.
func (t *watchedTransport) Close() error {
	t.lost()
	return t.Transport.Close()
}

// RunFills holds one session until ctx ends or the session fails. It returns
// nil only when ctx ended.
func RunFills(ctx context.Context, cfg FillsConfig) error {
	if cfg.HTSID == "" || cfg.Approval == nil || cfg.Dialer == nil || cfg.OnFill == nil {
		return errors.New("kismockws: HTS ID, approval provider, dialer and fill handler are required")
	}
	sessionCtx, end := context.WithCancel(ctx)
	defer end()
	link := &fillsLink{up: cfg.OnConnected, down: cfg.OnDisconnected, end: end}
	limit := cfg.subscribeTimeout
	if limit <= 0 {
		limit = defaultSubscribeTimeout
	}
	timer := time.AfterFunc(limit, link.expire)
	defer timer.Stop()
	err := reader.New(reader.Config{
		Endpoint: "mock", HTSID: cfg.HTSID, Approval: cfg.Approval, Dialer: link.dialer(cfg.Dialer),
		EventBuffer: readerOutputBuffer, Logger: cfg.Logger, OnSubscribed: link.connected,
		OnFill: func(_ context.Context, event ws.Event) {
			if fill, ok := decodeFill(event); ok {
				cfg.OnFill(fill)
			}
		},
	}).Run(sessionCtx, nil)
	if ctx.Err() != nil {
		return nil
	}
	link.lost()
	if errors.Is(err, ws.ErrApprovalRejected) {
		// The next session would read the same refused key from the cache.
		if _, reissueErr := cfg.Approval.Reissue(ctx); reissueErr != nil {
			return errors.Join(err, reissueErr)
		}
	}
	if err == nil {
		return ErrFillsLost
	}
	return err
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
