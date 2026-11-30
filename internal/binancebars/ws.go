package binancebars

import (
	"context"
	"errors"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"time"

	"github.com/coder/websocket"
)

// Socket is the websocket surface the stream reads.
type Socket interface {
	Read(context.Context) (websocket.MessageType, []byte, error)
	CloseNow() error
}

// DialFunc opens a stream URL. It is replaced in tests.
type DialFunc func(ctx context.Context, url string) (Socket, error)

// Dial opens a public market stream with no proxy and no redirects.
func Dial(ctx context.Context, url string) (Socket, error) {
	client := &http.Client{
		Transport:     &http.Transport{Proxy: nil, DisableKeepAlives: true},
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	conn, _, err := websocket.Dial(ctx, url, &websocket.DialOptions{HTTPClient: client})
	if err != nil {
		return nil, errors.New("binancebars: websocket dial failed")
	}
	conn.SetReadLimit(64 << 10)
	return conn, nil
}

// streamIdle reconnects a stream that has sent nothing for this long. Each
// subscribed kline stream pushes an update every two seconds or so.
const streamIdle = 90 * time.Second

// stream is one venue's kline_1m websocket. It never touches the other venue.
type stream struct {
	venue      Venue
	symbols    []string
	subscribed map[string]bool
	dial       DialFunc
	now        func() time.Time
	sleep      func(context.Context, time.Duration) error
	log        *slog.Logger
	bars       chan<- Bar
	malformed  func()
	noTrade    func()
	// unsent receives a closed bar that could not be handed off before the
	// context ended, so shutdown never drops a parsed bar.
	unsent func(Bar)
}

func (s *stream) run(ctx context.Context) {
	delay := time.Second
	for ctx.Err() == nil {
		started := s.now()
		err := s.session(ctx)
		if ctx.Err() != nil {
			return
		}
		if s.now().Sub(started) >= time.Minute {
			delay = time.Second
		}
		s.log.Warn("binance kline stream reconnecting", "venue", s.venue, "reason", errString(err))
		wait := delay/2 + time.Duration(rand.Int64N(int64(delay/2)+1))
		if s.sleep(ctx, wait) != nil {
			return
		}
		delay = min(delay*2, 30*time.Second)
	}
}

func (s *stream) session(ctx context.Context) error {
	endpoint := s.venue.StreamURL(s.symbols)
	if err := s.venue.ValidateStreamURL(endpoint); err != nil {
		return err
	}
	dialCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	conn, err := s.dial(dialCtx, endpoint)
	cancel()
	if err != nil {
		return err
	}
	defer conn.CloseNow()
	for {
		readCtx, cancel := context.WithTimeout(ctx, streamIdle)
		kind, raw, err := conn.Read(readCtx)
		cancel()
		if err != nil {
			return err
		}
		if kind != websocket.MessageText {
			s.malformed()
			continue
		}
		bar, closed, err := ParseStreamFrame(s.venue, raw, s.subscribed, s.now())
		if errors.Is(err, ErrNoTrade) {
			s.noTrade()
			continue
		}
		if err != nil {
			s.malformed()
			continue
		}
		if !closed {
			continue
		}
		select {
		case s.bars <- bar:
		case <-ctx.Done():
			s.unsent(bar)
			return ctx.Err()
		}
	}
}

func errString(err error) string {
	if err == nil {
		return "closed"
	}
	return err.Error()
}
