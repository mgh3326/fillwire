package stratruncmd

import (
	"context"
	"time"

	"github.com/mgh3326/fillwire/internal/netpolicy"
)

// Reconnects and initial tail reads run alongside the order timer. A Redis
// outage invalidates cached prices and cannot suspend expiry processing.
func runLevelRedis(ctx context.Context, raw string, streams []string, handle func(feedEvent) error, disconnect func(), tick func() error) error {
	if err := netpolicy.ValidateRedisURL(raw); err != nil {
		return err
	}
	return runLevelFeed(ctx, func(ctx context.Context, deliver func(feedEvent) error) error {
		return readRedisStreams(ctx, raw, streams, deliver)
	}, handle, disconnect, tick, time.Second)
}

func runLevelFeed(ctx context.Context, read func(context.Context, func(feedEvent) error) error, handle func(feedEvent) error, disconnect func(), tick func() error, interval time.Duration) error {
	ctx, cancel := context.WithCancel(ctx)
	events := make(chan *feedEvent)
	done := make(chan struct{})
	go func() {
		defer close(done)
		for ctx.Err() == nil {
			_ = read(ctx, func(event feedEvent) error {
				select {
				case events <- &event:
					return nil
				case <-ctx.Done():
					return ctx.Err()
				}
			})
			select {
			case events <- nil:
			case <-ctx.Done():
				return
			}
			timer := time.NewTimer(time.Second)
			select {
			case <-timer.C:
			case <-ctx.Done():
				timer.Stop()
				return
			}
		}
	}()
	defer func() { cancel(); <-done }()
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	if err := tick(); err != nil {
		return err
	}
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case event := <-events:
			if event == nil {
				disconnect()
			} else if err := handle(*event); err != nil {
				return err
			}
		case <-ticker.C:
			if err := tick(); err != nil {
				return err
			}
		}
	}
}
