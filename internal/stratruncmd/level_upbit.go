package stratruncmd

import (
	"context"
	"io"
	"time"

	upbitexec "github.com/mgh3326/fillwire/internal/exec/upbit"
)

// What the v3 level plan runner needs for Upbit (hk 8501): exact decimal sizes,
// AT's rules for the price of an upbit_live intent, and the recorder feed.

// upbitSize reads a positive base-asset quantity of at most 8 decimals.
func upbitSize(s *string) (upbitexec.Qty, bool) {
	if s == nil {
		return upbitexec.Qty{}, false
	}
	q, err := upbitexec.ParseQty(*s)
	return q, err == nil && !q.IsZero()
}

// upbitWon reads a recorder price such as "2998.0" as whole won, or 0. A price
// with a fraction cannot be compared with a plan, whose prices are whole won.
func upbitWon(s string) int64 {
	r := positive(s)
	if r == nil || !r.IsInt() || !r.Num().IsInt64() || r.Num().Int64() > 10_000_000_000 {
		return 0
	}
	return r.Num().Int64()
}

// upbitOnTick reports whether a whole-won price is on Upbit's KRW grid. Below
// the model's lowest price the units are under one won, so any whole price is.
func upbitOnTick(price int64) bool {
	return price > 0 && (upbitexec.TickAt(price) == 0 || upbitexec.Floor(price) == price)
}

// upbitIntentLife bounds how far ahead an Upbit authorization may expire: AT
// ends it at the next KST midnight after issue and stores none longer than 24
// hours. The extra minute allows for a difference between the two clocks.
const upbitIntentLife = 24*time.Hour + time.Minute

// cryptoChildLimit: AT prices an upbit_live or binance_spot_demo intent itself,
// inside the plan, and takes a child only at that price. A buy may sit below the
// plan's entry (AT's own fresh best ask, floored to the tick). A reduce intent
// keeps the price of the quote that first asked for it, so only a new one must
// match this quote. Only Upbit's tick grid is known here; AT checks a Binance
// symbol's own PRICE_FILTER.
func (p v3LevelPlan) cryptoChildLimit(in levelIssuedIntent, leg string, price int64, fresh bool, now time.Time) (int64, bool) {
	limit := in.Limit
	if in.Expires.After(p.Expires) || in.Expires.After(now.Add(upbitIntentLife)) ||
		in.Size.Cmp(p.size) > 0 || limit <= 0 || (p.upbit() && !upbitOnTick(limit)) ||
		(in.OrderPrice != nil && *in.OrderPrice != limit) {
		return 0, false
	}
	switch leg {
	case "entry":
		return limit, limit <= p.Buy
	case "target":
		return limit, limit == p.Target
	case "stop":
		return limit, limit >= p.Buy && limit <= p.Stop && (!fresh || in.Status != "issued" || limit == price)
	}
	return 0, false
}

// runLevelRecorder follows Upbit recorder lines on input until it ends, with
// tick (plan refresh and silence watch) running beside them on one goroutine.
func runLevelRecorder(ctx context.Context, input io.Reader, handle func(feedEvent) error, tick func() error, interval time.Duration) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	events := make(chan feedEvent, maxLevelBatch)
	ended := make(chan error, 1)
	go func() {
		ended <- readJSONL(ctx, input, func(event feedEvent) error {
			select {
			case events <- event:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		})
		close(events)
	}()
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	if err := tick(); err != nil {
		return err
	}
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case event, open := <-events:
			if !open {
				return <-ended
			}
			if err := handle(event); err != nil {
				return err
			}
		case <-ticker.C:
			if err := tick(); err != nil {
				return err
			}
		}
	}
}
