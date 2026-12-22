// Package krminutews builds closed KRX one-minute bars from the KIS
// websocket trade feed fillwire already receives (H0STCNT0, subscribed by the
// [kis_book_tape] lane) and writes them through internal/krcandles (hk 7492).
//
// A websocket bar is stored only when it is proven complete. KIS reports the
// day's cumulative volume (ACML_VOL) on every trade, so trades form a chain:
// a trade continues the chain when ACML_VOL - CNTG_VOL equals the previous
// trade's ACML_VOL. A bar is emitted only when
//
//   - its first trade continues the chain from a trade seen earlier the same
//     KST day (no trade was missed before it),
//   - every trade in it continues the chain, and
//   - a trade of a later minute continues the chain from its last trade (no
//     trade was missed after it, and the exchange clock has left the minute);
//
// a reconnect, a day change or an out-of-order trade drops the chain and every
// open bar. A minute with no trade has no bar: the REST minute chart writes
// it. Only KRX_REGULAR bars that start 09:01-15:18 KST are emitted: the
// opening (08:59-09:00) and closing (15:19-15:30) auction minutes are left to
// the REST poller, whose rows the hk 6757 revision rule applies to.
//
// The value of a bar is ACML_TR_PBMN of its last trade minus that of the
// chain predecessor, only when the predecessor's ACML_TR_PBMN parses and every
// trade of the bar raises it by exactly price x CNTG_VOL; otherwise NULL (the
// REST rule: a value only when provable). The exchange time of a
// trade is its BSOP_DATE plus STCK_CNTG_HOUR; a trade dated another KST day
// than its receipt drops the chain.
//
// Handle runs on the websocket reader's goroutine and never blocks: finished
// bars go to a bounded queue (a full queue drops and counts) and Run writes
// them, no earlier than bar start + 1 min + 10 s.
package krminutews

import (
	"context"
	"errors"
	"log/slog"
	"math/big"
	"strconv"
	"sync"
	"time"

	"github.com/mgh3326/fillwire/internal/book"
	"github.com/mgh3326/fillwire/internal/ctxwait"
	"github.com/mgh3326/fillwire/internal/krcandles"
	"github.com/mgh3326/fillwire/internal/kst"
	"github.com/mgh3326/fillwire/internal/marketminute"
)

const (
	// DefaultBuffer bounds the queue between Handle and Run.
	DefaultBuffer = 4096
	// closeGrace is the REST closed-bar margin: a bar is written no earlier
	// than start + 1 min + 10 s.
	closeGrace = time.Minute + 10*time.Second
	// maxFuture and maxPast bound a trade's exchange time against its
	// receive time. A trade outside them (a replayed or mis-stamped frame)
	// drops the chain.
	maxFuture = 5 * time.Second
	maxPast   = 10 * time.Minute

	firstBarMinute = 9*60 + 1   // 09:01 KST
	lastBarMinute  = 15*60 + 18 // 15:18 KST
)

// Config wires the aggregator.
type Config struct {
	// Symbols limits the aggregator to these KRX symbols (the tape lane's KR
	// targets). Frames for other symbols that share the session, such as the
	// quote lane's, are ignored. Nil takes every symbol.
	Symbols  map[string]bool
	Calendar *marketminute.Calendar
	Writer   krcandles.Writer
	Clock    func() time.Time
	Sleep    func(context.Context, time.Duration) error
	Buffer   int
	Logger   *slog.Logger
}

// Stats are process-local counters.
type Stats struct {
	Emitted        int64            `json:"emitted"`
	Unproven       int64            `json:"unproven"`
	OutsideWindow  int64            `json:"outside_window"`
	QueueDropped   int64            `json:"queue_dropped"`
	ChainResets    int64            `json:"chain_resets"`
	WriteErrors    int64            `json:"write_errors"`
	Result         krcandles.Result `json:"result"`
	LastWriteError string           `json:"last_write_error,omitempty"`
}

type pendingBar struct {
	bar     marketminute.Bar
	readyAt time.Time
}

// building is the bar of the minute currently receiving trades.
type building struct {
	start                  time.Time
	open, high, low, close int64
	volume                 int64
	proven                 bool
	prevValue, lastValue   *big.Int
	// valueBroken is set when any trade of the bar carried no readable
	// cumulative value or one below the previous trade's: the endpoint
	// difference would then not be this minute's value.
	valueBroken bool
}

type symbolState struct {
	day       string
	haveChain bool
	lastVol   int64
	lastValue *big.Int
	current   *building
}

// Aggregator turns trades into proven bars.
type Aggregator struct {
	cfg   Config
	queue chan pendingBar

	mu      sync.Mutex
	symbols map[string]*symbolState
	stats   Stats
}

// New validates the configuration.
func New(cfg Config) (*Aggregator, error) {
	if cfg.Calendar == nil {
		return nil, errors.New("krminutews: calendar is required")
	}
	if cfg.Writer == nil {
		return nil, errors.New("krminutews: writer is required")
	}
	if cfg.Clock == nil {
		cfg.Clock = time.Now
	}
	if cfg.Sleep == nil {
		cfg.Sleep = ctxwait.Sleep
	}
	if cfg.Buffer <= 0 {
		cfg.Buffer = DefaultBuffer
	}
	return &Aggregator{cfg: cfg, queue: make(chan pendingBar, cfg.Buffer), symbols: map[string]*symbolState{}}, nil
}

// Handle consumes one realtime frame. Only H0STCNT0 trade records are read;
// anything else, or a frame that does not parse, is ignored (the tape lane
// records it as evidence).
func (a *Aggregator) Handle(tr string, raw []byte, received time.Time) {
	if tr != book.TRTrade {
		return
	}
	frame, err := book.ParseFrame(raw)
	if err != nil {
		return
	}
	if received.IsZero() {
		received = a.cfg.Clock()
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	for _, trade := range frame.Trades {
		if a.cfg.Symbols != nil && !a.cfg.Symbols[trade.Symbol] {
			continue
		}
		a.trade(trade, received)
	}
}

// Reconnected drops every chain and open bar: trades during the outage were
// never seen.
func (a *Aggregator) Reconnected() {
	a.mu.Lock()
	defer a.mu.Unlock()
	for _, state := range a.symbols {
		if state.current != nil {
			a.stats.Unproven++
		}
	}
	a.symbols = map[string]*symbolState{}
	a.stats.ChainResets++
}

// Stats returns a copy of the counters.
func (a *Aggregator) Stats() Stats {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.stats
}

func (a *Aggregator) trade(trade book.TradeRecord, received time.Time) {
	// The exchange time is the record's own business date (BSOP_DATE) and
	// clock. A record without a valid date, or dated another KST day than
	// its receipt (an older session replayed), drops the chain.
	business, err := time.ParseInLocation("20060102", trade.BsopDate, kst.Zone)
	day := business.Format("2006-01-02")
	state := a.symbols[trade.Symbol]
	if err != nil || day != received.In(kst.Zone).Format("2006-01-02") {
		if state != nil {
			a.reset(state)
		} else {
			a.stats.ChainResets++
		}
		return
	}
	hour, _ := strconv.Atoi(trade.Hour[0:2])
	minute, _ := strconv.Atoi(trade.Hour[2:4])
	second, _ := strconv.Atoi(trade.Hour[4:6])
	at := time.Date(business.Year(), business.Month(), business.Day(), hour, minute, second, 0, kst.Zone)
	start := at.Truncate(time.Minute).UTC()

	if state == nil || state.day != day {
		state = &symbolState{day: day}
		a.symbols[trade.Symbol] = state
	}
	if at.After(received.Add(maxFuture)) || at.Before(received.Add(-maxPast)) ||
		(state.current != nil && start.Before(state.current.start)) {
		a.reset(state)
		return
	}
	chained := state.haveChain && trade.AcmlVol-trade.Qty == state.lastVol
	if current := state.current; current != nil && !start.Equal(current.start) {
		if current.proven && chained {
			a.emit(trade.Symbol, current)
		} else {
			a.stats.Unproven++
		}
		state.current = nil
	}
	value := parseValue(trade.AcmlValue)
	// The value counter must rise by exactly this trade's price x quantity:
	// then the bar's value is provably the sum of its trades. Anything else
	// (a missing, unreadable, falling or inconsistent counter) leaves the
	// bar's value NULL; the OHLCV is still proven by the volume chain.
	valueStep := false
	if value != nil && state.lastValue != nil {
		step := new(big.Int).Mul(big.NewInt(trade.Price), big.NewInt(trade.Qty))
		valueStep = new(big.Int).Sub(value, state.lastValue).Cmp(step) == 0
	}
	if state.current == nil {
		state.current = &building{start: start, open: trade.Price, high: trade.Price, low: trade.Price, proven: chained, valueBroken: !valueStep}
		if chained {
			state.current.prevValue = state.lastValue
		}
	} else {
		state.current.valueBroken = state.current.valueBroken || !valueStep
		state.current.proven = state.current.proven && chained
		state.current.high = max(state.current.high, trade.Price)
		state.current.low = min(state.current.low, trade.Price)
	}
	state.current.close = trade.Price
	state.current.volume += trade.Qty
	state.current.lastValue = value
	state.haveChain, state.lastVol, state.lastValue = true, trade.AcmlVol, value
}

func (a *Aggregator) reset(state *symbolState) {
	if state.current != nil {
		a.stats.Unproven++
	}
	state.current, state.haveChain, state.lastValue = nil, false, nil
	a.stats.ChainResets++
}

func (a *Aggregator) emit(symbol string, b *building) {
	local := b.start.In(kst.Zone)
	clock := local.Hour()*60 + local.Minute()
	segment := a.cfg.Calendar.Segment("kr", krcandles.VenueKRX, b.start)
	if clock < firstBarMinute || clock > lastBarMinute || segment != marketminute.SegmentKRXRegular {
		a.stats.OutsideWindow++
		return
	}
	var value *string
	if !b.valueBroken && b.prevValue != nil && b.lastValue != nil {
		if diff := new(big.Int).Sub(b.lastValue, b.prevValue); diff.Sign() >= 0 {
			text := diff.String()
			value = &text
		}
	}
	bar := marketminute.Bar{
		TimeUTC:        b.start,
		SessionDate:    time.Date(local.Year(), local.Month(), local.Day(), 0, 0, 0, 0, time.UTC),
		Symbol:         symbol,
		Venue:          krcandles.VenueKRX,
		SessionSegment: segment,
		Source:         krcandles.SourceKIS,
		Open:           strconv.FormatInt(b.open, 10),
		High:           strconv.FormatInt(b.high, 10),
		Low:            strconv.FormatInt(b.low, 10),
		Close:          strconv.FormatInt(b.close, 10),
		Volume:         strconv.FormatInt(b.volume, 10),
		Value:          value,
	}
	select {
	case a.queue <- pendingBar{bar: bar, readyAt: b.start.Add(closeGrace)}:
		a.stats.Emitted++
	default:
		a.stats.QueueDropped++
	}
}

// Run writes queued bars until ctx ends. Each bar is its own read (one
// symbol, KRX, no auction revision); the batch id changes with the KST day.
func (a *Aggregator) Run(ctx context.Context) error {
	var batch, batchDay string
	for {
		var item pendingBar
		select {
		case <-ctx.Done():
			return ctx.Err()
		case item = <-a.queue:
		}
		if wait := item.readyAt.Sub(a.cfg.Clock()); wait > 0 {
			if err := a.cfg.Sleep(ctx, wait); err != nil {
				return err
			}
		}
		now := a.cfg.Clock()
		if day := now.In(kst.Zone).Format("2006-01-02"); day != batchDay {
			batch, batchDay = krcandles.NewBatchID(krcandles.BatchPrefixWS, now), day
		}
		result, err := a.cfg.Writer.WriteRead(ctx, krcandles.Read{ObservedBefore: now, Bars: []marketminute.Bar{item.bar}}, batch)
		var class string
		var detail []any
		switch {
		case err != nil:
			class = errorClass(err)
		case result.Refused > 0:
			// One bar per read, so a refused bar is a write that stored
			// nothing, the same as a refused read.
			class = krcandles.ClassRefused
			if len(result.Refusals) > 0 {
				refused := result.Refusals[0]
				detail = []any{"venue", refused.Venue, "minute", refused.Minute, "refusal_class", refused.Class}
			}
		}
		a.mu.Lock()
		if err == nil {
			a.stats.Result.Add(result)
		}
		if class != "" {
			a.stats.WriteErrors++
			a.stats.LastWriteError = class
		}
		a.mu.Unlock()
		if class != "" && a.cfg.Logger != nil {
			a.cfg.Logger.Warn("KR 웹소켓 분봉 쓰기 실패", append([]any{"symbol", item.bar.Symbol, "class", class}, detail...)...)
		}
	}
}

func errorClass(err error) string {
	if errors.Is(err, krcandles.ErrRefused) {
		return krcandles.ClassRefused
	}
	return krcandles.ClassWriteFailed
}

// parseValue reads ACML_TR_PBMN, a whole number of won. Anything else is
// unknown (nil), which makes the bar's value NULL.
func parseValue(raw string) *big.Int {
	if raw == "" {
		return nil
	}
	for _, c := range raw {
		if c < '0' || c > '9' {
			return nil
		}
	}
	value, ok := new(big.Int).SetString(raw, 10)
	if !ok {
		return nil
	}
	return value
}
