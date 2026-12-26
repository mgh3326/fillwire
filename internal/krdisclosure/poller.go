package krdisclosure

import (
	"context"
	"errors"
	"log/slog"
	"sort"
	"time"

	"github.com/mgh3326/fillwire/internal/kst"
)

// writeAllowance is the store-write time one cycle may use before it starts no
// further write, so a blocked store cannot hold the list read behind the queue.
const writeAllowance = 10 * time.Second

// errBudget stops keyed calls until the next KST day.
var errBudget = errors.New("OpenDART daily call budget exhausted")

// sink receives each new filing. existing reports which receipt numbers the
// store already holds as DART rows (any category), so they are never looked
// up or rewritten; a sink without a store returns nil.
type sink interface {
	existing(ctx context.Context, receipts []string) (map[string]bool, error)
	write(ctx context.Context, ev Event) (inserted bool, err error)
}

type receiptSource interface {
	readNewest(ctx context.Context, day time.Time, known func(string) bool) ([]Receipt, error)
}

type filingSource interface {
	dayHead(ctx context.Context, day time.Time) ([]map[string]any, error)
	corpDay(ctx context.Context, day time.Time, corpCode string) ([]map[string]any, error)
}

// callBudget reserves one keyed HTTP attempt against the KST-day allowance and
// returns the day's count after the reservation. It reads its own clock.
type callBudget interface {
	reserve() (int, error)
}

// pendingReceipt is a new receipt no official response has returned yet.
type pendingReceipt struct {
	Receipt
	misses int
}

// queuedRow is a fetched filing the store has not accepted yet.
type queuedRow struct {
	ev Event
	// attempt is the poller's write count at this row's last write; 0 means
	// never tried.
	attempt int
}

// poller is the minute loop's state for one KST day.
type poller struct {
	receipts receiptSource
	filings  filingSource
	out      sink
	logger   *slog.Logger
	now      func() time.Time
	budget   callBudget

	// startCutoff skips receipts timed before process start minus the backlog
	// window: the auto_trader daily run owns those.
	startCutoff    time.Time
	corpCallsCycle int // filer lookups per cycle
	maxMisses      int // cycles a receipt may be absent from the official list

	// queue holds rows an official response returned, normalized at that
	// first response, until the store accepts or already holds them. It is not
	// day-scoped: a day change never drops a fetched filing.
	queue    map[string]*queuedRow
	attempts int           // writes started
	writing  time.Duration // time this cycle has spent in writes

	day         time.Time
	done        map[string]bool
	pending     map[string]*pendingReceipt
	calls       int            // the budget's count after this process's last reservation
	cycleNo     int            // cycles run today
	corpTriedAt map[string]int // cycle of each filer's last lookup attempt
}

// cycleSummary is the per-cycle log record.
type cycleSummary struct {
	Day           string         `json:"day"`
	Scraped       int            `json:"scraped"`
	New           int            `json:"new"`
	BeforeWindow  int            `json:"before_window"`
	OtherDay      int            `json:"other_day"`
	AlreadyStored int            `json:"already_stored"`
	Inserted      int            `json:"inserted"`
	Present       int            `json:"already_present"`
	Timed         int            `json:"timed"`
	DateOnly      int            `json:"date_only"`
	GaveUp        int            `json:"not_in_official_list"`
	Unparseable   int            `json:"unparseable"`
	Pending       int            `json:"pending"`
	Unwritten     int            `json:"awaiting_store"`
	ListCalls     int            `json:"list_calls_today"`
	Failures      map[string]int `json:"failures,omitempty"`
}

func (s *cycleSummary) fail(err error) {
	code := FailureCode(err)
	switch {
	case errors.Is(err, errBudget):
		code = "budget"
	case code == "":
		code = "store"
	}
	if s.Failures == nil {
		s.Failures = map[string]int{}
	}
	s.Failures[code]++
}

func (p *poller) spend() error {
	n, err := p.budget.reserve()
	if err != nil {
		return err
	}
	p.calls = n
	return nil
}

func (p *poller) known(no string) bool { return p.done[no] || p.pending[no] != nil }

func (p *poller) finish(no string) {
	delete(p.pending, no)
	p.done[no] = true
}

// cycle runs one read: discover new receipts, look up their official rows and
// write each once. Provider and store failures are counted and retried next
// cycle; only context cancellation is returned.
func (p *poller) cycle(ctx context.Context) (sum cycleSummary, err error) {
	now := p.now().In(kst.Zone)
	day := time.Date(now.Year(), now.Month(), now.Day(), 0, 0, 0, 0, kst.Zone)
	if !day.Equal(p.day) {
		p.day, p.done, p.pending, p.calls = day, map[string]bool{}, map[string]*pendingReceipt{}, 0
		p.cycleNo, p.corpTriedAt = 0, map[string]int{}
	}
	if p.queue == nil {
		p.queue = map[string]*queuedRow{}
	}
	p.cycleNo++
	p.writing = 0
	sum = cycleSummary{Day: day.Format("2006-01-02")}
	defer func() { sum.Pending, sum.ListCalls, sum.Unwritten = len(p.pending), p.calls, len(p.queue) }()

	// Fetched rows first, whatever the scrape below does: the first response
	// time stays first_received_at and no keyed call is needed.
	for _, q := range p.queuedLeastRecentlyTried() {
		if err := p.store(ctx, q, &sum); err != nil {
			return sum, err
		}
	}

	scraped, err := p.receipts.readNewest(ctx, day, p.known)
	if err != nil {
		if ctx.Err() != nil {
			return sum, ctx.Err()
		}
		sum.fail(err)
		return sum, nil
	}
	sum.Scraped = len(scraped)
	prefix := day.Format("20060102")
	for _, r := range receiptTimes(scraped) {
		if p.known(r.No) {
			continue
		}
		switch {
		case len(r.No) < 8 || r.No[:8] != prefix:
			// A receipt of another day: auto_trader joins a time only to an
			// official row of the same date, and that day's run owns it.
			p.done[r.No] = true
			sum.OtherDay++
		case r.Time != "" && receiptInstant(day, r.Time).Before(p.startCutoff):
			p.done[r.No] = true
			sum.BeforeWindow++
		default:
			p.pending[r.No] = &pendingReceipt{Receipt: r}
			sum.New++
		}
	}
	if len(p.pending) == 0 {
		return sum, nil
	}

	stored, err := p.out.existing(ctx, p.pendingNumbers())
	if err != nil {
		if ctx.Err() != nil {
			return sum, ctx.Err()
		}
		sum.fail(err)
		return sum, nil
	}
	for no := range stored {
		if p.pending[no] != nil {
			p.finish(no)
			sum.AlreadyStored++
		}
	}

	if len(p.pending) == 0 {
		return sum, nil
	}

	rows, err := p.filings.dayHead(ctx, day)
	if err != nil {
		if ctx.Err() != nil {
			return sum, ctx.Err()
		}
		sum.fail(err)
		return sum, nil
	}
	if err := p.emitRows(ctx, day, rows, p.now(), &sum); err != nil {
		return sum, err
	}

	// Receipts not on the day's first page: look up their filers. Filers not
	// tried for longest go first, newest receipt first among equals, so a filer
	// whose lookup keeps failing cannot hold the whole queue.
	var corps []string
	seenCorp := map[string]bool{}
	for _, pr := range p.pendingNewestFirst() {
		if pr.CorpCode != "" && !seenCorp[pr.CorpCode] {
			seenCorp[pr.CorpCode] = true
			corps = append(corps, pr.CorpCode)
		}
	}
	sort.SliceStable(corps, func(i, j int) bool { return p.corpTriedAt[corps[i]] < p.corpTriedAt[corps[j]] })
	read := map[string]bool{}
	for i, corp := range corps {
		if i >= p.corpCallsCycle {
			break
		}
		p.corpTriedAt[corp] = p.cycleNo
		rows, err := p.filings.corpDay(ctx, day, corp)
		if err != nil {
			if ctx.Err() != nil {
				return sum, ctx.Err()
			}
			sum.fail(err)
			if errors.Is(err, errBudget) || FailureCode(err) == codeQuota {
				break
			}
			continue
		}
		read[corp] = true
		if err := p.emitRows(ctx, day, rows, p.now(), &sum); err != nil {
			return sum, err
		}
	}
	// A miss is a receipt absent from a successful official read of its filer
	// (or with no filer code, absent from the day page). DART can list a
	// filing on dsac001 before list.json carries it, so it is not dropped at
	// once. A receipt an official response returned has left pending for the
	// write queue and is never a miss.
	for _, pr := range p.pendingNewestFirst() {
		if pr.CorpCode != "" && !read[pr.CorpCode] {
			continue
		}
		pr.misses++
		if pr.misses >= p.maxMisses {
			p.finish(pr.No)
			sum.GaveUp++
			p.logger.Warn("DART receipt not in the official list", "rcept_no", pr.No)
		}
	}
	return sum, nil
}

// emitRows normalizes every pending receipt found in rows once, at this
// response, moves it to the write queue and stores it.
func (p *poller) emitRows(ctx context.Context, day time.Time, rows []map[string]any, receivedAt time.Time, sum *cycleSummary) error {
	for _, row := range rows {
		no := field(row, "rcept_no")
		pr := p.pending[no]
		if pr == nil {
			continue
		}
		p.finish(no)
		joined, _ := joinReceiptTime(row, day, pr.Time)
		ev, err := normalize(joined, receivedAt)
		if err != nil {
			sum.Unparseable++
			p.logger.Warn("unparseable DART list row", "rcept_no", no, "error", err.Error())
			continue
		}
		q := &queuedRow{ev: ev}
		p.queue[no] = q
		if err := p.store(ctx, q, sum); err != nil {
			return err
		}
	}
	return nil
}

// store writes a queued row unless the cycle's write allowance is used up. A
// row not written stays queued for a later cycle.
func (p *poller) store(ctx context.Context, q *queuedRow, sum *cycleSummary) error {
	if p.writing >= writeAllowance {
		return nil
	}
	p.attempts++
	q.attempt = p.attempts
	ev := &q.ev
	start := p.now()
	inserted, err := p.out.write(ctx, *ev)
	p.writing += p.now().Sub(start)
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		sum.fail(err)
		p.logger.Warn("DART filing write failed; retrying next cycle", "rcept_no", ev.SourceEventID, "error", err.Error())
		return nil
	}
	delete(p.queue, ev.SourceEventID)
	if inserted {
		sum.Inserted++
	} else {
		sum.Present++
	}
	if ev.Timed() {
		sum.Timed++
	} else {
		sum.DateOnly++
	}
	return nil
}

// queuedLeastRecentlyTried orders the queue so that a row which keeps failing
// cannot hold back the others; receipt number breaks ties.
func (p *poller) queuedLeastRecentlyTried() []*queuedRow {
	out := make([]*queuedRow, 0, len(p.queue))
	for _, q := range p.queue {
		out = append(out, q)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].attempt != out[j].attempt {
			return out[i].attempt < out[j].attempt
		}
		return out[i].ev.SourceEventID < out[j].ev.SourceEventID
	})
	return out
}

func (p *poller) pendingNumbers() []string {
	out := make([]string, 0, len(p.pending))
	for no := range p.pending {
		out = append(out, no)
	}
	sort.Strings(out)
	return out
}

// pendingNewestFirst orders by receipt time, newest first; untimed receipts
// last; receipt number breaks ties.
func (p *poller) pendingNewestFirst() []*pendingReceipt {
	out := make([]*pendingReceipt, 0, len(p.pending))
	for _, pr := range p.pending {
		out = append(out, pr)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Time != out[j].Time {
			return out[i].Time > out[j].Time
		}
		return out[i].No > out[j].No
	})
	return out
}

func receiptInstant(day time.Time, hhmm string) time.Time {
	t, err := time.ParseInLocation("15:04", hhmm, kst.Zone)
	if err != nil {
		return day
	}
	return day.Add(time.Duration(t.Hour())*time.Hour + time.Duration(t.Minute())*time.Minute)
}

// run calls cycle immediately and then on every interval tick inside the
// active KST window [from, to), until ctx ends.
func (p *poller) run(ctx context.Context, interval time.Duration, from, to time.Duration) error {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		now := p.now().In(kst.Zone)
		offset := time.Duration(now.Hour())*time.Hour + time.Duration(now.Minute())*time.Minute + time.Duration(now.Second())*time.Second
		if offset >= from && offset < to {
			sum, err := p.cycle(ctx)
			if err != nil {
				return err
			}
			p.logger.Info("DART intraday cycle", "summary", sum)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}
