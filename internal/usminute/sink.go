package usminute

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"sort"
	"sync"
	"time"

	"github.com/mgh3326/fillwire/internal/marketminute"
)

// Mode selects what the writer does with the rows it builds.
type Mode string

const (
	// ModeOff builds nothing. It is the default.
	ModeOff Mode = "off"
	// ModeDry builds and counts rows without writing them anywhere.
	ModeDry Mode = "dry"
	// ModeShadow appends the rows it would insert to a JSONL file.
	ModeShadow Mode = "shadow"
	// ModeWrite inserts the rows (and appends them to JSONL when a shadow
	// file is also configured).
	ModeWrite Mode = "write"
)

// ParseMode accepts off, dry, shadow and write.
func ParseMode(raw string) (Mode, error) {
	switch Mode(raw) {
	case ModeOff, ModeDry, ModeShadow, ModeWrite:
		return Mode(raw), nil
	default:
		return "", fmt.Errorf("usminute: mode %q must be off, dry, shadow or write", raw)
	}
}

// Store inserts one group of rows of a single symbol and venue in one
// transaction and returns how many rows it wrote: new keys, and stored rows
// that had no genuine receipt and took this one. A genuine first receipt is
// left as it is.
type Store interface {
	Insert(ctx context.Context, rows []Row) (int, error)
}

// Report is the writer's per-flush summary, added to the poll report.
type Report struct {
	Mode           Mode           `json:"mode"`
	BatchID        string         `json:"batch_id,omitempty"`
	Rows           int            `json:"rows"`
	WouldWrite     int            `json:"would_write,omitempty"`
	Shadowed       int            `json:"shadowed,omitempty"`
	Inserted       int            `json:"inserted,omitempty"`
	AlreadyPresent int            `json:"already_present,omitempty"`
	Refused        int            `json:"refused,omitempty"`
	OtherMarket    int            `json:"other_market,omitempty"`
	ByVenue        map[string]int `json:"by_venue,omitempty"`
	WriteErrors    []WriteError   `json:"write_errors,omitempty"`
	// RetryPending is the number of rows of failed groups kept for the next
	// flush; RetryDropped counts rows dropped because the retry queue was
	// full (oldest first).
	RetryPending int `json:"retry_pending,omitempty"`
	RetryDropped int `json:"retry_dropped,omitempty"`
}

// WriteError reports one symbol x venue group the store refused. Class is a
// closed word; a driver message (which can carry a DSN fragment or a value)
// is never reported.
type WriteError struct {
	Symbol string `json:"symbol"`
	Venue  string `json:"venue"`
	Rows   int    `json:"rows"`
	Class  string `json:"class"`
}

// Config wires a Sink.
type Config struct {
	Mode Mode
	// Store is required in write mode and unused otherwise.
	Store Store
	// Shadow is required in shadow mode; in write mode it is optional and
	// records every row the writer offered to the store.
	Shadow io.Writer
	// Clock is the fallback receipt for a bar without ReceivedAt.
	Clock func() time.Time
	// FlushTimeout bounds one flush's inserts. Zero takes 30 s. Flush runs on
	// a background context so rows received before a shutdown are still
	// written.
	FlushTimeout time.Duration
	// Logf receives one line per refused bar or failed group. Optional.
	Logf func(format string, args ...any)
}

// Sink is a marketminute.Sink: it turns US bars into table rows as the poller
// writes them, and hands them to dry / shadow / write at Flush, one
// transaction per symbol x venue like the Python collector. Bars of another
// market are counted and dropped.
type Sink struct {
	mu      sync.Mutex
	config  Config
	shadow  *bufio.Writer
	batchID string
	pending []Row
	// retry holds rows of groups the store refused. The poller never
	// re-emits a row below its watermark, so without this a failed insert
	// would stay missing until a restart, where the Python collector's next
	// run would have read it again. Re-inserting is safe: a genuine first receipt
	// is never replaced.
	retry  []Row
	report Report
}

// maxRetryRows bounds the retry queue (about two hours of 150 symbols).
const maxRetryRows = 20000

// ErrStoreRequired reports write mode without a store.
var ErrStoreRequired = errors.New("usminute: write mode needs a store")

// ErrShadowRequired reports shadow mode without a shadow file.
var ErrShadowRequired = errors.New("usminute: shadow mode needs a shadow file")

const defaultFlushTimeout = 30 * time.Second

// NewSink validates the configuration. Off mode is refused: the caller does
// not build a sink at all when the writer is off.
func NewSink(config Config) (*Sink, error) {
	switch config.Mode {
	case ModeDry:
	case ModeShadow:
		if config.Shadow == nil {
			return nil, ErrShadowRequired
		}
	case ModeWrite:
		if config.Store == nil {
			return nil, ErrStoreRequired
		}
	default:
		return nil, fmt.Errorf("usminute: a sink needs mode dry, shadow or write, not %q", config.Mode)
	}
	if config.Clock == nil {
		config.Clock = time.Now
	}
	if config.FlushTimeout <= 0 {
		config.FlushTimeout = defaultFlushTimeout
	}
	sink := &Sink{config: config}
	if config.Shadow != nil {
		sink.shadow = bufio.NewWriterSize(config.Shadow, 64*1024)
	}
	sink.reset(NewBatchID(config.Clock()))
	return sink, nil
}

func (s *Sink) reset(batchID string) {
	s.batchID = batchID
	s.report = Report{Mode: s.config.Mode, BatchID: batchID, ByVenue: map[string]int{}}
}

// StartBatch begins a new batch_id (one per poll, as one Python collector run
// has one) and returns the previous batch's report. Rows not yet flushed are
// flushed first.
func (s *Sink) StartBatch(now time.Time) (Report, error) {
	err := s.Flush()
	s.mu.Lock()
	defer s.mu.Unlock()
	previous := s.report
	s.reset(NewBatchID(now))
	return previous, err
}

// Snapshot returns the current batch's report so far.
func (s *Sink) Snapshot() Report {
	s.mu.Lock()
	defer s.mu.Unlock()
	copied := s.report
	copied.ByVenue = make(map[string]int, len(s.report.ByVenue))
	for venue, count := range s.report.ByVenue {
		copied.ByVenue[venue] = count
	}
	copied.WriteErrors = append([]WriteError(nil), s.report.WriteErrors...)
	return copied
}

// Write implements marketminute.Sink. It never fails on a refused bar: the bar
// is counted and logged, and the poll goes on.
func (s *Sink) Write(_ context.Context, bar marketminute.Bar) error {
	received := bar.ReceivedAt
	if received.IsZero() {
		received = s.config.Clock()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	row, err := FromBar(bar, received, s.batchID)
	switch {
	case errors.Is(err, ErrNotUS):
		s.report.OtherMarket++
		return nil
	case err != nil:
		s.report.Refused++
		s.logf("usminute: %v", err)
		return nil
	}
	s.pending = append(s.pending, row)
	s.report.Rows++
	s.report.ByVenue[row.Venue]++
	return nil
}

func (s *Sink) logf(format string, args ...any) {
	if s.config.Logf != nil {
		s.config.Logf(format, args...)
	}
}

// Flush hands the pending rows to the mode. In write mode each symbol x venue
// group is its own transaction: a refused group is reported and the others are
// still written. A shadow-file failure is returned.
func (s *Sink) Flush() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	rows := s.pending
	s.pending = nil
	if len(rows) == 0 && len(s.retry) == 0 {
		if s.shadow != nil {
			return s.shadow.Flush()
		}
		return nil
	}
	switch s.config.Mode {
	case ModeDry:
		s.report.WouldWrite += len(rows)
		return nil
	case ModeWrite:
		s.insert(rows)
	}
	return s.writeShadow(rows)
}

// WriteBackfill commits recovered rows directly. The live queue never owns
// these rows. Even when a live fingerprint repeats, the store must confirm
// the key because its earlier live insert may have failed.
func (s *Sink) WriteBackfill(ctx context.Context, bars, fresh []marketminute.Bar) error {
	if len(bars) == 0 || bars[0].Venue == "KRX" || bars[0].Venue == "NTX" {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	encode := func(bars []marketminute.Bar) ([]Row, error) {
		rows := make([]Row, 0, len(bars))
		for _, bar := range bars {
			row, err := FromBar(bar, bar.ReceivedAt, "backfill-"+s.batchID)
			if err != nil {
				return nil, err
			}
			rows = append(rows, row)
		}
		return rows, nil
	}
	rows, err := encode(fresh)
	if err != nil {
		return err
	}
	if s.config.Mode == ModeWrite {
		all, err := encode(bars)
		if err != nil {
			return err
		}
		writeCtx, cancel := context.WithTimeout(ctx, s.config.FlushTimeout)
		defer cancel()
		if err := s.insertGroup(writeCtx, all, true); err != nil {
			return err
		}
	}
	s.report.Rows += len(rows)
	for _, row := range rows {
		s.report.ByVenue[row.Venue]++
	}
	if s.config.Mode == ModeDry {
		s.report.WouldWrite += len(rows)
		return nil
	}
	return s.writeShadow(rows)
}

func (s *Sink) writeShadow(rows []Row) error {
	if s.shadow == nil || len(rows) == 0 {
		return nil
	}
	for _, row := range rows {
		line, err := json.Marshal(row)
		if err != nil {
			return err
		}
		if _, err := s.shadow.Write(append(line, '\n')); err != nil {
			return fmt.Errorf("usminute: shadow file write failed")
		}
	}
	s.report.Shadowed += len(rows)
	if err := s.shadow.Flush(); err != nil {
		return fmt.Errorf("usminute: shadow file write failed")
	}
	return nil
}

func (s *Sink) insert(rows []Row) {
	ctx, cancel := context.WithTimeout(context.Background(), s.config.FlushTimeout)
	defer cancel()
	// Earlier failures go first so their first receipts land before newer rows.
	all := append(s.retry, rows...)
	s.retry = nil
	for _, group := range groupRows(all) {
		if err := s.insertGroup(ctx, group, false); err != nil {
			s.retry = append(s.retry, group...)
		}
	}
	if over := len(s.retry) - maxRetryRows; over > 0 {
		sort.SliceStable(s.retry, func(i, j int) bool { return s.retry[i].RetrievedAt.Before(s.retry[j].RetrievedAt) })
		s.retry = append([]Row(nil), s.retry[over:]...)
		s.report.RetryDropped += over
	}
	s.report.RetryPending = len(s.retry)
}

func (s *Sink) insertGroup(ctx context.Context, group []Row, backfill bool) error {
	insert := s.config.Store.Insert
	if store, ok := s.config.Store.(interface {
		InsertBackfill(context.Context, []Row) (int, error)
	}); backfill && ok {
		insert = store.InsertBackfill
	}
	inserted, err := insert(ctx, group)
	if err != nil {
		class := ErrorClass(err)
		s.report.WriteErrors = append(s.report.WriteErrors, WriteError{Symbol: group[0].Symbol, Venue: group[0].Venue, Rows: len(group), Class: class})
		s.logf("usminute: insert failed symbol=%s venue=%s rows=%d class=%s", group[0].Symbol, group[0].Venue, len(group), class)
		return err
	}
	s.report.Inserted += inserted
	s.report.AlreadyPresent += len(group) - inserted
	return nil
}

// groupRows splits rows into symbol x venue groups in first-seen order.
func groupRows(rows []Row) [][]Row {
	index := map[[2]string]int{}
	var groups [][]Row
	for _, row := range rows {
		key := [2]string{row.Symbol, row.Venue}
		position, ok := index[key]
		if !ok {
			position = len(groups)
			index[key] = position
			groups = append(groups, nil)
		}
		groups[position] = append(groups[position], row)
	}
	return groups
}
