package usminute

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"sort"
	"strings"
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
	// RetryPending is the number of rows of failed groups kept for a future
	// flush, including recovery overflow. RetryRecoveryOverflow is the part of
	// that total held outside the bounded active retry queue because live rows
	// have priority for its capacity. RetryDropped counts ordinary rows dropped
	// because even the newest ordinary rows exceed the cap (oldest first).
	RetryPending          int `json:"retry_pending,omitempty"`
	RetryRecoveryOverflow int `json:"retry_recovery_overflow,omitempty"`
	RetryDropped          int `json:"retry_dropped,omitempty"`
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
	// retry holds rows of groups the store refused. The poller's fingerprint
	// dedupe does not re-emit an unchanged row merely because its insert failed,
	// so without this queue the row would stay missing until a restart, where the
	// Python collector's next run would have read it again. Re-inserting is safe:
	// a genuine first receipt is never replaced.
	retry []Row
	// recoveryOverflow holds backfill rows that do not fit in the bounded retry
	// queue once live rows have priority. They remain resumable delivery state:
	// they are re-admitted when insertions free capacity and are never dropped
	// merely for being old recovery evidence.
	recoveryOverflow []Row
	report           Report
	// backfillPending counts rows that Write accepted for the backfill batch
	// class but whose mode has not yet delivered durably. It is keyed by table
	// key because the poller asks by original bar, not by row instance.
	backfillPending map[Key]int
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
	sink := &Sink{config: config, backfillPending: make(map[Key]int)}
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
	batchID := s.batchID
	if bar.Backfill {
		// The hk 8715 bridge treats batch ids containing "backfill" as not
		// proving a genuine first receipt.
		batchID += "-backfill"
	}
	row, err := FromBar(bar, received, batchID)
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
	if bar.Backfill {
		s.backfillPending[row.Key()]++
	}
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
		s.acknowledgeRows(rows)
		return nil
	case ModeWrite:
		s.insert(rows)
	}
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
	if s.config.Mode == ModeShadow {
		// Shadow mode's durable destination is the file itself; acknowledge only
		// after its flush succeeded. In write mode the database transaction, not
		// the diagnostic shadow line, is the durable delivery being tracked.
		s.acknowledgeRows(rows)
	}
	return nil
}

func (s *Sink) acknowledgeRows(rows []Row) {
	for _, row := range rows {
		if !isBackfillBatch(row.BatchID) {
			continue
		}
		key := row.Key()
		if s.backfillPending[key] <= 1 {
			delete(s.backfillPending, key)
		} else {
			s.backfillPending[key]--
		}
	}
}

func isBackfillBatch(batchID string) bool {
	return strings.Contains(batchID, "backfill")
}

// DeliveryAcknowledged implements marketminute.DeliveryAcknowledger for a
// recovered row. The row is acknowledged only when no copy of its table key is
// still waiting for this process to deliver it durably.
func (s *Sink) DeliveryAcknowledged(bar marketminute.Bar) bool {
	venue, ok := TableVenue(bar.Venue)
	if !ok {
		// A bar outside this writer's market was never accepted into its durable
		// retry state, so it does not block recovery of another market sharing a
		// composite sink.
		return true
	}
	key := Key{
		TimeUTC: bar.TimeUTC.UTC(),
		Symbol:  DBSymbol(strings.ToUpper(strings.TrimSpace(bar.Symbol))),
		Venue:   venue,
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.backfillPending[key] == 0
}

func (s *Sink) insert(rows []Row) {
	ctx, cancel := context.WithTimeout(context.Background(), s.config.FlushTimeout)
	defer cancel()
	// Earlier failures go first so their first receipts land before newer rows.
	all := append(s.retry, rows...)
	s.retry = nil
	for _, group := range groupRows(all) {
		inserted, err := s.config.Store.Insert(ctx, group)
		if err != nil {
			class := ErrorClass(err)
			s.report.WriteErrors = append(s.report.WriteErrors, WriteError{Symbol: group[0].Symbol, Venue: group[0].Venue, Rows: len(group), Class: class})
			s.logf("usminute: insert failed symbol=%s venue=%s rows=%d class=%s", group[0].Symbol, group[0].Venue, len(group), class)
			s.retry = append(s.retry, group...)
			continue
		}
		s.acknowledgeRows(group)
		s.report.Inserted += inserted
		s.report.AlreadyPresent += len(group) - inserted
	}
	s.rebalanceRetry()
	s.report.RetryPending = len(s.retry) + len(s.recoveryOverflow)
	s.report.RetryRecoveryOverflow = len(s.recoveryOverflow)
}

// rebalanceRetry applies the bounded retry budget. Live rows have priority:
// the newest ordinary rows may use the whole cap, and recovery rows use only
// the capacity they leave. Excess recovery rows are not dropped; they stay in
// recoveryOverflow so durable backfill completion remains truthful while a
// database outage cannot evict the newest live receipts. If even ordinary rows
// exceed the cap, the oldest ordinary rows are dropped first.
func (s *Sink) rebalanceRetry() {
	if len(s.recoveryOverflow) > 0 {
		s.retry = append(append([]Row(nil), s.recoveryOverflow...), s.retry...)
		s.recoveryOverflow = nil
	}
	if len(s.retry) == 0 {
		return
	}
	sort.SliceStable(s.retry, func(i, j int) bool { return s.retry[i].RetrievedAt.Before(s.retry[j].RetrievedAt) })
	ordinary := make([]int, 0, len(s.retry))
	recovery := make([]int, 0, len(s.retry))
	for index, row := range s.retry {
		if isBackfillBatch(row.BatchID) {
			recovery = append(recovery, index)
		} else {
			ordinary = append(ordinary, index)
		}
	}
	ordinaryDrop := 0
	if len(ordinary) > maxRetryRows {
		ordinaryDrop = len(ordinary) - maxRetryRows
	}
	ordinaryKept := len(ordinary) - ordinaryDrop
	recoveryAllowance := maxRetryRows - ordinaryKept
	if recoveryAllowance < 0 {
		recoveryAllowance = 0
	}
	keep := make(map[int]bool, ordinaryKept+recoveryAllowance)
	for _, index := range ordinary[ordinaryDrop:] {
		keep[index] = true
	}
	for _, index := range recovery[:min(len(recovery), recoveryAllowance)] {
		keep[index] = true
	}
	kept := make([]Row, 0, len(keep))
	for index, row := range s.retry {
		if keep[index] {
			kept = append(kept, row)
		}
	}
	overflow := make([]Row, 0, len(recovery)-min(len(recovery), recoveryAllowance))
	for _, index := range recovery[min(len(recovery), recoveryAllowance):] {
		overflow = append(overflow, s.retry[index])
	}
	s.retry = kept
	s.recoveryOverflow = overflow
	s.report.RetryDropped += ordinaryDrop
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
