package krauction

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"regexp"
	"sync"
	"time"

	"github.com/mgh3326/fillwire/internal/krcandles"
)

// Observation is one row plus the record it came from. Record is evidence
// for the shadow file (it lets an unverified field be checked later); it is
// not a table column and write mode does not store it.
type Observation struct {
	Row
	Record string `json:"record"`
}

// Result counts what one write did.
type Result struct {
	// Inserted rows were new keys; AlreadyPresent rows hit ON CONFLICT DO
	// NOTHING and left the first commit untouched. WouldWrite counts rows in
	// dry and shadow mode.
	Inserted       int `json:"inserted"`
	AlreadyPresent int `json:"already_present"`
	WouldWrite     int `json:"would_write"`
}

// Add folds other into r.
func (r *Result) Add(other Result) {
	r.Inserted += other.Inserted
	r.AlreadyPresent += other.AlreadyPresent
	r.WouldWrite += other.WouldWrite
}

// Writer stores a batch of observations. Implementations are safe for
// concurrent use and refuse the whole batch if any row breaks the table's
// constraints.
type Writer interface {
	Write(ctx context.Context, batch []Observation) (Result, error)
}

var sha256Pattern = regexp.MustCompile(`^[0-9a-f]{64}$`)

// ValidateRow holds a row to the table's CHECK constraints, so a refused row
// never reaches the database and a shadow line is always insertable.
func ValidateRow(row Row) error {
	fail := func(what string) error { return fmt.Errorf("%w: %s", ErrRecord, what) }
	if !symbolPattern.MatchString(row.Symbol) {
		return fail("symbol")
	}
	if _, err := time.Parse("2006-01-02", row.SessionDate); err != nil {
		return fail("session_date")
	}
	switch row.Phase {
	case PhaseOpen, PhaseClose, PhaseOther:
	default:
		return fail("phase")
	}
	if venue, ok := VenueOf(row.TRID); !ok || venue != row.Venue {
		return fail("venue and tr_id pair")
	}
	if row.Source != Source {
		return fail("source")
	}
	if !sha256Pattern.MatchString(row.FrameSHA256) {
		return fail("frame_sha256")
	}
	if !batchPattern.MatchString(row.BatchID) {
		return fail("batch_id")
	}
	if row.FirstReceivedAt.IsZero() {
		return fail("first_received_at")
	}
	// The column is NOT NULL with CHECK (jsonb_typeof = 'object'): a nil map
	// would marshal as JSON null.
	if row.FieldReasons == nil {
		return fail("field_reasons must be an object")
	}
	if row.ProviderTimeUTC != nil && row.ProviderTimeRaw == nil {
		return fail("provider_time_utc without provider_time_raw")
	}
	present := map[string]bool{
		"provider_time_raw":   row.ProviderTimeRaw != nil,
		"provider_time_utc":   row.ProviderTimeUTC != nil,
		"expected_price":      row.ExpectedPrice != nil,
		"expected_qty":        row.ExpectedQty != nil,
		"expected_change_pct": row.ExpectedChangePct != nil,
		"best_bid_price":      row.BestBidPrice != nil,
		"best_bid_qty":        row.BestBidQty != nil,
		"best_ask_price":      row.BestAskPrice != nil,
		"best_ask_qty":        row.BestAskQty != nil,
	}
	for _, column := range OptionalColumns {
		if !present[column] && row.FieldReasons[column] == "" {
			return fail("NULL " + column + " without a reason")
		}
	}
	for _, value := range []*string{row.ExpectedPrice, row.ExpectedQty, row.ExpectedChangePct,
		row.BestBidPrice, row.BestBidQty, row.BestAskPrice, row.BestAskQty} {
		if value != nil && !decimalPattern.MatchString(*value) {
			return fail("decimal")
		}
	}
	return nil
}

func validateBatch(batch []Observation) error {
	for _, obs := range batch {
		if err := ValidateRow(obs.Row); err != nil {
			return err
		}
	}
	return nil
}

// DryWriter validates and counts; it writes nothing.
type DryWriter struct{}

// Write implements Writer.
func (DryWriter) Write(_ context.Context, batch []Observation) (Result, error) {
	if err := validateBatch(batch); err != nil {
		return Result{}, err
	}
	return Result{WouldWrite: len(batch)}, nil
}

// ShadowWriter appends one JSON line per observation: every table column
// under its column name, exactly as write mode would insert it, plus the
// raw record. Each batch goes out in one unbuffered write, so a failure
// (a full disk) costs that batch only: no error is remembered, and when the
// failed write left a partial line, the next batch starts on a new line so
// every later line stays whole.
type ShadowWriter struct {
	mu   sync.Mutex
	w    io.Writer
	torn bool
}

// NewShadowWriter wraps w.
func NewShadowWriter(w io.Writer) *ShadowWriter {
	return &ShadowWriter{w: w}
}

// StartOnNewLine makes the next batch begin with a newline: the output
// already ends in a partial line (a process stopped mid-write).
func (s *ShadowWriter) StartOnNewLine() {
	s.mu.Lock()
	s.torn = true
	s.mu.Unlock()
}

// Write implements Writer.
func (s *ShadowWriter) Write(_ context.Context, batch []Observation) (Result, error) {
	if err := validateBatch(batch); err != nil {
		return Result{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	var data []byte
	if s.torn {
		data = append(data, '\n')
	}
	for _, obs := range batch {
		line, err := json.Marshal(obs)
		if err != nil {
			return Result{}, err
		}
		data = append(append(data, line...), '\n')
	}
	n, err := s.w.Write(data)
	if err != nil {
		if n > 0 {
			s.torn = n < len(data)
		}
		return Result{}, err
	}
	s.torn = false
	return Result{WouldWrite: len(batch)}, nil
}

// EndsTorn reports whether the file at path ends in a partial line.
func EndsTorn(path string) (bool, error) {
	file, err := os.Open(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return false, nil
		}
		return false, err
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil || info.Size() == 0 {
		return false, err
	}
	last := make([]byte, 1)
	if _, err := file.ReadAt(last, info.Size()-1); err != nil {
		return false, err
	}
	return last[0] != '\n', nil
}

// InsertSQL is the only statement write mode runs against the table: an
// insert that leaves an existing key (and its first_received_at, batch_id
// and values) untouched. Explicit casts pin each parameter's type.
const InsertSQL = `INSERT INTO research.kr_auction_observations
    (symbol, session_date, phase, venue, source, tr_id, frame_sha256,
     provider_time_raw, provider_time_utc, first_received_at,
     expected_price, expected_qty, expected_change_pct,
     best_bid_price, best_bid_qty, best_ask_price, best_ask_qty,
     batch_id, field_reasons)
VALUES
    ($1::text, $2::date, $3::text, $4::text, $5::text, $6::text, $7::text,
     $8::text, $9::timestamptz, $10::timestamptz,
     $11::numeric, $12::numeric, $13::numeric,
     $14::numeric, $15::numeric, $16::numeric, $17::numeric,
     $18::text, $19::jsonb)
ON CONFLICT (symbol, session_date, phase, venue, tr_id, frame_sha256) DO NOTHING`

// Client-side deadlines, as in internal/krcandles: a connection that stops
// answering fails one batch, never the websocket path.
const (
	WriteTimeout   = 20 * time.Second
	CleanupTimeout = 5 * time.Second
	LookupTimeout  = 10 * time.Second
)

// PGWriter inserts each batch in one transaction.
type PGWriter struct {
	db      krcandles.DB
	timeout time.Duration
}

// NewPGWriter wires a writer on db (a krcandles pool, whose every connection
// runs as at_marketdata_writer).
func NewPGWriter(db krcandles.DB) (*PGWriter, error) {
	if db == nil {
		return nil, errors.New("krauction: write mode needs a database")
	}
	return &PGWriter{db: db, timeout: WriteTimeout}, nil
}

// Write implements Writer.
func (w *PGWriter) Write(ctx context.Context, batch []Observation) (result Result, err error) {
	if err := validateBatch(batch); err != nil {
		return Result{}, err
	}
	if len(batch) == 0 {
		return Result{}, nil
	}
	parent := ctx
	ctx, cancel := context.WithTimeout(ctx, w.timeout)
	defer cancel()
	tx, err := w.db.Begin(ctx)
	if err != nil {
		return Result{}, fmt.Errorf("krauction: begin: %w", err)
	}
	defer func() {
		if err != nil {
			cleanup, stop := context.WithTimeout(context.WithoutCancel(parent), CleanupTimeout)
			_ = tx.Rollback(cleanup)
			stop()
		}
	}()
	for _, obs := range batch {
		args, err := InsertArgs(obs.Row)
		if err != nil {
			return Result{}, err
		}
		created, err := tx.Exec(ctx, InsertSQL, args...)
		if err != nil {
			return Result{}, fmt.Errorf("krauction: insert: %w", err)
		}
		if created > 0 {
			result.Inserted++
		} else {
			result.AlreadyPresent++
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return Result{}, fmt.Errorf("krauction: commit: %w", err)
	}
	return result, nil
}

// InsertArgs returns InsertSQL's parameters for row, in column order.
func InsertArgs(row Row) ([]any, error) {
	reasons, err := json.Marshal(row.FieldReasons)
	if err != nil {
		return nil, err
	}
	text := func(value *string) any {
		if value == nil {
			return nil
		}
		return *value
	}
	var providerUTC any
	if row.ProviderTimeUTC != nil {
		providerUTC = row.ProviderTimeUTC.UTC()
	}
	return []any{
		row.Symbol, row.SessionDate, string(row.Phase), row.Venue, row.Source, row.TRID, row.FrameSHA256,
		text(row.ProviderTimeRaw), providerUTC, row.FirstReceivedAt.UTC(),
		text(row.ExpectedPrice), text(row.ExpectedQty), text(row.ExpectedChangePct),
		text(row.BestBidPrice), text(row.BestBidQty), text(row.BestAskPrice), text(row.BestAskQty),
		row.BatchID, string(reasons),
	}, nil
}
