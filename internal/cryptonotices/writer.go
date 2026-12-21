package cryptonotices

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/mgh3326/fillwire/internal/netpolicy"
)

// Revision is the latest revision header the writer compares before appending.
type Revision struct {
	RevisionSeq int
	ContentHash string
	ObservedAt  time.Time
}

// RevisionRecord is one inserted market_event_revisions row.
type RevisionRecord struct {
	Source            string
	Category          string
	Market            string
	SourceEventID     string
	RevisionSeq       int
	ContentHash       string
	ProviderCreatedAt time.Time
	ProviderUpdatedAt *time.Time
	ObservedAt        time.Time
	RawPayload        map[string]any
}

// Tx is one provider transaction. The collector commits it per provider and
// rolls it back on any provider error, as auto_trader does with its session.
type Tx interface {
	UpbitTickers(ctx context.Context) (map[string]bool, error)
	ExistingIDs(ctx context.Context, source string) (map[string]bool, error)
	AdvisoryLock(ctx context.Context, lockID int64) error
	LatestRevision(ctx context.Context, source, category, market, sourceEventID string) (*Revision, error)
	AppendRevision(ctx context.Context, record RevisionRecord) (bool, error)
	UpsertEvent(ctx context.Context, notice Notice, clearSymbol bool) error
	Commit(ctx context.Context) error
	Rollback(ctx context.Context) error
}

// Store begins one transaction per provider.
type Store interface {
	Begin(ctx context.Context) (Tx, error)
}

const (
	writerRole = "at_marketdata_writer"
	// DefaultRole is the market-data writer group role.
	DefaultRole = writerRole
)

// PGStore writes the Auto Trader market event tables under at_marketdata_writer.
type PGStore struct{ pool *pgxpool.Pool }

var (
	// ErrWrongRole is a login that cannot SET ROLE to the market-data writer.
	ErrWrongRole = errors.New("cryptonotices: database session cannot act as the market-data writer group")
	// ErrDSN is a missing or refused writer DSN.
	ErrDSN = errors.New("cryptonotices: database DSN refused")
)

func parseDSN(dsn string) (*pgxpool.Config, error) {
	if strings.TrimSpace(dsn) == "" {
		return nil, fmt.Errorf("%w: empty", ErrDSN)
	}
	config, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, fmt.Errorf("%w: not a valid DSN", ErrDSN)
	}
	conn := config.ConnConfig
	attempts := []*pgconn.FallbackConfig{{Host: conn.Host, Port: conn.Port, TLSConfig: conn.TLSConfig}}
	attempts = append(attempts, conn.Fallbacks...)
	for _, attempt := range attempts {
		if strings.HasPrefix(attempt.Host, "/") || netpolicy.IsLoopbackHost(attempt.Host) {
			continue
		}
		if attempt.TLSConfig == nil {
			return nil, fmt.Errorf("%w: a remote host needs sslmode=require, verify-ca or verify-full", ErrDSN)
		}
	}
	config.MaxConns = 2
	return config, nil
}

type roleSession interface {
	Exec(ctx context.Context, sql string, arguments ...any) (pgconn.CommandTag, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

func assumeRole(ctx context.Context, session roleSession, role string) error {
	if role == "" {
		return nil
	}
	if _, err := session.Exec(ctx, "SET ROLE "+pgx.Identifier{role}.Sanitize()); err != nil {
		return fmt.Errorf("%w: SET ROLE refused", ErrWrongRole)
	}
	var current string
	if err := session.QueryRow(ctx, "SELECT current_user").Scan(&current); err != nil {
		return fmt.Errorf("%w: role check failed", ErrWrongRole)
	}
	if current != role {
		return fmt.Errorf("%w: wrong role", ErrWrongRole)
	}
	return nil
}

// OpenPG connects a writer pool whose every connection runs as role.
func OpenPG(ctx context.Context, dsn, role string) (*PGStore, error) {
	config, err := parseDSN(dsn)
	if err != nil {
		return nil, err
	}
	config.AfterConnect = func(ctx context.Context, conn *pgx.Conn) error {
		return assumeRole(ctx, conn, role)
	}
	pool, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		return nil, errors.New("cryptonotices: database connect failed")
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		if errors.Is(err, ErrWrongRole) {
			return nil, err
		}
		return nil, errors.New("cryptonotices: database connect failed")
	}
	return &PGStore{pool: pool}, nil
}

// Close closes the pool.
func (s *PGStore) Close() { s.pool.Close() }

// Pool exposes the underlying pool for tests.
func (s *PGStore) Pool() *pgxpool.Pool { return s.pool }

// Begin starts one provider transaction.
func (s *PGStore) Begin(ctx context.Context) (Tx, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, storeError("begin transaction failed")
	}
	return &pgTx{tx: tx}, nil
}

type pgTx struct{ tx pgx.Tx }

func (t *pgTx) Commit(ctx context.Context) error {
	if err := t.tx.Commit(ctx); err != nil {
		return storeError("commit failed")
	}
	return nil
}

func (t *pgTx) Rollback(ctx context.Context) error {
	return t.tx.Rollback(ctx)
}

func (t *pgTx) UpbitTickers(ctx context.Context) (map[string]bool, error) {
	rows, err := t.tx.Query(ctx, `SELECT base_currency FROM public.upbit_symbol_universe`)
	if err != nil {
		return nil, storeError("read Upbit universe failed")
	}
	values, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return nil, storeError("read Upbit universe failed")
	}
	out := make(map[string]bool, len(values))
	for _, value := range values {
		out[value] = true
	}
	return out, nil
}

func (t *pgTx) ExistingIDs(ctx context.Context, source string) (map[string]bool, error) {
	rows, err := t.tx.Query(ctx, `
SELECT source_event_id FROM public.market_events
WHERE source = $1 AND category = $2 AND market = $3 AND source_event_id IS NOT NULL`,
		source, Category, Market)
	if err != nil {
		return nil, storeError("read stored notice ids failed")
	}
	values, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return nil, storeError("read stored notice ids failed")
	}
	out := make(map[string]bool, len(values))
	for _, value := range values {
		out[value] = true
	}
	return out, nil
}

func (t *pgTx) AdvisoryLock(ctx context.Context, lockID int64) error {
	if _, err := t.tx.Exec(ctx, "SELECT pg_advisory_xact_lock($1::bigint)", lockID); err != nil {
		return storeError("revision lock failed")
	}
	return nil
}

func (t *pgTx) LatestRevision(ctx context.Context, source, category, market, sourceEventID string) (*Revision, error) {
	var rev Revision
	err := t.tx.QueryRow(ctx, `
SELECT revision_seq, content_hash, observed_at
FROM public.market_event_revisions
WHERE source = $1 AND category = $2 AND market = $3 AND source_event_id = $4
ORDER BY revision_seq DESC LIMIT 1`, source, category, market, sourceEventID).
		Scan(&rev.RevisionSeq, &rev.ContentHash, &rev.ObservedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, storeError("read latest revision failed")
	}
	return &rev, nil
}

func nullableString(value *string) any {
	if value == nil {
		return nil
	}
	return *value
}

func nullableTime(value *time.Time) any {
	if value == nil {
		return nil
	}
	return value.UTC()
}

var (
	sensitiveKeyRE      = regexp.MustCompile(`(?i)(api[_-]?key|secret|authorization|token|account[_-]?no|account[_-]?number|account[_-]?id|account[_-]?identifier|email|passwd|password|credential)`)
	authorizationTextRE = regexp.MustCompile(`(?i)(\b(?:authorization|bearer)\b\s*[:=]?\s*)((?:bearer\s+)?\S+)`)
	jsonSensitiveRE     = regexp.MustCompile(`(?i)("(?:api[_-]?key|secret|token|account[_-]?no|account[_-]?number|account[_-]?id|account[_-]?identifier|email|passwd|password|credential)"\s*:\s*")([^"]*)(")`)
	sensitiveTextRE     = regexp.MustCompile(`(?i)(\b(?:api[_-]?key|secret|token|account[_-]?no|account[_-]?number|account[_-]?id|account[_-]?identifier|email|passwd|password|credential)\b\s*[:=]\s*)([^\s,;]+)`)
)

func redactText(text string) string {
	text = authorizationTextRE.ReplaceAllString(text, "${1}[REDACTED]")
	text = jsonSensitiveRE.ReplaceAllString(text, "${1}[REDACTED]${3}")
	return sensitiveTextRE.ReplaceAllString(text, "${1}[REDACTED]")
}

// redactPayload mirrors auto_trader _redact_sensitive_keys before a payload is
// stored. The content hash is always computed on the unredacted provider row.
func redactPayload(value any) any {
	switch v := value.(type) {
	case map[string]any:
		out := make(map[string]any, len(v))
		for k, item := range v {
			if sensitiveKeyRE.MatchString(k) {
				out[k] = "[REDACTED]"
			} else {
				out[k] = redactPayload(item)
			}
		}
		return out
	case []any:
		out := make([]any, len(v))
		for i, item := range v {
			out[i] = redactPayload(item)
		}
		return out
	case string:
		return redactText(v)
	default:
		return value
	}
}

func payloadJSON(raw map[string]any) ([]byte, error) {
	encoded, err := canonicalJSON(redactPayload(raw))
	if err != nil {
		return nil, storeError("encode raw payload failed")
	}
	return encoded, nil
}

func (t *pgTx) AppendRevision(ctx context.Context, record RevisionRecord) (bool, error) {
	raw, err := payloadJSON(record.RawPayload)
	if err != nil {
		return false, err
	}
	var id int64
	err = t.tx.QueryRow(ctx, `
INSERT INTO public.market_event_revisions
  (source, category, market, source_event_id, revision_seq, content_hash,
   provider_created_at, provider_updated_at, observed_at, raw_payload_json)
VALUES ($1, $2, $3, $4, $5, $6, $7::timestamptz, $8::timestamptz, $9::timestamptz, $10::jsonb)
ON CONFLICT DO NOTHING
RETURNING id`,
		record.Source, record.Category, record.Market, record.SourceEventID,
		record.RevisionSeq, record.ContentHash,
		record.ProviderCreatedAt.UTC(), nullableTime(record.ProviderUpdatedAt),
		record.ObservedAt.UTC(), string(raw)).Scan(&id)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, storeError("insert revision failed")
	}
	return true, nil
}

// UpsertEvent is auto_trader upsert_event_with_values for a crypto notice:
// the provider-keyed insert, update set without first_received_at, and the
// notice symbol clearing rule.
func (t *pgTx) UpsertEvent(ctx context.Context, ev Notice, clearSymbol bool) error {
	raw, err := payloadJSON(ev.RawPayload)
	if err != nil {
		return err
	}
	symbolClause := ""
	switch {
	case ev.Symbol != nil:
		symbolClause = "symbol = EXCLUDED.symbol,\n  "
	case clearSymbol:
		symbolClause = "symbol = NULL,\n  "
	}
	statement := `
INSERT INTO public.market_events
  (category, market, symbol, title, event_date, release_time_utc, release_time_local,
   source_timezone, time_hint, status, source, source_event_id, source_url,
   provider_created_at, provider_created_raw, provider_updated_at, provider_updated_raw,
   first_received_at, fetched_at, raw_payload_json)
VALUES
  ($1, $2, $3::text, $4, $5::date, $6::timestamptz, $7::timestamp,
   $8, $9, $10, $11, $12, $13,
   $14::timestamptz, $15, $16::timestamptz, $17,
   $18::timestamptz, $19::timestamptz, $20::jsonb)
ON CONFLICT (source, category, market, source_event_id) WHERE source_event_id IS NOT NULL DO UPDATE SET
  ` + symbolClause + `title = EXCLUDED.title,
  release_time_utc = EXCLUDED.release_time_utc,
  release_time_local = EXCLUDED.release_time_local,
  source_timezone = EXCLUDED.source_timezone,
  time_hint = EXCLUDED.time_hint,
  status = EXCLUDED.status,
  source_url = EXCLUDED.source_url,
  raw_payload_json = EXCLUDED.raw_payload_json,
  fetched_at = EXCLUDED.fetched_at,
  provider_created_at = EXCLUDED.provider_created_at,
  provider_created_raw = EXCLUDED.provider_created_raw,
  provider_updated_at = EXCLUDED.provider_updated_at,
  provider_updated_raw = EXCLUDED.provider_updated_raw,
  event_date = EXCLUDED.event_date,
  updated_at = now()`
	_, err = t.tx.Exec(ctx, statement,
		ev.Category, ev.Market, nullableString(ev.Symbol), ev.Title, ev.EventDate,
		ev.ReleaseTimeUTC.UTC(), ev.ReleaseTimeLocal, ev.SourceTimezone, ev.TimeHint,
		ev.Status, ev.Source, ev.SourceEventID, ev.SourceURL,
		ev.ProviderCreatedAt.UTC(), ev.ProviderCreatedRaw,
		nullableTime(ev.ProviderUpdatedAt), nullableString(ev.ProviderUpdatedRaw),
		ev.FirstReceivedAt.UTC(), ev.FetchedAt.UTC(), string(raw))
	if err != nil {
		return storeError("upsert market event failed")
	}
	return nil
}

// Compile-time check that PGStore is the write-mode store.
var _ Store = (*PGStore)(nil)
