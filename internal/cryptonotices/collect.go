package cryptonotices

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"time"
)

// ProviderReport is auto_trader's per-provider result document.
type ProviderReport struct {
	Fetched                 int     `json:"fetched"`
	Inserted                int     `json:"inserted"`
	Revised                 int     `json:"revised"`
	StoppedAtKnownID        int     `json:"stopped_at_known_id"`
	Truncated               bool    `json:"truncated"`
	PageCap                 *int    `json:"page_cap"`
	OlderHistoryUncollected bool    `json:"older_history_uncollected"`
	StaleObservations       int     `json:"stale_observations"`
	Error                   *string `json:"error"`
}

// CursorEntry is one provider's checkpoint cursor.
type CursorEntry struct {
	NewestSourceEventID string `json:"newest_source_event_id,omitempty"`
	NewestEventAt       string `json:"newest_event_at,omitempty"`
	LastSuccessAt       string `json:"last_success_at,omitempty"`
	LastError           string `json:"last_error,omitempty"`
}

// Source is the crypto notices poller. It implements eventscheduler.Source.
type Source struct {
	Fetcher Fetcher
	Store   Store
	Clock   func() time.Time
	Pages   int
	Logger  *slog.Logger
}

// NewSource builds the crypto notices source. Clock nil uses time.Now, pages 0
// uses the auto_trader default 5 (validated 1..20 by the config parser).
func NewSource(fetcher Fetcher, store Store, pages int, clock func() time.Time, logger *slog.Logger) *Source {
	if clock == nil {
		clock = time.Now
	}
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}
	if pages == 0 {
		pages = 5
	}
	return &Source{Fetcher: fetcher, Store: store, Clock: clock, Pages: pages, Logger: logger}
}

func (s *Source) now() time.Time { return s.Clock().UTC() }

func newReports() map[string]*ProviderReport {
	return map[string]*ProviderReport{
		UpbitSource:   {},
		BithumbSource: {},
	}
}

func summaryOf(reports map[string]*ProviderReport) map[string]ProviderReport {
	out := make(map[string]ProviderReport, len(reports))
	for source, report := range reports {
		out[source] = *report
	}
	return out
}

func errorKind(err error) string {
	var noticeErr *Error
	if errors.As(err, &noticeErr) {
		return noticeErr.Kind
	}
	return KindStore
}

func markProviderFailure(report *ProviderReport, err error) {
	report.Inserted = 0
	report.Revised = 0
	report.StaleObservations = 0
	kind := errorKind(err)
	report.Error = new(kind)
}

func rollbackTx(tx Tx) {
	cleanup, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = tx.Rollback(cleanup)
}

func decodeCursor(previous json.RawMessage) (map[string]CursorEntry, error) {
	cursor := map[string]CursorEntry{}
	if len(previous) == 0 || string(previous) == "null" {
		return cursor, nil
	}
	if err := json.Unmarshal(previous, &cursor); err != nil {
		return nil, contractError("bad_cursor", "checkpoint cursor is invalid")
	}
	return cursor, nil
}

// Poll runs one Upbit and one Bithumb collection, each in its own provider
// transaction, then returns the merged cursor and per-provider report.
func (s *Source) Poll(ctx context.Context, previous json.RawMessage) (json.RawMessage, any, error) {
	reports := newReports()
	cursor, err := decodeCursor(previous)
	if err != nil {
		return nil, summaryOf(reports), err
	}
	pages := s.Pages
	if pages < 1 || pages > 20 {
		pages = 5
	}

	upTx, err := s.Store.Begin(ctx)
	if err != nil {
		return nil, summaryOf(reports), err
	}
	tickers, err := upTx.UpbitTickers(ctx)
	if err != nil {
		rollbackTx(upTx)
		return nil, summaryOf(reports), err
	}

	var firstErr error
	upEntry, upErr := s.collectUpbit(ctx, upTx, tickers, pages, reports[UpbitSource])
	if upErr != nil && ctx.Err() != nil {
		rollbackTx(upTx)
		return nil, summaryOf(reports), ctx.Err()
	}
	if upErr != nil {
		rollbackTx(upTx)
		markProviderFailure(reports[UpbitSource], upErr)
		if firstErr == nil {
			firstErr = upErr
		}
		entry := cursor[UpbitSource]
		entry.LastError = errorKind(upErr)
		cursor[UpbitSource] = entry
	} else {
		if err := upTx.Commit(ctx); err != nil {
			markProviderFailure(reports[UpbitSource], err)
			if firstErr == nil {
				firstErr = err
			}
			if ctx.Err() != nil {
				return nil, summaryOf(reports), ctx.Err()
			}
			entry := cursor[UpbitSource]
			entry.LastError = errorKind(err)
			cursor[UpbitSource] = entry
		} else {
			entry := cursor[UpbitSource]
			entry.LastSuccessAt = upEntry.LastSuccessAt
			entry.LastError = ""
			if upEntry.NewestSourceEventID != "" {
				entry.NewestSourceEventID = upEntry.NewestSourceEventID
				entry.NewestEventAt = upEntry.NewestEventAt
			}
			cursor[UpbitSource] = entry
		}
	}

	biTx, err := s.Store.Begin(ctx)
	if err != nil {
		markProviderFailure(reports[BithumbSource], err)
		entry := cursor[BithumbSource]
		entry.LastError = errorKind(err)
		cursor[BithumbSource] = entry
		if firstErr == nil {
			firstErr = err
		}
	} else {
		biEntry, biErr := s.collectBithumb(ctx, biTx, reports[BithumbSource])
		if biErr != nil && ctx.Err() != nil {
			rollbackTx(biTx)
			return nil, summaryOf(reports), ctx.Err()
		}
		if biErr != nil {
			rollbackTx(biTx)
			markProviderFailure(reports[BithumbSource], biErr)
			if firstErr == nil {
				firstErr = biErr
			}
			entry := cursor[BithumbSource]
			entry.LastError = errorKind(biErr)
			cursor[BithumbSource] = entry
		} else {
			if err := biTx.Commit(ctx); err != nil {
				markProviderFailure(reports[BithumbSource], err)
				if firstErr == nil {
					firstErr = err
				}
				if ctx.Err() != nil {
					return nil, summaryOf(reports), ctx.Err()
				}
				entry := cursor[BithumbSource]
				entry.LastError = errorKind(err)
				cursor[BithumbSource] = entry
			} else {
				entry := cursor[BithumbSource]
				entry.LastSuccessAt = biEntry.LastSuccessAt
				entry.LastError = ""
				if biEntry.NewestSourceEventID != "" {
					entry.NewestSourceEventID = biEntry.NewestSourceEventID
					entry.NewestEventAt = biEntry.NewestEventAt
				}
				cursor[BithumbSource] = entry
			}
		}
	}

	encoded, err := json.Marshal(cursor)
	if err != nil {
		return nil, summaryOf(reports), storeError("encode cursor failed")
	}
	return encoded, summaryOf(reports), firstErr
}

type cursorEntry struct {
	NewestSourceEventID string
	NewestEventAt       string
	LastSuccessAt       string
}

func (s *Source) writeNotice(ctx context.Context, tx Tx, ev Notice, observedAt time.Time) (string, error) {
	if err := tx.AdvisoryLock(ctx, revisionLockID(ev.Source, ev.Category, ev.Market, ev.SourceEventID)); err != nil {
		return "", err
	}
	latest, err := tx.LatestRevision(ctx, ev.Source, ev.Category, ev.Market, ev.SourceEventID)
	if err != nil {
		return "", err
	}
	if latest != nil && latest.ObservedAt.After(observedAt) {
		return "stale", nil
	}
	if latest != nil && latest.ContentHash == ev.ContentHash {
		return "unchanged", nil
	}
	seq := 1
	if latest != nil {
		seq = latest.RevisionSeq + 1
	}
	record := RevisionRecord{
		Source:            ev.Source,
		Category:          ev.Category,
		Market:            ev.Market,
		SourceEventID:     ev.SourceEventID,
		RevisionSeq:       seq,
		ContentHash:       ev.ContentHash,
		ProviderCreatedAt: ev.ProviderCreatedAt,
		ProviderUpdatedAt: ev.ProviderUpdatedAt,
		ObservedAt:        observedAt,
		RawPayload:        ev.RawPayload,
	}
	recorded, err := tx.AppendRevision(ctx, record)
	if err != nil {
		return "", err
	}
	if !recorded {
		return "", runtimeError("revision_conflict", "notice revision was not recorded")
	}
	clearSymbol := ev.Symbol == nil && noticeSymbolShouldClear(ev.Title)
	if err := tx.UpsertEvent(ctx, ev, clearSymbol); err != nil {
		return "", err
	}
	if latest == nil {
		return "inserted", nil
	}
	return "revised", nil
}

func (s *Source) collectUpbit(ctx context.Context, tx Tx, tickers map[string]bool, pages int, report *ProviderReport) (cursorEntry, error) {
	existing, err := tx.ExistingIDs(ctx, UpbitSource)
	if err != nil {
		return cursorEntry{}, err
	}
	seen := map[string]bool{}
	var entry cursorEntry
	process := func(row map[string]any, observed time.Time) (Notice, error) {
		id := lookupIDString(row["id"])
		if seen[id] {
			return Notice{}, nil
		}
		seen[id] = true
		notice, err := NormalizeUpbitNotice(row, tickers, observed)
		if err != nil {
			return Notice{}, err
		}
		report.Fetched++
		status, err := s.writeNotice(ctx, tx, notice, observed)
		if err != nil {
			return Notice{}, err
		}
		switch status {
		case "inserted":
			report.Inserted++
		case "revised":
			report.Revised++
		case "stale":
			report.StaleObservations++
		}
		return notice, nil
	}

	reachedEnd := false
	stoppedOnKnownPage := false
	lastTotalPages := 0
	lastObserved := time.Time{}
	for page := 1; page <= pages; page++ {
		upPage, err := s.Fetcher.FetchUpbitPage(ctx, page)
		if err != nil {
			return cursorEntry{}, err
		}
		observed := s.now()
		lastObserved = observed
		lastTotalPages = upPage.TotalPages
		for _, row := range upPage.Fixed {
			if _, err := process(row, observed); err != nil {
				return cursorEntry{}, err
			}
		}
		pageHasUnseen := false
		for _, row := range upPage.Notices {
			if !existing[lookupIDString(row["id"])] {
				pageHasUnseen = true
			}
			notice, err := process(row, observed)
			if err != nil {
				return cursorEntry{}, err
			}
			if entry.NewestSourceEventID == "" && notice.SourceEventID != "" {
				entry.NewestSourceEventID = notice.SourceEventID
				entry.NewestEventAt = notice.ProviderCreatedAt.UTC().Format(time.RFC3339Nano)
			}
		}
		if len(upPage.Notices) == 0 || page >= upPage.TotalPages {
			reachedEnd = true
			break
		}
		if !pageHasUnseen {
			stoppedOnKnownPage = true
			break
		}
	}
	if stoppedOnKnownPage {
		report.StoppedAtKnownID = 1
		report.OlderHistoryUncollected = true
	} else if !reachedEnd && lastTotalPages > pages {
		report.Truncated = true
		report.PageCap = new(pages)
		report.OlderHistoryUncollected = true
	}
	if !lastObserved.IsZero() {
		entry.LastSuccessAt = lastObserved.Format(time.RFC3339Nano)
	}
	return entry, nil
}

func (s *Source) collectBithumb(ctx context.Context, tx Tx, report *ProviderReport) (cursorEntry, error) {
	existing, err := tx.ExistingIDs(ctx, BithumbSource)
	if err != nil {
		return cursorEntry{}, err
	}
	rows, tickers, err := s.Fetcher.FetchBithumb(ctx)
	if err != nil {
		return cursorEntry{}, err
	}
	observed := s.now()
	var entry cursorEntry
	sawKnown := false
	for _, row := range rows {
		id, err := bithumbNoticeID(row["pc_url"])
		if err != nil {
			return cursorEntry{}, err
		}
		isKnown := existing[id]
		notice, err := NormalizeBithumbNotice(row, tickers, observed)
		if err != nil {
			return cursorEntry{}, err
		}
		if entry.NewestSourceEventID == "" {
			entry.NewestSourceEventID = notice.SourceEventID
			entry.NewestEventAt = notice.ProviderCreatedAt.UTC().Format(time.RFC3339Nano)
		}
		report.Fetched++
		status, err := s.writeNotice(ctx, tx, notice, observed)
		if err != nil {
			return cursorEntry{}, err
		}
		switch status {
		case "inserted":
			report.Inserted++
		case "revised":
			report.Revised++
		case "stale":
			report.StaleObservations++
		}
		if isKnown {
			report.StoppedAtKnownID = 1
			sawKnown = true
		}
	}
	if !sawKnown && len(rows) >= 20 {
		report.Truncated = true
		report.PageCap = new(20)
		report.OlderHistoryUncollected = true
	}
	entry.LastSuccessAt = observed.Format(time.RFC3339Nano)
	return entry, nil
}
