package naverresearch

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/mgh3326/fillwire/internal/eventscheduler"
	"github.com/mgh3326/fillwire/internal/kst"
)

type SourceCollector struct {
	Client           Client
	Store            Store
	Now              func() time.Time
	PageSize         int
	BaselineBefore   *time.Time
	KnownIDsOverride map[string]map[string]struct{}
	// Logger receives store failures; nil discards them.
	Logger *slog.Logger
}

func (*SourceCollector) RecoveryWindow() time.Duration { return 30 * time.Minute }

// NextPoll keeps the source on the AT schedule: daily at :00 and :30 from
// 07:00 through 20:00 KST, including weekends.
func (*SourceCollector) NextPoll(after time.Time) time.Time {
	local := after.In(kst.Zone)
	day := time.Date(local.Year(), local.Month(), local.Day(), 7, 0, 0, 0, kst.Zone)
	if local.Before(day) {
		return day
	}
	last := time.Date(local.Year(), local.Month(), local.Day(), 20, 0, 0, 0, kst.Zone)
	if !local.Before(last) {
		return day.AddDate(0, 0, 1)
	}
	elapsed := local.Sub(day)
	step := elapsed/(30*time.Minute) + 1
	return day.Add(step * 30 * time.Minute)
}

type categoryResult struct {
	Category  string            `json:"category"`
	Fetched   int               `json:"fetched"`
	Reports   int               `json:"reports"`
	Pages     int               `json:"pages"`
	Truncated bool              `json:"truncated"`
	Skipped   int               `json:"skipped"`
	Errors    map[string]string `json:"errors,omitempty"`
	Error     string            `json:"error,omitempty"`
}

// PreviewResult is a DB-write-free capture produced from the public API and
// the existing NID boundary in the reference store.
type PreviewResult struct {
	Rows       []Report         `json:"rows"`
	Categories []categoryResult `json:"categories"`
}

type categoryCursor struct {
	PageIndex int    `json:"page_index"`
	Mode      string `json:"mode"`
	PageSpan  int    `json:"page_span,omitempty"`
}

type sourceCursor struct {
	Categories map[string]categoryCursor `json:"categories,omitempty"`
}

func (cursor *sourceCursor) UnmarshalJSON(data []byte) error {
	var stored struct {
		Categories map[string]struct {
			categoryCursor
			LegacyOffset json.RawMessage `json:"offset"`
		} `json:"categories"`
	}
	if err := json.Unmarshal(data, &stored); err != nil {
		return err
	}
	cursor.Categories = make(map[string]categoryCursor, len(stored.Categories))
	for category, state := range stored.Categories {
		// A row offset cannot be resumed as a page index.
		if state.LegacyOffset == nil {
			cursor.Categories[category] = state.categoryCursor
		}
	}
	return nil
}

func validSourceCursor(cursor sourceCursor) bool {
	for category, state := range cursor.Categories {
		if !validCategory(category) || state.PageIndex < 0 || state.PageSpan < 0 {
			return false
		}
		if state.Mode != "seek" && state.Mode != "drain" {
			return false
		}
		if state.Mode == "drain" && state.PageSpan == 0 {
			return false
		}
	}
	return true
}

func (s *SourceCollector) Poll(ctx context.Context, cursor json.RawMessage) (json.RawMessage, any, error) {
	if s.Client == nil || s.Store == nil {
		return nil, nil, errors.New("naver_research: dependency unavailable")
	}
	now := time.Now
	if s.Now != nil {
		now = s.Now
	}
	size := s.PageSize
	if size == 0 {
		size = PageSize
	}
	if size < 1 || size > 100 {
		return nil, nil, errors.New("naver_research: invalid page size")
	}
	var previous sourceCursor
	if len(cursor) > 0 && string(cursor) != "null" {
		if err := json.Unmarshal(cursor, &previous); err != nil {
			return nil, nil, errors.New("naver_research: invalid cursor")
		}
		if !validSourceCursor(previous) {
			return nil, nil, errors.New("naver_research: invalid cursor")
		}
	}
	preview, anyErr, nextStates := s.previewWithCursor(ctx, previous.Categories)
	if preview == nil {
		return nil, nil, errors.New("naver_research: preview failed")
	}
	rows := preview.Rows
	results := preview.Categories
	run := IngestionRun{RunUUID: randomUUID(), PayloadVersion: "research-reports.v1", Source: Source, StartedAt: now().UTC(), ReportCount: len(rows), CopyrightNotice: "Naver research metadata only; no full text or PDF body"}
	counts := map[string]int{}
	truncated := map[string]bool{}
	errs := map[string]string{}
	for _, r := range results {
		counts[r.Category] = r.Reports
		truncated[r.Category] = r.Truncated
		if r.Error != "" {
			errs[r.Category] = r.Error
		}
		for id, code := range r.Errors {
			errs[id] = code
		}
	}
	run.Flags, _ = json.Marshal(map[string]any{"category_counts": counts, "category_truncated": truncated})
	if len(errs) > 0 {
		run.Errors, _ = json.Marshal(errs)
	}
	inserted, err := s.Store.Ingest(ctx, run, rows)
	if err != nil {
		s.logStoreFailure(err)
		return nil, results, fmt.Errorf("naver_research: store failed")
	}
	nextCursor := json.RawMessage(`{}`)
	if len(nextStates) > 0 {
		encoded, _ := json.Marshal(sourceCursor{Categories: nextStates})
		nextCursor = encoded
	}
	if anyErr {
		return nextCursor, map[string]any{"categories": results, "fetched": len(rows), "inserted": inserted}, errors.New("naver_research: one or more categories failed")
	}
	return nextCursor, map[string]any{"categories": results, "fetched": len(rows), "inserted": inserted}, nil
}

// Preview fetches and normalizes rows but never calls Store.Ingest.
func (s *SourceCollector) Preview(ctx context.Context) (*PreviewResult, bool) {
	preview, partial, _ := s.previewWithCursor(ctx, nil)
	return preview, partial
}

func (s *SourceCollector) PreviewWithCursor(ctx context.Context, cursor json.RawMessage) (*PreviewResult, bool, json.RawMessage) {
	var previous sourceCursor
	if len(cursor) > 0 && string(cursor) != "null" {
		if json.Unmarshal(cursor, &previous) != nil {
			return nil, true, cursor
		}
		if !validSourceCursor(previous) {
			return nil, true, cursor
		}
	}
	preview, partial, states := s.previewWithCursor(ctx, previous.Categories)
	encoded := json.RawMessage(`{}`)
	if len(states) > 0 {
		encoded, _ = json.Marshal(sourceCursor{Categories: states})
	}
	return preview, partial, encoded
}

func (s *SourceCollector) previewWithCursor(ctx context.Context, states map[string]categoryCursor) (*PreviewResult, bool, map[string]categoryCursor) {
	if s.Client == nil || s.Store == nil {
		return nil, true, states
	}
	size := s.PageSize
	if size == 0 {
		size = PageSize
	}
	if size < 1 || size > 100 {
		return nil, true, states
	}
	rows := make([]Report, 0)
	results := make([]categoryResult, 0, len(Categories))
	nextStates := map[string]categoryCursor{}
	anyErr := false
	for _, category := range Categories {
		r, nextState, err := s.collectCategoryWithCursor(ctx, category, size, states[category])
		if nextState.Mode != "" {
			nextStates[category] = nextState
		}
		if err != nil {
			r.Error = errorCode(err)
			anyErr = true
		} else if r.Error != "" {
			anyErr = true
		} else if r.Skipped > 0 {
			if len(r.rows) == 0 {
				r.Error = "all_items_failed"
			} else {
				r.Error = "skipped_items"
			}
			anyErr = true
		}
		rows = append(rows, r.rows...)
		results = append(results, r.categoryResult)
	}
	return &PreviewResult{Rows: rows, Categories: results}, anyErr, nextStates
}

type categoryCollection struct {
	categoryResult
	rows []Report
}

func (s *SourceCollector) collectCategory(ctx context.Context, category string, size int) (categoryCollection, error) {
	out, _, err := s.collectCategoryWithCursor(ctx, category, size, categoryCursor{})
	return out, err
}

func (s *SourceCollector) collectCategoryWithCursor(ctx context.Context, category string, size int, state categoryCursor) (categoryCollection, categoryCursor, error) {
	out := categoryCollection{categoryResult: categoryResult{Category: category}}
	out.Errors = map[string]string{}
	var known map[string]struct{}
	var err error
	if s.BaselineBefore != nil {
		if store, ok := s.Store.(interface {
			KnownIDsBefore(context.Context, string, time.Time) (map[string]struct{}, error)
		}); ok {
			known, err = store.KnownIDsBefore(ctx, category, *s.BaselineBefore)
		} else {
			known, err = s.Store.KnownIDs(ctx, category)
		}
	} else {
		known, err = s.Store.KnownIDs(ctx, category)
	}
	if err != nil {
		return out, state, errors.New("known_ids_failed")
	}
	if known == nil {
		known = map[string]struct{}{}
	}
	for id := range s.KnownIDsOverride[category] {
		known[id] = struct{}{}
	}
	knownAtStart := len(known) > 0
	seen := map[string]struct{}{}
	unseen := make([]Item, 0)
	index := state.PageIndex
	pageLimit := MaxPages
	mode := state.Mode
	if knownAtStart {
		pageLimit = MaxListPages
		if mode == "" {
			mode = "seek"
		}
	}
	reachedBoundary, reachedEnd := false, false
	for pageNo := 0; pageNo < pageLimit; pageNo++ {
		page, err := s.Client.List(ctx, category, size, index)
		if err != nil {
			return out, state, err
		}
		out.Pages++
		if page.Index != index {
			return out, state, errors.New("list_index_mismatch")
		}
		pageCount := page.Count
		if pageCount == 0 {
			pageCount = len(page.Items) + len(page.Errors)
		}
		if pageCount == 0 {
			if page.HasNext {
				return out, state, errors.New("empty_page_with_has_next")
			}
			reachedEnd = true
			break
		}
		out.Fetched += pageCount
		itemsByPosition := map[int]Item{}
		itemErrorsByPosition := map[int]ItemError{}
		for _, itemErr := range page.Errors {
			if itemErr.Position > 0 {
				itemErrorsByPosition[itemErr.Position] = itemErr
			}
		}
		position := 1
		for _, item := range page.Items {
			if item.Position > 0 {
				itemsByPosition[item.Position] = item
				continue
			}
			for itemErrorsByPosition[position].Code != "" || itemsByPosition[position].NID != "" {
				position++
			}
			itemsByPosition[position] = item
			position++
		}
		for position := 1; position <= pageCount; position++ {
			if itemErr, ok := itemErrorsByPosition[position]; ok {
				key := category + ":" + itemErr.NID
				if itemErr.NID == "" {
					key = fmt.Sprintf("%s:position:%d", category, itemErr.Position)
				}
				out.Errors[key] = itemErr.Code
				out.Skipped++
				if itemErr.NID != "" {
					if _, knownItem := known[itemErr.NID]; knownItem {
						reachedBoundary = true
						break
					}
				}
				continue
			}
			item, ok := itemsByPosition[position]
			if !ok {
				continue
			}
			if _, ok := known[item.NID]; ok {
				reachedBoundary = true
				break
			}
			if _, ok := seen[item.NID]; ok {
				continue
			}
			seen[item.NID] = struct{}{}
			unseen = append(unseen, item)
		}
		if reachedBoundary {
			break
		}
		if !page.HasNext {
			reachedEnd = true
			break
		}
		if pageNo == pageLimit-1 {
			if knownAtStart {
				if mode == "drain" {
					return out, state, errors.New("page_cap")
				}
				return out, categoryCursor{PageIndex: index + 1, Mode: "seek", PageSpan: MaxListPages - 1}, errors.New("page_cap")
			}
			out.Truncated = true
			break
		}
		index++
	}
	if knownAtStart && !reachedBoundary && !reachedEnd {
		return out, state, errors.New("page_cap")
	}
	selected := unseen
	if len(selected) > 100 {
		selected = selected[len(selected)-100:]
		out.Truncated = true
		out.Error = "backlog"
	}
	nextState := categoryCursor{}
	if knownAtStart {
		if len(selected) > 0 && len(unseen) > 100 {
			nextState = categoryCursor{PageIndex: state.PageIndex, Mode: "drain", PageSpan: state.PageSpan}
			if mode == "seek" {
				nextState.PageSpan = MaxListPages - 1
			}
		} else if mode == "drain" && state.PageIndex > 0 {
			span := state.PageSpan
			if span <= 0 {
				span = MaxListPages - 1
			}
			nextState = categoryCursor{PageIndex: max(0, state.PageIndex-span), Mode: "drain", PageSpan: span}
		} else if mode == "seek" && len(unseen) > 100 {
			nextState = categoryCursor{PageIndex: state.PageIndex, Mode: "drain", PageSpan: MaxListPages - 1}
		}
	}
	for i := len(selected) - 1; i >= 0; i-- {
		item := selected[i]
		detail, err := s.Client.Detail(ctx, category, item.NID)
		if err != nil {
			var bad *BadItemError
			if errors.As(err, &bad) {
				out.Errors[category+":"+item.NID] = bad.Code()
				out.Skipped++
				continue
			}
			out.Reports = len(out.rows)
			return out, state, err
		}
		report, err := MapReport(category, item, detail)
		if err != nil {
			out.Errors[category+":"+item.NID] = errorCode(err)
			out.Skipped++
			continue
		}
		out.rows = append(out.rows, report)
	}
	out.Reports = len(out.rows)
	if out.Skipped > 0 && out.Error == "" {
		if len(out.rows) == 0 {
			out.Error = "all_items_failed"
		} else {
			out.Error = "skipped_items"
		}
	}
	return out, nextState, nil
}

// logStoreFailure keeps the existing code text and adds the PostgreSQL SQLSTATE.
// The server message, statement parameters and DSN are never logged.
func (s *SourceCollector) logStoreFailure(err error) {
	logger := s.Logger
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}
	logger.Error("naver_research store failed", "code", "error", "sqlstate", sqlState(err))
}

func errorCode(err error) string {
	if err == nil {
		return ""
	}
	var coded interface{ Code() string }
	if errors.As(err, &coded) {
		return coded.Code()
	}
	return err.Error()
}
func randomUUID() string {
	b := make([]byte, 16)
	if _, err := rand.Read(b); err != nil {
		return fmt.Sprintf("naver-%d", time.Now().UnixNano())
	}
	b[6] = (b[6] & 0x0f) | 0x40
	b[8] = (b[8] & 0x3f) | 0x80
	return hex.EncodeToString(b[:4]) + "-" + hex.EncodeToString(b[4:6]) + "-" + hex.EncodeToString(b[6:8]) + "-" + hex.EncodeToString(b[8:10]) + "-" + hex.EncodeToString(b[10:])
}

var _ eventscheduler.Source = (*SourceCollector)(nil)
