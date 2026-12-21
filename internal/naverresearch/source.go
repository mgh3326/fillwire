package naverresearch

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/mgh3326/fillwire/internal/eventscheduler"
	"github.com/mgh3326/fillwire/internal/kst"
)

type SourceCollector struct {
	Client         Client
	Store          Store
	Now            func() time.Time
	PageSize       int
	BaselineBefore *time.Time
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
	Category      string   `json:"category"`
	Fetched       int      `json:"fetched"`
	Reports       int      `json:"reports"`
	Pages         int      `json:"pages"`
	Truncated     bool     `json:"truncated"`
	Skipped       int      `json:"skipped"`
	SkippedErrors []string `json:"skipped_errors,omitempty"`
	Error         string   `json:"error,omitempty"`
}

// PreviewResult is a DB-write-free capture produced from the public API and
// the existing NID boundary in the reference store.
type PreviewResult struct {
	Rows       []Report         `json:"rows"`
	Categories []categoryResult `json:"categories"`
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
	pageCaps := map[string]int{}
	_ = json.Unmarshal(cursor, &pageCaps)
	preview, anyErr := s.previewWithCaps(ctx, pageCaps)
	if preview == nil {
		return nil, nil, errors.New("naver_research: preview failed")
	}
	rows := preview.Rows
	results := preview.Categories
	kept := rows[:0]
	for _, row := range rows {
		if capHit(preview.Categories, row.Category) {
			continue
		}
		kept = append(kept, row)
	}
	rows = kept
	run := IngestionRun{RunUUID: randomUUID(), PayloadVersion: "research-reports.v1", Source: Source, StartedAt: now().UTC(), ReportCount: len(rows), CopyrightNotice: "Naver research metadata only; no full text or PDF body"}
	counts := map[string]int{}
	truncated := map[string]bool{}
	errs := map[string]string{}
	for _, r := range results {
		counts[r.Category] = r.Reports
		truncated[r.Category] = r.Truncated
		if r.Error != "" {
			errs[r.Category] = r.Error
			if len(r.SkippedErrors) > 0 {
				errs[r.Category] += ":" + strings.Join(r.SkippedErrors, ",")
			}
		}
		if r.Truncated {
			pageCaps[r.Category] = min(max(pageCaps[r.Category], MaxPages)*2, 500)
		} else {
			delete(pageCaps, r.Category)
		}
	}
	run.Flags, _ = json.Marshal(map[string]any{"category_counts": counts, "category_truncated": truncated})
	if len(errs) > 0 {
		run.Errors, _ = json.Marshal(errs)
	}
	inserted, err := s.Store.Ingest(ctx, run, rows)
	if err != nil {
		return nil, results, fmt.Errorf("naver_research: store failed")
	}
	nextCursor, _ := json.Marshal(pageCaps)
	if anyErr {
		return nextCursor, map[string]any{"categories": results, "fetched": len(rows), "inserted": inserted}, errors.New("naver_research: one or more categories failed")
	}
	return nextCursor, map[string]any{"categories": results, "fetched": len(rows), "inserted": inserted}, nil
}

func capHit(results []categoryResult, category string) bool {
	for _, r := range results {
		if r.Category == category {
			return r.Truncated
		}
	}
	return false
}

// Preview fetches and normalizes rows but never calls Store.Ingest.
func (s *SourceCollector) Preview(ctx context.Context) (*PreviewResult, bool) {
	return s.previewWithCaps(ctx, nil)
}

func (s *SourceCollector) PreviewWithCursor(ctx context.Context, cursor json.RawMessage) (*PreviewResult, bool, json.RawMessage) {
	pageCaps := map[string]int{}
	_ = json.Unmarshal(cursor, &pageCaps)
	preview, partial := s.previewWithCaps(ctx, pageCaps)
	if preview == nil {
		return nil, true, cursor
	}
	for _, result := range preview.Categories {
		if result.Truncated {
			pageCaps[result.Category] = min(max(pageCaps[result.Category], MaxPages)*2, 500)
		} else if result.Error == "" {
			delete(pageCaps, result.Category)
		}
	}
	next, _ := json.Marshal(pageCaps)
	return preview, partial, next
}

func (s *SourceCollector) previewWithCaps(ctx context.Context, pageCaps map[string]int) (*PreviewResult, bool) {
	if s.Client == nil || s.Store == nil {
		return nil, true
	}
	size := s.PageSize
	if size == 0 {
		size = PageSize
	}
	if size < 1 || size > 100 {
		return nil, true
	}
	rows := make([]Report, 0)
	results := make([]categoryResult, 0, len(Categories))
	anyErr := false
	for _, category := range Categories {
		maxPages := pageCaps[category]
		if maxPages < MaxPages {
			maxPages = MaxPages
		}
		r, err := s.collectCategory(ctx, category, size, maxPages)
		if err != nil {
			r.Error = errorCode(err)
			anyErr = true
		} else if r.Truncated {
			r.Error = "page_cap"
			anyErr = true
		} else if r.Skipped > 0 {
			r.Error = "skipped_items"
			anyErr = true
		}
		rows = append(rows, r.rows...)
		results = append(results, r.categoryResult)
	}
	return &PreviewResult{Rows: rows, Categories: results}, anyErr
}

type categoryCollection struct {
	categoryResult
	rows []Report
}

func (s *SourceCollector) collectCategory(ctx context.Context, category string, size, maxPages int) (categoryCollection, error) {
	out := categoryCollection{categoryResult: categoryResult{Category: category}}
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
		return out, errors.New("known_ids_failed")
	}
	seen := map[string]struct{}{}
	index := 0
	for pageNo := 0; pageNo < maxPages; pageNo++ {
		page, err := s.Client.List(ctx, category, size, index)
		if err != nil {
			return categoryCollection{categoryResult: out.categoryResult}, err
		}
		out.Pages++
		if page.Index != index {
			return categoryCollection{categoryResult: out.categoryResult}, errors.New("list_index_mismatch")
		}
		pageCount := page.Count
		if pageCount == 0 {
			pageCount = len(page.Items) + len(page.Errors)
		}
		if pageCount == 0 {
			if page.HasNext {
				return categoryCollection{categoryResult: out.categoryResult}, errors.New("empty_page_with_has_next")
			}
			return out, nil
		}
		out.Fetched += pageCount
		out.SkippedErrors = append(out.SkippedErrors, page.Errors...)
		out.Skipped += len(page.Errors)
		stop := false
		for _, item := range page.Items {
			if _, ok := known[item.NID]; ok {
				stop = true
				break
			}
			if _, ok := seen[item.NID]; ok {
				continue
			}
			detail, e := s.Client.Detail(ctx, category, item.NID)
			if e != nil {
				out.Skipped++
				out.SkippedErrors = append(out.SkippedErrors, errorCode(e))
				continue
			}
			report, e := MapReport(category, item, detail)
			if e != nil {
				out.Skipped++
				out.SkippedErrors = append(out.SkippedErrors, errorCode(e))
				continue
			}
			seen[item.NID] = struct{}{}
			out.rows = append(out.rows, report)
		}
		if stop || !page.HasNext {
			out.Reports = len(out.rows)
			return out, nil
		}
		if pageNo == maxPages-1 {
			out.Truncated = true
			out.Reports = len(out.rows)
			return out, nil
		}
		index += pageCount
	}
	return out, nil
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
