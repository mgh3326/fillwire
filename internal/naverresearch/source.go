package naverresearch

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/mgh3326/fillwire/internal/eventscheduler"
	"github.com/mgh3326/fillwire/internal/kst"
)

type SourceCollector struct {
	Client   Client
	Store    Store
	Now      func() time.Time
	PageSize int
}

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
	Category  string `json:"category"`
	Fetched   int    `json:"fetched"`
	Reports   int    `json:"reports"`
	Pages     int    `json:"pages"`
	Truncated bool   `json:"truncated"`
	Error     string `json:"error,omitempty"`
}

// PreviewResult is a DB-write-free capture produced from the public API and
// the existing NID boundary in the reference store.
type PreviewResult struct {
	Rows       []Report         `json:"rows"`
	Categories []categoryResult `json:"categories"`
}

func (s *SourceCollector) Poll(ctx context.Context, _ json.RawMessage) (json.RawMessage, any, error) {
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
	preview, anyErr := s.Preview(ctx)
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
	}
	run.Flags, _ = json.Marshal(map[string]any{"category_counts": counts, "category_truncated": truncated})
	if len(errs) > 0 {
		run.Errors, _ = json.Marshal(errs)
	}
	inserted, err := s.Store.Ingest(ctx, run, rows)
	if err != nil {
		return nil, results, fmt.Errorf("naver_research: store failed")
	}
	if anyErr {
		return json.RawMessage(`{}`), map[string]any{"categories": results, "fetched": len(rows), "inserted": inserted}, errors.New("naver_research: one or more categories failed")
	}
	return json.RawMessage(`{}`), map[string]any{"categories": results, "fetched": len(rows), "inserted": inserted}, nil
}

// Preview fetches and normalizes rows but never calls Store.Ingest.
func (s *SourceCollector) Preview(ctx context.Context) (*PreviewResult, bool) {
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
		r, err := s.collectCategory(ctx, category, size)
		if err != nil {
			r.Error = errorCode(err)
			anyErr = true
		} else if r.Truncated {
			r.Error = "page_cap"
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

func (s *SourceCollector) collectCategory(ctx context.Context, category string, size int) (categoryCollection, error) {
	out := categoryCollection{categoryResult: categoryResult{Category: category}}
	known, err := s.Store.KnownIDs(ctx, category)
	if err != nil {
		return out, errors.New("known_ids_failed")
	}
	seen := map[string]struct{}{}
	for pageNo := 0; pageNo < MaxPages; pageNo++ {
		index := pageNo * size
		page, err := s.Client.List(ctx, category, size, index)
		if err != nil {
			return categoryCollection{categoryResult: out.categoryResult}, err
		}
		out.Pages++
		if page.Index != index {
			return categoryCollection{categoryResult: out.categoryResult}, errors.New("list_index_mismatch")
		}
		if len(page.Items) == 0 {
			if page.HasNext {
				return categoryCollection{categoryResult: out.categoryResult}, errors.New("empty_page_with_has_next")
			}
			return out, nil
		}
		out.Fetched += len(page.Items)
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
				return categoryCollection{categoryResult: out.categoryResult}, e
			}
			report, e := MapReport(category, item, detail)
			if e != nil {
				return categoryCollection{categoryResult: out.categoryResult}, e
			}
			seen[item.NID] = struct{}{}
			out.rows = append(out.rows, report)
		}
		if stop || !page.HasNext {
			out.Reports = len(out.rows)
			return out, nil
		}
		if pageNo == MaxPages-1 {
			out.Truncated = true
			out.Reports = len(out.rows)
			return out, nil
		}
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
