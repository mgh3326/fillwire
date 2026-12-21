package naverresearch

import (
	"bytes"
	"encoding/json"
	"errors"
	"sort"
	"time"
)

// CapturedRow is one normalized report and its first-receipt observation time.
type CapturedRow struct {
	ReceivedAt time.Time `json:"received_at"`
	Report     Report    `json:"report"`
}

type Capture struct {
	Rows           []CapturedRow   `json:"rows"`
	Observations   []Observation   `json:"observations,omitempty"`
	BaselineBefore *time.Time      `json:"baseline_before,omitempty"`
	LegacyReceipt  bool            `json:"legacy_receipt,omitempty"`
	Cursor         json.RawMessage `json:"cursor,omitempty"`
}

type Observation struct {
	At         time.Time       `json:"at"`
	Categories map[string]bool `json:"categories"`
}

type Mismatch struct {
	DedupKey string   `json:"dedup_key"`
	Fields   []string `json:"fields"`
}
type CompareReport struct {
	From                 time.Time  `json:"from"`
	To                   time.Time  `json:"to"`
	ReferenceRows        int        `json:"reference_rows"`
	CandidateRows        int        `json:"candidate_rows"`
	MissingFromCandidate int        `json:"missing_from_candidate"`
	MissingFromReference int        `json:"missing_from_reference"`
	Mismatches           []Mismatch `json:"mismatches"`
	Parity               bool       `json:"parity"`
	Inconclusive         bool       `json:"inconclusive"`
	Uncovered            []string   `json:"uncovered,omitempty"`
}

func CompareCaptures(reference, candidate Capture, from, to time.Time) (CompareReport, error) {
	if !to.After(from) {
		return CompareReport{}, errors.New("bad_window")
	}
	if candidate.BaselineBefore == nil || !candidate.BaselineBefore.Equal(from) {
		return CompareReport{From: from, To: to, Inconclusive: true, Uncovered: []string{"baseline_before"}}, nil
	}
	if reference.LegacyReceipt {
		return CompareReport{From: from, To: to, Inconclusive: true, Uncovered: []string{"legacy_first_received_at"}}, nil
	}
	if from.Sub(from.Truncate(30*time.Minute)) != 0 || to.Sub(from) < 30*time.Minute {
		return CompareReport{From: from, To: to, Inconclusive: true, Uncovered: []string{"window_slots"}}, nil
	}
	uncovered := append(missingCoverage(reference.Observations, from, to), missingCoverage(candidate.Observations, from, to)...)
	if len(uncovered) > 0 {
		sort.Strings(uncovered)
		return CompareReport{From: from, To: to, Inconclusive: true, Uncovered: uncovered}, nil
	}
	ref, err := inWindow(reference.Rows, from, to)
	if err != nil {
		return CompareReport{}, err
	}
	cand, err := inWindow(candidate.Rows, from, to)
	if err != nil {
		return CompareReport{}, err
	}
	r := CompareReport{From: from, To: to, ReferenceRows: len(ref), CandidateRows: len(cand), Mismatches: []Mismatch{}}
	for key, rr := range ref {
		cr, ok := cand[key]
		if !ok {
			r.MissingFromCandidate++
			continue
		}
		fields := reportDifferences(rr, cr)
		if len(fields) > 0 {
			r.Mismatches = append(r.Mismatches, Mismatch{DedupKey: key, Fields: fields})
		}
	}
	for key := range cand {
		if _, ok := ref[key]; !ok {
			r.MissingFromReference++
		}
	}
	sort.Slice(r.Mismatches, func(i, j int) bool { return r.Mismatches[i].DedupKey < r.Mismatches[j].DedupKey })
	r.Parity = r.MissingFromCandidate == 0 && r.MissingFromReference == 0 && len(r.Mismatches) == 0
	return r, nil
}
func missingCoverage(observations []Observation, from, to time.Time) []string {
	var missing []string
	for slot := from; slot.Before(to); slot = slot.Add(30 * time.Minute) {
		for _, category := range Categories {
			ok := false
			for _, o := range observations {
				if !o.At.Before(slot) && o.At.Before(slot.Add(30*time.Minute)) && o.Categories[category] {
					ok = true
					break
				}
			}
			if !ok {
				missing = append(missing, slot.Format(time.RFC3339)+":"+category)
			}
		}
	}
	return missing
}
func inWindow(rows []CapturedRow, from, to time.Time) (map[string]Report, error) {
	out := map[string]Report{}
	for _, row := range rows {
		if row.ReceivedAt.IsZero() {
			return nil, errors.New("zero_received_at")
		}
		if row.ReceivedAt.Before(from) || !row.ReceivedAt.Before(to) {
			continue
		}
		if row.Report.DedupKey == "" {
			return nil, errors.New("invalid_capture_row")
		}
		if _, exists := out[row.Report.DedupKey]; exists {
			return nil, errors.New("duplicate_capture_key")
		}
		out[row.Report.DedupKey] = row.Report
	}
	return out, nil
}
func reportDifferences(a, b Report) []string {
	fields := []string{}
	pairs := [][3]string{{"report_type", a.ReportType, b.ReportType}, {"source", a.Source, b.Source}, {"source_report_id", a.SourceReportID, b.SourceReportID}, {"title", a.Title, b.Title}, {"category", a.Category, b.Category}, {"analyst", ptrValue(a.Analyst), ptrValue(b.Analyst)}, {"published_at_text", ptrValue(a.PublishedAtText), ptrValue(b.PublishedAtText)}, {"published_date", ptrValue(a.PublishedDate), ptrValue(b.PublishedDate)}, {"summary_text", a.SummaryText, b.SummaryText}, {"detail_title", ptrValue(a.DetailTitle), ptrValue(b.DetailTitle)}, {"detail_subtitle", ptrValue(a.DetailSubtitle), ptrValue(b.DetailSubtitle)}, {"detail_excerpt", a.DetailExcerpt, b.DetailExcerpt}, {"pdf_url", ptrValue(a.PDFURL), ptrValue(b.PDFURL)}, {"pdf_filename", ptrValue(a.PDFFilename), ptrValue(b.PDFFilename)}, {"raw_text_policy", a.RawTextPolicy, b.RawTextPolicy}, {"attribution_publisher", ptrValue(a.AttributionPublisher), ptrValue(b.AttributionPublisher)}, {"attribution_copyright_notice", a.AttributionCopyrightNotice, b.AttributionCopyrightNotice}}
	for _, p := range pairs {
		if p[1] != p[2] {
			fields = append(fields, p[0])
		}
	}
	if !canonicalJSONEqual(a.SymbolCandidates, b.SymbolCandidates) {
		fields = append(fields, "symbol_candidates")
	}
	sort.Strings(fields)
	return fields
}
func ptrValue(v *string) string {
	if v == nil {
		return "\x00"
	}
	return *v
}
func canonicalJSONEqual(a, b []byte) bool {
	if len(a) == 0 && string(b) == "null" || len(b) == 0 && string(a) == "null" {
		return true
	}
	if len(a) == 0 || len(b) == 0 {
		return len(a) == len(b)
	}
	var x, y any
	if json.Unmarshal(a, &x) != nil || json.Unmarshal(b, &y) != nil {
		return bytes.Equal(a, b)
	}
	ca, _ := json.Marshal(x)
	cb, _ := json.Marshal(y)
	return bytes.Equal(ca, cb)
}
