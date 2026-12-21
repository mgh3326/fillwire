package cryptonotices

import (
	"testing"
	"time"
)

func sampleRow(id string) Row {
	title := "스테이블(STABLE) 신규 거래지원 안내"
	symbol := "STABLE"
	created := time.Date(2026, 11, 26, 1, 0, 0, 0, time.UTC)
	updated := time.Date(2026, 11, 26, 1, 5, 0, 0, time.UTC)
	relLocal := time.Date(2026, 11, 26, 10, 0, 0, 0, time.UTC)
	tz := "Asia/Seoul"
	hint := "unknown"
	url := "https://upbit.com/service_center/notice?id=" + id
	createdRaw := "2026-11-26T10:00:00+09:00"
	updatedRaw := "2026-11-26T10:05:00+09:00"
	first := time.Date(2026, 11, 26, 1, 0, 1, 0, time.UTC)
	fetched := time.Date(2026, 11, 26, 1, 0, 2, 0, time.UTC)
	return Row{
		Key:                RowKey{UpbitSource, Category, Market, id},
		Title:              &title,
		Symbol:             &symbol,
		EventDate:          "2026-11-26",
		ReleaseTimeUTC:     &created,
		ReleaseTimeLocal:   &relLocal,
		SourceTimezone:     &tz,
		TimeHint:           &hint,
		Status:             Status,
		SourceURL:          &url,
		ProviderCreatedAt:  &created,
		ProviderCreatedRaw: &createdRaw,
		ProviderUpdatedAt:  &updated,
		ProviderUpdatedRaw: &updatedRaw,
		FirstReceivedAt:    &first,
		FetchedAt:          &fetched,
		RawPayload:         `{"categories":["거래"],"notice_kind":"listing","id":88001}`,
		Revisions: []CompareRevision{{
			RevisionSeq: 1, ContentHash: "hash-a",
			ProviderCreatedAt: &created, ProviderUpdatedAt: &updated, ObservedAt: &first,
			RawPayload: `{"categories":["거래"],"notice_kind":"listing","id":88001}`,
		}},
	}
}

func TestCompareReportsPythonOnlyAndGoOnlyRows(t *testing.T) {
	python := []Row{sampleRow("88001"), sampleRow("88002")}
	goRows := []Row{sampleRow("88001"), sampleRow("88003")}
	report := Compare(python, goRows)
	if report.Parity {
		t.Fatal("parity on different keys")
	}
	if report.ReferenceRows != 2 || report.CandidateRows != 2 {
		t.Fatalf("counts %+v", report)
	}
	if len(report.PythonOnly) != 1 || report.PythonOnly[0].SourceEventID != "88002" {
		t.Fatalf("python only %+v", report.PythonOnly)
	}
	if len(report.GoOnly) != 1 || report.GoOnly[0].SourceEventID != "88003" {
		t.Fatalf("go only %+v", report.GoOnly)
	}
	if len(report.Differences) != 0 {
		t.Fatalf("differences %+v", report.Differences)
	}
}

func TestCompareReportsFieldAndRevisionDifferences(t *testing.T) {
	python := []Row{sampleRow("88001")}
	wrong := sampleRow("88001")
	title := "다른 제목"
	wrong.Title = &title
	wrong.RawPayload = `{"id":88001,"notice_kind":"listing","categories":["거래"]}` // same JSON semantics
	wrong.Revisions = []CompareRevision{
		python[0].Revisions[0],
		{RevisionSeq: 2, ContentHash: "hash-b", RawPayload: `{"b":1}`},
		{RevisionSeq: 3, ContentHash: "hash-c", RawPayload: `{"c":1}`},
	}
	goRows := []Row{wrong}
	report := Compare(python, goRows)
	if report.Parity {
		t.Fatal("parity on different rows")
	}
	if len(report.PythonOnly) != 0 || len(report.GoOnly) != 2 {
		t.Fatalf("revision-only diffs %+v %+v", report.PythonOnly, report.GoOnly)
	}
	foundTitle := false
	for _, diff := range report.Differences {
		if diff.Field == "title" {
			foundTitle = true
			if diff.Reference != "스테이블(STABLE) 신규 거래지원 안내" || diff.Candidate != "다른 제목" {
				t.Fatalf("title values %+v", diff)
			}
		}
		if diff.Field == "raw_payload_json" {
			t.Fatalf("semantically equal payload flagged: %+v", diff)
		}
	}
	if !foundTitle {
		t.Fatalf("title difference missing: %+v", report.Differences)
	}
	foundRevision := false
	for _, diff := range report.GoOnly {
		if diff.RevisionSeq != nil && *diff.RevisionSeq == 2 {
			foundRevision = true
		}
	}
	if !foundRevision {
		t.Fatalf("go-only revision missing: %+v", report.GoOnly)
	}
	// Revision seq 3 exists only in Python? No: Python has only seq1; Go has 2,3; seq2/3 both Go-only.
	var foundSeq3 bool
	for _, diff := range report.GoOnly {
		if diff.RevisionSeq != nil && *diff.RevisionSeq == 3 {
			foundSeq3 = true
		}
	}
	if !foundSeq3 {
		t.Fatalf("go-only revision 3 missing: %+v", report.GoOnly)
	}
}

func TestCompareReportsRevisionFieldMismatchAndPythonOnlyRevision(t *testing.T) {
	python := []Row{sampleRow("88001")}
	python[0].Revisions = append(python[0].Revisions, CompareRevision{
		RevisionSeq: 2, ContentHash: "hash-b", RawPayload: `{"b":1}`,
	})
	candidate := sampleRow("88001")
	candidate.Revisions[0].ContentHash = "different-hash"
	report := Compare(python, []Row{candidate})
	if report.Parity {
		t.Fatal("parity on mismatched revision")
	}
	if len(report.PythonOnly) != 1 || report.PythonOnly[0].RevisionSeq == nil || *report.PythonOnly[0].RevisionSeq != 2 {
		t.Fatalf("python-only revision %+v", report.PythonOnly)
	}
	var mismatch bool
	for _, diff := range report.Differences {
		if diff.Field == "revision.content_hash" && diff.RevisionSeq != nil && *diff.RevisionSeq == 1 {
			mismatch = true
		}
	}
	if !mismatch {
		t.Fatalf("revision hash mismatch missing: %+v", report.Differences)
	}
}

func TestCompareIgnoresExactReceiptClockAndSortsKeys(t *testing.T) {
	a := sampleRow("88001")
	b := sampleRow("88002")
	python := []Row{b, a}
	laterFirst := time.Date(2026, 11, 26, 4, 0, 0, 0, time.UTC)
	laterLater := a
	laterLater.FirstReceivedAt = &laterFirst
	candidate := []Row{laterLater, b}
	report := Compare(python, candidate)
	if !report.Parity {
		t.Fatalf("receipt clock caused parity failure: %+v", report)
	}
	// Presence ordering is by key.
	report2 := Compare([]Row{b, a}, []Row{})
	if len(report2.PythonOnly) != 2 || report2.PythonOnly[0].SourceEventID != "88001" || report2.PythonOnly[1].SourceEventID != "88002" {
		t.Fatalf("order %+v", report2.PythonOnly)
	}
}
