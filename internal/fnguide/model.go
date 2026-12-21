// Package fnguide collects FnGuide CompanyInfo consensus and financial pages.
package fnguide

import "time"

const (
	SourceName        = "fnguide_consensus"
	StorageSource     = "fnguide"
	DatasetStatements = "financial_statements"
	DatasetEstimates  = "consensus_estimates"
	MaxConcurrency    = 2
	MaxResponseBytes  = 2_000_000
)

var Pages = []string{"Consensus", "Invest", "Finance"}

const NoMappedValues = "no_mapped_values"

type ValueRow struct {
	Section           string
	ItemName          string
	ItemCode          string
	ItemQualifier     string
	ColumnKey         string
	ColumnLabel       *string
	ValueText         *string
	ValueReason       *string
	Unit              *string
	Digit             *int
	LineLevel         *int
	ParentAccountCode *string
}

type ReportRow struct {
	ReportHash     string
	ReportDate     *time.Time
	Broker         *string
	Analyst        *string
	Title          *string
	SourceReportID *string
}

type StatementFact struct {
	Category          string
	AccountCode       string
	AccountName       string
	AccountGroup      string
	Qualifier         string
	PeriodEnd         time.Time
	PeriodScope       string
	PeriodLabel       string
	Value             *string
	ValueReason       *string
	Unit              *string
	Digit             *int
	LineLevel         *int
	ParentAccountCode *string
	LineSeq           *int
}

func (f StatementFact) Key() FactKey {
	return FactKey{
		Category:     f.Category,
		AccountCode:  f.AccountCode,
		AccountName:  f.AccountName,
		AccountGroup: f.AccountGroup,
		Qualifier:    f.Qualifier,
		PeriodEnd:    dateOnly(f.PeriodEnd),
		PeriodScope:  f.PeriodScope,
	}
}

type FactKey struct {
	Category     string
	AccountCode  string
	AccountName  string
	AccountGroup string
	Qualifier    string
	PeriodEnd    time.Time
	PeriodScope  string
}

type EstimateFact struct {
	Metric      string
	Lookback    string
	SourceLabel *string
	Value       *string
	ValueReason *string
	Unit        *string
	Digit       *int
}

func (f EstimateFact) Key() EstimateKey {
	return EstimateKey{Metric: f.Metric, Lookback: f.Lookback}
}

type EstimateKey struct {
	Metric   string
	Lookback string
}

type FactSet struct {
	Statements       []StatementFact
	Estimates        []EstimateFact
	DerivedSkipped   int
	UnplacedSkipped  int
	DuplicateKeys    int
	UnmappedSections map[string]int
}

type ParsedPage struct {
	Symbol           string
	Page             string
	ObservedDate     time.Time
	FetchedAt        time.Time
	SourceURL        string
	PageTitle        *string
	CompanyName      *string
	Status           string
	Reason           *string
	Values           []ValueRow
	Reports          []ReportRow
	Statements       []StatementFact
	Estimates        []EstimateFact
	SkippedItems     int
	UnparsedBlocks   int
	DuplicateKeys    int
	DerivedSkipped   int
	UnplacedSkipped  int
	UnmappedSections map[string]int
}

func (p ParsedPage) ValueCount() int  { return len(p.Statements) + len(p.Estimates) }
func (p ParsedPage) ReportCount() int { return len(p.Reports) }

func dateOnly(t time.Time) time.Time {
	return time.Date(t.Year(), t.Month(), t.Day(), 0, 0, 0, 0, time.UTC)
}

func CivilDate(year int, month time.Month, day int) time.Time {
	return time.Date(year, month, day, 0, 0, 0, 0, time.UTC)
}

func stringPtr(value string) *string {
	if value == "" {
		return nil
	}
	return &value
}

func DatasetOf(page string) string {
	if page == "Consensus" {
		return DatasetEstimates
	}
	return DatasetStatements
}
