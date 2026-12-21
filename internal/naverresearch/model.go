// Package naverresearch collects metadata from Naver's public research JSON API.
package naverresearch

import (
	"context"
	"encoding/json"
	"time"
)

const (
	SourceName   = "naver_research"
	Source       = "naver_research"
	PageSize     = 20
	MaxPages     = 5
	MaxListPages = 100
)

var Categories = []string{"market", "company", "industry", "invest", "economy"}

// Item is the list representation returned by researches/v2.
type Item struct {
	Position    int    `json:"-"`
	NID         string `json:"nid"`
	Title       string `json:"title"`
	Content     string `json:"content"`
	BrokerName  string `json:"brokerName"`
	BrokerCode  string `json:"brokerCode"`
	WriteDate   string `json:"writeDate"`
	ItemCode    string `json:"itemCode"`
	ItemName    string `json:"itemName"`
	GoalPrice   string `json:"goalPrice"`
	OpinionText string `json:"opinionText"`
	OpinionType string `json:"opinionType"`
}

type Detail struct {
	NID         string `json:"nid"`
	AttachURL   string `json:"attachUrl"`
	AttachName  string `json:"attachName"`
	GoalPrice   string `json:"goalPrice"`
	OpinionText string `json:"opinionText"`
	OpinionType string `json:"opinionType"`
}

type Report struct {
	DedupKey                   string          `json:"dedup_key"`
	ReportType                 string          `json:"report_type"`
	Source                     string          `json:"source"`
	SourceReportID             string          `json:"source_report_id"`
	Title                      string          `json:"title"`
	Category                   string          `json:"category"`
	Analyst                    *string         `json:"analyst"`
	PublishedAtText            *string         `json:"published_at_text"`
	PublishedDate              *string         `json:"published_date"`
	SummaryText                string          `json:"summary_text"`
	DetailTitle                *string         `json:"detail_title"`
	DetailSubtitle             *string         `json:"detail_subtitle"`
	DetailExcerpt              string          `json:"detail_excerpt"`
	PDFURL                     *string         `json:"pdf_url"`
	PDFFilename                *string         `json:"pdf_filename"`
	SymbolCandidates           json.RawMessage `json:"symbol_candidates"`
	RawTextPolicy              string          `json:"raw_text_policy"`
	AttributionPublisher       *string         `json:"attribution_publisher"`
	AttributionCopyrightNotice string          `json:"attribution_copyright_notice"`
}

type IngestionRun struct {
	RunUUID         string          `json:"run_uuid"`
	PayloadVersion  string          `json:"payload_version"`
	Source          string          `json:"source"`
	StartedAt       time.Time       `json:"started_at"`
	ReportCount     int             `json:"report_count"`
	Errors          json.RawMessage `json:"errors"`
	Flags           json.RawMessage `json:"flags"`
	CopyrightNotice string          `json:"copyright_notice"`
}

type Page struct {
	Items   []Item
	Errors  []ItemError
	Count   int
	HasNext bool
	Index   int
}

type ItemError struct {
	NID      string `json:"nid,omitempty"`
	Code     string `json:"code"`
	Position int    `json:"position"`
}

type Client interface {
	List(context.Context, string, int, int) (Page, error)
	Detail(context.Context, string, string) (Detail, error)
}

type Store interface {
	KnownIDs(context.Context, string) (map[string]struct{}, error)
	Ingest(context.Context, IngestionRun, []Report) (int, error)
}
