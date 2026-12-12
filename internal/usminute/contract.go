// Package usminute writes KIS US closed minute bars to auto_trader's
// public.us_candles_1m (hk 7493, decision/2026-11-30/at-market-data-to-fillwire),
// the operational minute store since hk 8715 (hk 8719 moved the writer from
// research). Its key columns are time and exchange; exchange holds the venue.
//
// Until auto_trader hk 7488 publishes the writer contract and schema snapshot,
// every rule here mirrors the Python writer at auto_trader origin/main
// e6f8cd27b (app/services/research_candles/session_minutes_collector.py,
// session_segment.py, minute_ingest.py and the alembic revisions
// 20261124_hk6145_session_minutes, 20261125_hk6322_us_toss_venue and
// 20261127_hk7037_us_kis_day):
//
//   - the same fourteen columns under their public names, INSERT ... ON
//     CONFLICT (time, symbol, exchange) DO UPDATE of the receipt columns only
//     while the stored row has no genuine receipt (legacy NULL batch, backfill
//     or promotion), so retrieved_at stays the first receipt. The writer role
//     needs column UPDATE for this (auto_trader hk 8857);
//   - only closed bars (start + 1 min + 10 s <= the instant read before the
//     request) — marketminute.BarsFromFrame already applies it, and Row
//     checks it again against the receipt;
//   - session_date is the ET trading day that rolls over at 20:00 ET and
//     session_segment is session_segment_of, both computed by marketminute;
//   - source KIS. Regular venues are NASD/NYSE/AMEX. KIS day-market bars
//     (EXCD BAQ/BAY/BAA) are written as the one venue KIS_DAY, labelled
//     US_DAY inside the calendar's day-market window and UNKNOWN outside it,
//     with the KIS per-bar value. They are never written as TOSS_INTEGRATED:
//     that venue is the Python Toss feed (source TOSS, value NULL), and a
//     shared primary key would silently drop one source's row.
//
// The writer is off by default. Modes: dry counts rows, shadow appends them to
// JSONL, write inserts them through a DSN for the at_marketdata_writer role.
// This package imports no order, ledger or token-issuance code.
package usminute

import "time"

// Table is the only table this package writes.
const Table = "public.us_candles_1m"

// Columns is the insert column list, in order.
var Columns = []string{
	"time", "session_date", "symbol", "exchange", "session_segment", "source",
	"open", "high", "low", "close", "volume", "value", "retrieved_at", "batch_id",
}

// ConflictKey is the unique key of the insert's conflict clause.
var ConflictKey = []string{"time", "symbol", "exchange"}

// Venue, segment and source vocabularies of the table's CHECK constraints.
const (
	VenueNASD           = "NASD"
	VenueNYSE           = "NYSE"
	VenueAMEX           = "AMEX"
	VenueTossIntegrated = "TOSS_INTEGRATED"
	VenueKISDay         = "KIS_DAY"

	SegmentPre     = "US_PRE"
	SegmentRegular = "US_REGULAR"
	SegmentPost    = "US_POST"
	SegmentDay     = "US_DAY"
	SegmentUnknown = "UNKNOWN"

	SourceKIS     = "KIS"
	SourceToss    = "TOSS"
	SourceYahoo   = "YAHOO"
	SourceUnknown = "UNKNOWN"
)

// TableVenues, TableSegments and TableSources are the CHECK lists.
var (
	TableVenues   = []string{VenueNASD, VenueNYSE, VenueAMEX, VenueTossIntegrated, VenueKISDay}
	TableSegments = []string{SegmentPre, SegmentRegular, SegmentPost, SegmentDay, SegmentUnknown}
	TableSources  = []string{SourceKIS, SourceToss, SourceYahoo, SourceUnknown}
)

// RegularVenues are the KIS listing-exchange venues a regular read writes.
var RegularVenues = []string{VenueNASD, VenueNYSE, VenueAMEX}

// kisDayCodes maps the KIS day-market exchange codes to the table venue.
var kisDayCodes = map[string]bool{"BAQ": true, "BAY": true, "BAA": true}

// closeGrace is the closed-bar margin: a bar is stored only when its start plus
// one minute plus ten seconds is not after the receipt.
const closeGrace = time.Minute + 10*time.Second

// BatchPrefix starts every batch_id this writer stamps. It differs from the
// Python collector's "session-minutes" so the compare tool can tell the two
// writers' rows apart; the format otherwise matches new_batch_id.
const BatchPrefix = "fillwire-minutes-us"

func contains(list []string, value string) bool {
	for _, item := range list {
		if item == value {
			return true
		}
	}
	return false
}
