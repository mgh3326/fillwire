package marketevents

import (
	"context"
	"errors"
	"regexp"
	"strings"
)

var errWriterNotReady = errors.New("market events writer requires AT hk 9645 grants and hk 9648 update grants and guard")

type tableGrant struct {
	table                      string
	insert, update, selectCols string
}

var writerGrants = []tableGrant{
	{"market_events", "source category market country symbol company_name title event_date published_date published_precision group_key source_timezone time_hint status source_event_id source_url raw_payload_json first_received_at fiscal_year fiscal_quarter",
		"category market country symbol company_name title event_date published_date published_precision published_at published_offset group_key release_time_utc release_time_local source_timezone time_hint importance status source_url raw_payload_json updated_at", ""},
	{"market_event_values", "event_id metric_name period actual forecast unit value_details", "actual forecast unit value_details updated_at", "event_id metric_name period actual forecast unit value_details"},
	{"market_event_ingestion_partitions", "source category market partition_date", "status started_at finished_at event_count last_error retry_count updated_at", "id source category market partition_date status started_at finished_at event_count retry_count"},
}

// CheckWriter verifies the grants and known AT trigger before operator-enabled
// polling can spend provider quota. It requires no database mutations.
func (s PGStore) CheckWriter(ctx context.Context) error {
	for _, grant := range writerGrants {
		var permitted bool
		err := s.Pool.QueryRow(ctx, `SELECT current_user='at_marketdata_writer'
AND coalesce(pg_catalog.has_sequence_privilege(pg_catalog.to_regclass($1 || '_id_seq'),'USAGE'),false)
AND (cardinality($4::text[])<>0 OR coalesce(pg_catalog.has_table_privilege(pg_catalog.to_regclass($1),'SELECT'),false))
AND NOT EXISTS (
 SELECT 1 FROM (SELECT unnest($2::text[]) AS column_name, 'INSERT' AS privilege
 UNION ALL SELECT unnest($3::text[]), 'UPDATE'
 UNION ALL SELECT unnest($4::text[]), 'SELECT') AS required
 WHERE NOT coalesce(pg_catalog.has_column_privilege(pg_catalog.to_regclass($1),column_name,privilege),false)
)`, "public."+grant.table, grantColumns(grant.insert), grantColumns(grant.update), grantColumns(grant.selectCols)).Scan(&permitted)
		if err != nil || !permitted {
			return errWriterNotReady
		}
	}
	var guard string
	err := s.Pool.QueryRow(ctx, `SELECT p.prosrc FROM pg_catalog.pg_trigger t
JOIN pg_catalog.pg_proc p ON p.oid=t.tgfoid
WHERE t.tgrelid=pg_catalog.to_regclass('public.market_events')
AND t.tgname='trg_market_events_writer_notice_source_guard' AND t.tgenabled IN ('O','A')
AND (t.tgtype & 19)=19`).Scan(&guard)
	if err != nil || !guardSupportsDailyEvents(guard) {
		return errWriterNotReady
	}
	return nil
}

func grantColumns(raw string) []string {
	return append([]string{}, strings.Fields(raw)...)
}

var guardedSourceList = regexp.MustCompile(`(?i)\bOLD\.source\s+NOT\s+IN\s*\(([^)]*)\)`)

func guardSupportsDailyEvents(body string) bool {
	allowed := guardedSourceList.FindStringSubmatch(body)
	if allowed == nil {
		return false
	}
	for _, source := range []string{"upbit_notice", "bithumb_notice", "dart", "finnhub"} {
		if !strings.Contains(allowed[1], "'"+source+"'") {
			return false
		}
	}
	return true
}
