package marketevents

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// CompareBenzinga compares current evidence and the latest revision hash
// between two read-only snapshots. Observation times are local to each run.
func CompareBenzinga(ctx context.Context, reference, candidate *pgxpool.Pool, from, to string) (CompareReport, error) {
	a, err := benzingaSnapshot(ctx, reference, from, to)
	if err != nil {
		return CompareReport{}, fmt.Errorf("Benzinga reference: %w", err)
	}
	b, err := benzingaSnapshot(ctx, candidate, from, to)
	if err != nil {
		return CompareReport{}, fmt.Errorf("Benzinga candidate: %w", err)
	}
	report := compareSnapshots(Capture{Source: Benzinga, From: from, To: to}, a, b)
	if len(a[partitionsTable]) == 0 || len(b[partitionsTable]) == 0 {
		return report, errors.New("Benzinga comparison requires partitions on both sides")
	}
	for _, side := range []snapshot{a, b} {
		for _, p := range side[partitionsTable] {
			if p["status"] == "failed" || p["status"] == "running" {
				return report, errors.New("Benzinga comparison window contains a failed or running partition")
			}
		}
	}
	return report, nil
}

func benzingaSnapshot(ctx context.Context, pool *pgxpool.Pool, from, to string) (snapshot, error) {
	tx, err := pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		return nil, errors.New("snapshot unavailable")
	}
	defer tx.Rollback(context.WithoutCancel(ctx))
	result := newSnapshot()
	const eventWindow = `e.source='benzinga' AND e.market='us' AND e.event_date BETWEEN $1::text::date AND $2::text::date`
	queries := []struct{ table, sql string }{
		{eventsTable, `SELECT jsonb_build_array(e.category,e.source_event_id)::text,row_to_json(p) FROM public.market_events e
CROSS JOIN LATERAL (SELECT e.country,e.event_date,e.symbol,e.symbols,e.company_name,e.title,e.currency,e.source_url,
e.status,e.source_timezone,e.time_hint,e.importance,e.fiscal_year,e.fiscal_quarter,e.release_time_utc AT TIME ZONE 'UTC' AS release_time_utc,e.release_time_local,
e.provider_created_at AT TIME ZONE 'UTC' AS provider_created_at,e.provider_created_raw,
e.provider_updated_at AT TIME ZONE 'UTC' AS provider_updated_at,e.provider_updated_raw,e.published_date,e.published_precision,
e.published_at AT TIME ZONE 'UTC' AS published_at,e.published_offset,e.raw_payload_json,e.first_received_at IS NOT NULL AS first_received,
(SELECT r.content_hash FROM public.market_event_revisions r
 WHERE r.source=e.source AND r.market=e.market AND r.category=e.category AND r.source_event_id=e.source_event_id
 ORDER BY r.revision_seq DESC LIMIT 1) AS latest_revision_hash) p
WHERE ` + eventWindow},
		{valuesTable, `SELECT jsonb_build_array(e.category,e.source_event_id,v.metric_name,v.period)::text,row_to_json(p)
FROM public.market_event_values v JOIN public.market_events e ON e.id=v.event_id
CROSS JOIN LATERAL (SELECT v.actual,v.forecast,v.previous,v.surprise,v.surprise_pct,v.unit,v.value_details) p
WHERE ` + eventWindow},
		{partitionsTable, `SELECT jsonb_build_array(category,partition_date)::text,jsonb_build_object('status',status,'event_count',event_count)
FROM public.market_event_ingestion_partitions
WHERE source='benzinga' AND market='us' AND partition_date BETWEEN $1::text::date AND $2::text::date`},
	}
	for _, q := range queries {
		rows, err := tx.Query(ctx, q.sql, from, to)
		if err != nil {
			return nil, errors.New("snapshot query failed")
		}
		for rows.Next() {
			var key string
			var raw []byte
			if err := rows.Scan(&key, &raw); err != nil {
				rows.Close()
				return nil, errors.New("snapshot row failed")
			}
			decoder := json.NewDecoder(bytes.NewReader(raw))
			decoder.UseNumber()
			var fields map[string]any
			if decoder.Decode(&fields) != nil || result[q.table][key] != nil {
				rows.Close()
				return nil, errors.New("snapshot row invalid or duplicate")
			}
			result[q.table][key] = fields
		}
		rows.Close()
		if rows.Err() != nil {
			return nil, errors.New("snapshot read failed")
		}
	}
	return result, nil
}
