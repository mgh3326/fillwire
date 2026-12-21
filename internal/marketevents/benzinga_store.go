package marketevents

import (
	"context"
	"errors"
	"slices"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

func (s PGStore) BenzingaSucceeded(ctx context.Context, category, from, to string) (map[string]bool, error) {
	return s.succeeded(ctx, Benzinga, category, from, to)
}

type benzingaTx interface {
	QueryRow(context.Context, string, ...any) pgx.Row
	Exec(context.Context, string, ...any) (pgconn.CommandTag, error)
}

func saveBenzingaEvents(ctx context.Context, tx benzingaTx, events []BenzingaEvent) error {
	events = slices.Clone(events)
	slices.SortStableFunc(events, func(a, b BenzingaEvent) int { return strings.Compare(a.SourceEventID, b.SourceEventID) })
	for _, e := range events {
		var seq int
		var latest string
		err := tx.QueryRow(ctx, `SELECT revision_seq,content_hash FROM public.market_event_revisions
WHERE source='benzinga' AND market='us' AND category=$1 AND source_event_id=$2
ORDER BY revision_seq DESC LIMIT 1`, e.Category, e.SourceEventID).Scan(&seq, &latest)
		if err != nil && !errors.Is(err, pgx.ErrNoRows) {
			return errors.New("Benzinga revision read failed")
		}
		if latest == e.Hash {
			continue
		}
		// The unique sequence constraint arbitrates with AT as well as other
		// scheduler runs. A race rolls back the day before any current row changes.
		tag, err := tx.Exec(ctx, `INSERT INTO public.market_event_revisions
(source,market,category,source_event_id,revision_seq,content_hash,observed_at,provider_created_at,provider_updated_at,raw_payload_json)
VALUES ('benzinga','us',$1,$2,$3,$4,$5,$6,$7,$8)
ON CONFLICT ON CONSTRAINT uq_market_event_revisions_seq DO NOTHING`,
			e.Category, e.SourceEventID, seq+1, e.Hash, e.Observed, e.Created, e.Updated, e.Payload)
		if err != nil || tag.RowsAffected() != 1 {
			return errors.New("Benzinga revision append failed")
		}
		id, err := upsertBenzingaEvent(ctx, tx, e)
		if err != nil {
			return errors.New("Benzinga event write failed")
		}
		if err := replaceBenzingaValues(ctx, tx, id, e.Values); err != nil {
			return err
		}
	}
	return nil
}

func upsertBenzingaEvent(ctx context.Context, tx benzingaTx, e BenzingaEvent) (int64, error) {
	var id int64
	var precision *string
	if e.PublishedDate != nil {
		precision = bzPtr("date")
	}
	err := tx.QueryRow(ctx, `INSERT INTO public.market_events
(source,market,country,category,source_event_id,event_date,symbol,symbols,company_name,title,currency,source_url,
 status,source_timezone,time_hint,importance,fiscal_year,fiscal_quarter,provider_created_at,provider_created_raw,
 provider_updated_at,provider_updated_raw,first_received_at,fetched_at,raw_payload_json,published_date,published_precision)
VALUES ('benzinga','us','US',$1,$2,$3::text::date,$4,$5,$6,$7,$8,$9,$10,'UTC',$11,$12,$13,$14,$15,$16,$17,$18,$19,$19,$20,$21::text::date,$22)
ON CONFLICT (source,category,market,source_event_id) WHERE source_event_id IS NOT NULL DO UPDATE SET
country='US',event_date=$3::text::date,symbol=coalesce($4,market_events.symbol),symbols=coalesce($5,market_events.symbols),
company_name=$6,title=$7,currency=$8,source_url=$9,status=$10,source_timezone='UTC',time_hint=$11,importance=$12,
fiscal_year=coalesce($13,market_events.fiscal_year),fiscal_quarter=coalesce($14,market_events.fiscal_quarter),
provider_created_at=$15,provider_created_raw=$16,provider_updated_at=$17,provider_updated_raw=$18,
fetched_at=$19,raw_payload_json=$20,release_time_utc=NULL,release_time_local=NULL,
published_date=CASE WHEN $22 IS NOT NULL AND market_events.published_precision IS DISTINCT FROM 'datetime'
 AND market_events.published_precision IS DISTINCT FROM 'minute' AND market_events.published_precision IS DISTINCT FROM 'second'
 THEN $21::text::date ELSE market_events.published_date END,
published_precision=CASE WHEN $22 IS NOT NULL AND market_events.published_precision IS DISTINCT FROM 'datetime'
 AND market_events.published_precision IS DISTINCT FROM 'minute' AND market_events.published_precision IS DISTINCT FROM 'second'
 THEN $22 ELSE market_events.published_precision END,
published_at=CASE WHEN $22 IS NOT NULL AND coalesce(market_events.published_precision,'date') NOT IN ('datetime','minute','second')
 THEN NULL ELSE market_events.published_at END,
published_offset=CASE WHEN $22 IS NOT NULL AND coalesce(market_events.published_precision,'date') NOT IN ('datetime','minute','second')
 THEN NULL ELSE market_events.published_offset END,
updated_at=now()
RETURNING id`, e.Category, e.SourceEventID, e.Date, e.Symbol, e.Symbols, e.Company, e.Title, e.Currency, e.URL, e.Status, e.TimeHint, e.Importance,
		e.Year, e.Quarter, e.Created, e.CreatedRaw, e.Updated, e.UpdatedRaw, e.Observed, e.Payload, e.PublishedDate, precision).Scan(&id)
	return id, err
}

func replaceBenzingaValues(ctx context.Context, tx benzingaTx, id int64, values []BenzingaValue) error {
	metrics, periods := make([]string, 0, len(values)), make([]string, 0, len(values))
	for _, v := range values {
		metrics = append(metrics, v.Metric)
		period := ""
		if v.Period != nil {
			period = *v.Period
		}
		periods = append(periods, period)
	}
	_, err := tx.Exec(ctx, `DELETE FROM public.market_event_values v WHERE v.event_id=$1 AND NOT EXISTS (
 SELECT 1 FROM unnest($2::text[],$3::text[]) AS keep(metric,period)
 WHERE v.metric_name=keep.metric AND coalesce(v.period,'')=keep.period)`, id, metrics, periods)
	if err != nil {
		return errors.New("Benzinga superseded value removal failed")
	}
	for _, v := range values {
		var details any
		if v.Details != nil {
			details = v.Details
		}
		_, err := tx.Exec(ctx, `INSERT INTO public.market_event_values
(event_id,metric_name,period,actual,forecast,previous,surprise,surprise_pct,unit,value_details)
VALUES ($1,$2,$3,$4::text::numeric,$5::text::numeric,$6::text::numeric,$7::text::numeric,$8::text::numeric,$9,$10)
ON CONFLICT (event_id,metric_name,(coalesce(period,''))) DO UPDATE SET
actual=$4::text::numeric,forecast=$5::text::numeric,previous=$6::text::numeric,surprise=$7::text::numeric,
surprise_pct=$8::text::numeric,unit=$9,value_details=$10,updated_at=now()`,
			id, v.Metric, v.Period, v.Actual, v.Forecast, v.Previous, v.Surprise, v.SurprisePct, bzPtr(v.Unit), details)
		if err != nil {
			return errors.New("Benzinga value write failed")
		}
	}
	return nil
}

var benzingaGrants = []tableGrant{
	{"market_events",
		"source market country category source_event_id event_date symbol symbols company_name title currency source_url status source_timezone time_hint importance fiscal_year fiscal_quarter provider_created_at provider_created_raw provider_updated_at provider_updated_raw first_received_at fetched_at raw_payload_json published_date published_precision",
		"country event_date symbol symbols company_name title currency source_url status source_timezone time_hint importance fiscal_year fiscal_quarter provider_created_at provider_created_raw provider_updated_at provider_updated_raw fetched_at raw_payload_json release_time_utc release_time_local published_date published_precision published_at published_offset updated_at",
		"id source category market source_event_id symbol symbols fiscal_year fiscal_quarter published_date published_precision published_at published_offset"},
	{"market_event_values", "event_id metric_name period actual forecast previous surprise surprise_pct unit value_details",
		"actual forecast previous surprise surprise_pct unit value_details updated_at", "event_id metric_name period"},
	{"market_event_revisions", "source market category source_event_id revision_seq content_hash observed_at provider_created_at provider_updated_at raw_payload_json",
		"", "source market category source_event_id revision_seq content_hash"},
	writerGrants[2],
}

var errBenzingaWriterNotReady = errors.New("Benzinga writer requires AT column grants, value DELETE and an active benzinga update guard")

func (s PGStore) CheckBenzingaWriter(ctx context.Context) error {
	return checkEventWriter(ctx, s.Pool.QueryRow, benzingaGrants, errBenzingaWriterNotReady, true, Benzinga)
}
