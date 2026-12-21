package marketevents

import (
	"context"
	"errors"
	"slices"
	"strings"

	"github.com/jackc/pgx/v5"
)

func (s PGStore) saveKSD(ctx context.Context, events []KSDEvent) error {
	if len(events) == 0 {
		return nil
	}
	// Keep duplicate identities in provider order and lock different identities
	// in the same order across concurrent runs.
	events = slices.Clone(events)
	slices.SortStableFunc(events, func(a, b KSDEvent) int {
		return strings.Compare(a.SourceEventID, b.SourceEventID)
	})
	tx, err := s.Pool.Begin(ctx)
	if err != nil {
		return errors.New("KSD transaction unavailable")
	}
	defer tx.Rollback(context.WithoutCancel(ctx))
	for _, event := range events {
		id, err := upsertKSD(ctx, tx, event)
		if err != nil {
			return errors.New("KSD event write failed")
		}
		keep := make([]string, 0, len(event.Values))
		for _, value := range event.Values {
			keep = append(keep, value.Metric)
		}
		// KSD metrics are unperiodized and each provider row is a complete
		// record. Remove superseded values under the event row's UPSERT lock.
		if _, err := tx.Exec(ctx, `DELETE FROM public.market_event_values
WHERE event_id=$1 AND (coalesce(period,'')<>'' OR NOT(metric_name=ANY($2::text[])))`, id, keep); err != nil {
			return errors.New("KSD superseded value removal failed")
		}
		if err := saveEventValues(ctx, tx, id, event.Values, true); err != nil {
			return errors.New("KSD value write failed")
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return errCommit
	}
	return nil
}

func upsertKSD(ctx context.Context, tx pgx.Tx, e KSDEvent) (int64, error) {
	var id int64
	err := tx.QueryRow(ctx, `INSERT INTO public.market_events
(source,category,market,country,currency,symbol,company_name,title,event_date,source_timezone,time_hint,status,source_event_id,
raw_payload_json,first_received_at,fetched_at)
VALUES ('kis_ksd',$1,'kr','KR','KRW',$2,$3,$4,$5::text::date,'Asia/Seoul','unknown','scheduled',$6,$7,$8,$8)
ON CONFLICT (source,category,market,source_event_id) WHERE source_event_id IS NOT NULL DO UPDATE SET
country=excluded.country,currency=excluded.currency,symbol=excluded.symbol,company_name=excluded.company_name,title=excluded.title,
event_date=excluded.event_date,source_timezone=excluded.source_timezone,time_hint=excluded.time_hint,status=excluded.status,
raw_payload_json=excluded.raw_payload_json,fetched_at=excluded.fetched_at,updated_at=now()
RETURNING id`, e.Category, e.Symbol, e.CompanyName, e.Title, e.EventDate, e.SourceEventID, e.Payload, e.FirstReceivedAt).Scan(&id)
	return id, err
}
