package marketevents

import (
	"context"
	"encoding/json"
	"errors"
	"regexp"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/mgh3326/fillwire/internal/krdisclosure"
)

var errCommit = errors.New("market event commit failed")

type PGStore struct{ Pool *pgxpool.Pool }

func (s PGStore) Succeeded(ctx context.Context, from, to string) (map[string]bool, error) {
	return s.succeeded(ctx, "finnhub", "earnings", from, to)
}

func (s PGStore) succeeded(ctx context.Context, source, category, from, to string) (map[string]bool, error) {
	rows, err := s.Pool.Query(ctx, `SELECT partition_date::text FROM public.market_event_ingestion_partitions
WHERE source=$1 AND category=$2 AND market='us' AND status='succeeded'
AND partition_date BETWEEN $3::text::date AND $4::text::date`, source, category, from, to)
	if err != nil {
		return nil, errors.New("market event partition read failed")
	}
	defer rows.Close()
	result := map[string]bool{}
	for rows.Next() {
		var date string
		if err := rows.Scan(&date); err != nil {
			return nil, errors.New("market event partition decode failed")
		}
		result[date] = true
	}
	if rows.Err() != nil {
		return nil, errors.New("market event partition read failed")
	}
	return result, nil
}

func sourceKey(source string) (string, string, string) {
	if source == DART {
		return "dart", "disclosure", "kr"
	}
	return "finnhub", "earnings", "us"
}

func (s PGStore) Save(ctx context.Context, source string, p Partition, skipSucceeded bool) error {
	if source == KISKSD {
		return s.saveKSD(ctx, p.KSDEvents)
	}
	err := s.save(ctx, source, p, skipSucceeded)
	if err == nil || ctx.Err() != nil || !p.Started || errors.Is(err, errCommit) {
		return err
	}
	failed := Partition{Date: p.Date, Category: p.Category, Status: "failed", Error: "bad_response"}
	return errors.Join(err, s.save(ctx, source, failed, skipSucceeded))
}

func (s PGStore) save(ctx context.Context, source string, p Partition, skipSucceeded bool) error {
	tx, err := s.Pool.Begin(ctx)
	if err != nil {
		return errors.New("market event transaction unavailable")
	}
	defer tx.Rollback(context.WithoutCancel(ctx))
	provider, category, market := sourceKey(source)
	if source == Benzinga {
		provider, category, market = Benzinga, p.Category, "us"
	}
	_, err = tx.Exec(ctx, `INSERT INTO public.market_event_ingestion_partitions(source,category,market,partition_date)
VALUES ($1,$2,$3,$4::text::date) ON CONFLICT (source,category,market,partition_date) DO NOTHING`, provider, category, market, p.Date)
	if err != nil {
		return errors.New("market event partition insert failed")
	}
	var id int64
	var previous string
	var previousCount int
	err = tx.QueryRow(ctx, `SELECT id,status,event_count FROM public.market_event_ingestion_partitions
WHERE source=$1 AND category=$2 AND market=$3 AND partition_date=$4::text::date FOR UPDATE`, provider, category, market, p.Date).Scan(&id, &previous, &previousCount)
	if err != nil {
		return errors.New("market event partition claim failed")
	}
	if skipSucceeded && previous == "succeeded" {
		return nil
	}
	for _, event := range p.Earnings {
		eventID, err := upsertEarnings(ctx, tx, event)
		if err != nil {
			return errors.New("Finnhub event write failed")
		}
		if err := saveValues(ctx, tx, eventID, event.Values); err != nil {
			return errors.New("Finnhub value write failed")
		}
	}
	for _, filing := range p.Filings {
		eventID, err := upsertDART(ctx, tx, filing)
		if err != nil {
			return errors.New("DART event write failed")
		}
		if err := saveValues(ctx, tx, eventID, filing.Values); err != nil {
			return errors.New("DART value write failed")
		}
	}
	count := p.EventCount()
	if source == Benzinga {
		if err := saveBenzingaEvents(ctx, tx, p.BenzingaEvents); err != nil {
			return err
		}
		if previous == "succeeded" && p.Status != "failed" {
			p.Status, count = "succeeded", previousCount
		}
	}
	_, err = tx.Exec(ctx, `UPDATE public.market_event_ingestion_partitions SET status=$2,
started_at=CASE WHEN $3 THEN now() ELSE started_at END,
finished_at=CASE WHEN $2 IN ('succeeded','failed') THEN now() ELSE finished_at END,
event_count=CASE WHEN $2='succeeded' THEN $4 WHEN $2='pending' THEN 0 ELSE event_count END,
last_error=CASE WHEN $2='failed' THEN $5 ELSE NULL END,
retry_count=retry_count+CASE WHEN $2='failed' THEN 1 ELSE 0 END,
updated_at=now() WHERE id=$1`, id, p.Status, p.Started, count, p.Error)
	if err != nil {
		return errors.New("market event partition update failed")
	}
	if err := tx.Commit(ctx); err != nil {
		return errCommit
	}
	return nil
}

func upsertEarnings(ctx context.Context, tx pgx.Tx, e Earnings) (int64, error) {
	var id int64
	err := tx.QueryRow(ctx, `INSERT INTO public.market_events
(source,category,market,country,symbol,title,event_date,source_timezone,time_hint,status,fiscal_year,fiscal_quarter,raw_payload_json)
VALUES ('finnhub','earnings','us','US',$1,$2,$3::text::date,'America/New_York',$4,$5,$6,$7,$8)
ON CONFLICT (source,category,market,(coalesce(symbol,'')),event_date,(coalesce(fiscal_year,0)),(coalesce(fiscal_quarter,0)))
WHERE source_event_id IS NULL DO UPDATE SET country=excluded.country,company_name=NULL,title=excluded.title,
release_time_utc=NULL,release_time_local=NULL,source_timezone=excluded.source_timezone,time_hint=excluded.time_hint,
importance=NULL,status=excluded.status,source_url=NULL,raw_payload_json=excluded.raw_payload_json,updated_at=now()
RETURNING id`, e.Symbol, e.Title, e.Date, e.TimeHint, e.Status, e.Year, e.Quarter, e.Payload).Scan(&id)
	return id, err
}

var timedReceipt = regexp.MustCompile(`[T ]\d{2}:\d{2}`)

func upsertDART(ctx context.Context, tx pgx.Tx, f Filing) (int64, error) {
	e := f.Event
	if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock($1)", krdisclosure.DailyIdentityLock(e.SourceEventID)); err != nil {
		return 0, err
	}
	// Read only the stored receipt time: decoding the whole JSONB into a Go map
	// rounds large numbers, so the stored payload must not pass through Go.
	rows, err := tx.Query(ctx, `SELECT id,raw_payload_json->>'rcept_dt' FROM public.market_events
WHERE source='dart' AND source_event_id=$1 FOR UPDATE`, e.SourceEventID)
	if err != nil {
		return 0, err
	}
	var id int64
	var storedTime *string
	if rows.Next() {
		err = rows.Scan(&id, &storedTime)
		if err == nil && rows.Next() {
			err = errors.New("duplicate DART receipt identity")
		}
	}
	rows.Close()
	if err != nil {
		return 0, err
	}
	if rows.Err() != nil {
		return 0, rows.Err()
	}
	date, err := time.Parse(time.DateOnly, e.EventDate)
	if err != nil {
		return 0, err
	}
	if id == 0 {
		err = tx.QueryRow(ctx, `INSERT INTO public.market_events
(source,category,market,country,symbol,company_name,title,event_date,published_date,published_precision,group_key,
source_timezone,time_hint,status,source_event_id,source_url,raw_payload_json,first_received_at)
VALUES ('dart',$1,$2,$3,$4,$5,$6,$7,$8::text::date,$9,$10,$11,$12,$13,$14,$15,$16,$17) RETURNING id`,
			e.Category, e.Market, e.Country, e.Symbol, e.CompanyName, e.Title, date, e.PublishedDate, e.PublishedPrecision, e.GroupKey,
			e.SourceTimezone, e.TimeHint, e.Status, e.SourceEventID, e.SourceURL, e.RawPayload, e.FirstReceivedAt).Scan(&id)
		return id, err
	}
	stored := ""
	if storedTime != nil {
		stored = *storedTime
	}
	e, patchTime := dartUpdateEvidence(e, stored, f.PreserveDetail)
	_, err = tx.Exec(ctx, `UPDATE public.market_events SET category=$2,market=$3,country=$4,symbol=coalesce($5,symbol),company_name=$6,title=$7,
event_date=CASE WHEN $8 THEN event_date ELSE $9 END,
published_date=CASE WHEN $11::text IS NULL OR published_precision IN ('datetime','minute','second') THEN
 CASE WHEN $11 IS NULL THEN NULL ELSE published_date END ELSE $10::text::date END,
published_precision=CASE WHEN $11 IS NOT NULL AND published_precision IN ('datetime','minute','second') THEN published_precision ELSE $11 END,
published_at=CASE WHEN $11 IS NOT NULL AND published_precision IN ('datetime','minute','second') THEN published_at ELSE NULL END,
published_offset=CASE WHEN $11 IS NOT NULL AND published_precision IN ('datetime','minute','second') THEN published_offset ELSE NULL END,
group_key=$12,release_time_utc=NULL,release_time_local=NULL,source_timezone=$13,time_hint=$14,importance=NULL,status=$15,
source_url=$16,
raw_payload_json=CASE WHEN NOT $8 THEN $17::jsonb WHEN $18::text IS NULL THEN raw_payload_json
 ELSE jsonb_set(coalesce(raw_payload_json,'{}'::jsonb),'{rcept_dt}',to_jsonb($18::text)) END,
updated_at=now() WHERE id=$1`,
		id, e.Category, e.Market, e.Country, e.Symbol, e.CompanyName, e.Title, f.PreserveDetail, date, e.PublishedDate, e.PublishedPrecision,
		e.GroupKey, e.SourceTimezone, e.TimeHint, e.Status, e.SourceURL, e.RawPayload, patchTime)
	return id, err
}

// Update the raw receipt time and publication tuple together, even when
// the rest of the stored detail must survive an incomplete detail fetch. With
// preserveDetail the database keeps its payload and the returned time, when
// non-nil, is the only value to patch into it.
func dartUpdateEvidence(e krdisclosure.Event, storedTime string, preserveDetail bool) (krdisclosure.Event, *string) {
	incomingTime := text(e.RawPayload, "rcept_dt")
	current := incomingTime
	if preserveDetail {
		current = storedTime
	}
	if !timedReceipt.MatchString(incomingTime) && timedReceipt.MatchString(storedTime) {
		incomingTime = storedTime
		e.PublishedDate, e.PublishedPrecision = nil, nil
	}
	if !timedReceipt.MatchString(incomingTime) || incomingTime == current {
		return e, nil
	}
	if preserveDetail {
		return e, &incomingTime
	}
	e.RawPayload = clonePayload(e.RawPayload)
	e.RawPayload["rcept_dt"] = incomingTime
	return e, nil
}

func clonePayload(payload map[string]any) map[string]any {
	result := make(map[string]any, len(payload))
	for key, value := range payload {
		result[key] = value
	}
	return result
}

func saveValues(ctx context.Context, tx pgx.Tx, id int64, values []Value) error {
	return saveEventValues(ctx, tx, id, values, false)
}

func saveEventValues(ctx context.Context, tx pgx.Tx, id int64, values []Value, emptyUnitIsNull bool) error {
	for _, v := range values {
		var details []byte
		if v.Details != nil {
			details, _ = json.Marshal(v.Details)
		}
		var unit any = v.Unit
		if emptyUnitIsNull && v.Unit == "" {
			unit = nil
		}
		_, err := tx.Exec(ctx, `INSERT INTO public.market_event_values(event_id,metric_name,period,actual,forecast,unit,value_details)
VALUES ($1,$2,$3,$4::text::numeric,$5::text::numeric,$6,$7)
ON CONFLICT (event_id,metric_name,(coalesce(period,''))) DO UPDATE SET
actual=CASE WHEN excluded.value_details IS NULL THEN excluded.actual ELSE market_event_values.actual END,
forecast=CASE WHEN excluded.value_details IS NULL THEN excluded.forecast ELSE market_event_values.forecast END,
unit=excluded.unit,value_details=coalesce(excluded.value_details,market_event_values.value_details),updated_at=now()`,
			id, v.Metric, v.Period, v.Actual, v.Forecast, unit, details)
		if err != nil {
			return err
		}
	}
	return nil
}
