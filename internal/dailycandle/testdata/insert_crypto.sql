INSERT INTO public.crypto_candles_1d (instrument_id, time, open, high, low, close, base_volume, quote_volume, is_closed, source, ingested_at, first_received_at)
SELECT instrument_id, time, open, high, low, close, base_volume, quote_volume, is_closed, source, statement_timestamp(), statement_timestamp()
FROM (
    SELECT CAST(i.instrument_id AS bigint) AS instrument_id, CAST(i.time AS timestamptz) AS time, CAST(i.open AS numeric) AS open, CAST(i.high AS numeric) AS high, CAST(i.low AS numeric) AS low, CAST(i.close AS numeric) AS close, CAST(i.base_volume AS numeric) AS base_volume, CAST(i.quote_volume AS numeric) AS quote_volume, CAST(i.is_closed AS boolean) AS is_closed, CAST(i.source AS text) AS source
    FROM unnest($1::text[], $2::text[], $3::text[], $4::text[], $5::text[], $6::text[], $7::text[], $8::text[], $9::text[], $10::text[]) AS i(instrument_id, time, open, high, low, close, base_volume, quote_volume, is_closed, source)
) AS i
ON CONFLICT (instrument_id, time) DO NOTHING
RETURNING to_char(time AT TIME ZONE 'UTC', 'YYYY-MM-DD');

-- conflicts only: classify against the stored row
SELECT to_char(i.time AT TIME ZONE 'UTC', 'YYYY-MM-DD') AS date,
       t.time IS NOT NULL AS existed,
       COALESCE((t.open, t.high, t.low, t.close, t.base_volume, t.quote_volume, t.is_closed, t.source) IS DISTINCT FROM (i.open, i.high, i.low, i.close, i.base_volume, i.quote_volume, i.is_closed, i.source), FALSE) AS differs,
       COALESCE((NOT (t.is_closed = TRUE AND i.is_closed = TRUE AND t.source = i.source)), FALSE) AS precedence
FROM (
    SELECT CAST(i.instrument_id AS bigint) AS instrument_id, CAST(i.time AS timestamptz) AS time, CAST(i.open AS numeric) AS open, CAST(i.high AS numeric) AS high, CAST(i.low AS numeric) AS low, CAST(i.close AS numeric) AS close, CAST(i.base_volume AS numeric) AS base_volume, CAST(i.quote_volume AS numeric) AS quote_volume, CAST(i.is_closed AS boolean) AS is_closed, CAST(i.source AS text) AS source
    FROM unnest($1::text[], $2::text[], $3::text[], $4::text[], $5::text[], $6::text[], $7::text[], $8::text[], $9::text[], $10::text[]) AS i(instrument_id, time, open, high, low, close, base_volume, quote_volume, is_closed, source)
) AS i
LEFT JOIN public.crypto_candles_1d AS t ON t.instrument_id = i.instrument_id AND t.time = i.time
WHERE to_char(i.time AT TIME ZONE 'UTC', 'YYYY-MM-DD') = ANY($11::text[])
ORDER BY 1
