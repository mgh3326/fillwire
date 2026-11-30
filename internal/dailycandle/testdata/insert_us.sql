INSERT INTO public.us_candles_1d (time, symbol, exchange, open, high, low, close, adj_close, volume, value, source, ingested_at, first_received_at)
SELECT time, symbol, exchange, open, high, low, close, adj_close, volume, value, source, statement_timestamp(), statement_timestamp()
FROM (
    SELECT CAST(i.time AS timestamptz) AS time, CAST(i.symbol AS text) AS symbol, CAST(i.exchange AS text) AS exchange, CAST(i.open AS numeric) AS open, CAST(i.high AS numeric) AS high, CAST(i.low AS numeric) AS low, CAST(i.close AS numeric) AS close, CAST(i.adj_close AS numeric) AS adj_close, CAST(i.volume AS numeric) AS volume, CAST(i.value AS numeric) AS value, CAST(i.source AS text) AS source
    FROM unnest($1::text[], $2::text[], $3::text[], $4::text[], $5::text[], $6::text[], $7::text[], $8::text[], $9::text[], $10::text[], $11::text[]) AS i(time, symbol, exchange, open, high, low, close, adj_close, volume, value, source)
) AS i
ON CONFLICT (time, symbol, exchange) DO NOTHING
RETURNING to_char(time AT TIME ZONE 'UTC', 'YYYY-MM-DD');

-- conflicts only: classify against the stored row
SELECT to_char(i.time AT TIME ZONE 'UTC', 'YYYY-MM-DD') AS date,
       t.time IS NOT NULL AS existed,
       COALESCE((t.open, t.high, t.low, t.close, t.adj_close, t.volume, t.value, t.source) IS DISTINCT FROM (i.open, i.high, i.low, i.close, i.adj_close, i.volume, i.value, i.source), FALSE) AS differs,
       COALESCE((t.source = 'yahoo_fallback' OR i.source = 'kis' OR i.source = 'toss_fallback' OR i.source = t.source), FALSE) AS precedence
FROM (
    SELECT CAST(i.time AS timestamptz) AS time, CAST(i.symbol AS text) AS symbol, CAST(i.exchange AS text) AS exchange, CAST(i.open AS numeric) AS open, CAST(i.high AS numeric) AS high, CAST(i.low AS numeric) AS low, CAST(i.close AS numeric) AS close, CAST(i.adj_close AS numeric) AS adj_close, CAST(i.volume AS numeric) AS volume, CAST(i.value AS numeric) AS value, CAST(i.source AS text) AS source
    FROM unnest($1::text[], $2::text[], $3::text[], $4::text[], $5::text[], $6::text[], $7::text[], $8::text[], $9::text[], $10::text[], $11::text[]) AS i(time, symbol, exchange, open, high, low, close, adj_close, volume, value, source)
) AS i
LEFT JOIN public.us_candles_1d AS t ON t.time = i.time AND t.symbol = i.symbol AND t.exchange = i.exchange
WHERE to_char(i.time AT TIME ZONE 'UTC', 'YYYY-MM-DD') = ANY($12::text[])
ORDER BY 1
