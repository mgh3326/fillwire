-- public.us_candles_1m as at_schema_us_candles_1m.json describes it (auto_trader
-- 407635618). Hypertable, indexes, grants and the guard trigger are omitted.
-- Used only by the PostgreSQL CI test.

CREATE TABLE public.us_candles_1m (
    time TIMESTAMPTZ NOT NULL,
    symbol TEXT NOT NULL,
    exchange TEXT NOT NULL,
    open NUMERIC NOT NULL,
    high NUMERIC NOT NULL,
    low NUMERIC NOT NULL,
    close NUMERIC NOT NULL,
    volume NUMERIC NOT NULL,
    value NUMERIC,
    session_date DATE,
    session_segment TEXT,
    source TEXT,
    retrieved_at TIMESTAMPTZ,
    batch_id TEXT,
    receipt_ohlcv JSONB,
    CHECK (exchange IN ('NASD', 'NYSE', 'AMEX', 'TOSS_INTEGRATED', 'KIS_DAY')),
    CHECK (session_segment IN ('US_PRE', 'US_REGULAR', 'US_POST', 'US_DAY', 'UNKNOWN')),
    CHECK (source IN ('KIS', 'TOSS', 'YAHOO', 'UNKNOWN')),
    UNIQUE (time, symbol, exchange)
);
