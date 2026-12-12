-- Schema snapshot of the two tables this writer touches, vendored from
-- auto_trader@407635618:
--   alembic/versions/87541fdbc954_add_kr_candles_timescale.py (CREATE TABLE)
--   alembic/versions/20261211_hk8715_public_minutes.py (receipt columns,
--   value NULL)
--   alembic/versions/20261126_hk6757_kr_auction_revisions.py
-- Hypertable, caggs, indexes, grants and the guard trigger are omitted: they do
-- not change what a first INSERT accepts. Used only by the opt-in integration
-- test.
CREATE SCHEMA IF NOT EXISTS research;

CREATE TABLE public.kr_candles_1m (
    time TIMESTAMPTZ NOT NULL,
    symbol TEXT NOT NULL,
    venue TEXT NOT NULL,
    open NUMERIC NOT NULL,
    high NUMERIC NOT NULL,
    low NUMERIC NOT NULL,
    close NUMERIC NOT NULL,
    volume NUMERIC NOT NULL,
    value NUMERIC,
    session_date_kst DATE,
    session_segment TEXT,
    source TEXT,
    retrieved_at TIMESTAMPTZ,
    batch_id TEXT,
    receipt_ohlcv JSONB,
    CONSTRAINT ck_kr_candles_1m_venue
        CHECK (venue IN ('KRX', 'NTX')),
    CHECK (session_segment IN ('KRX_REGULAR', 'NXT_PRE', 'NXT_OVERLAP', 'NXT_POST', 'UNKNOWN', 'KRX_AFTER')),
    CHECK (source IN ('KIWOOM', 'KIS', 'TOSS', 'UNKNOWN')),
    CONSTRAINT uq_kr_candles_1m_time_symbol_venue
        UNIQUE (time, symbol, venue)
);

CREATE TABLE research.kr_auction_minute_revisions (
    time_utc TIMESTAMPTZ NOT NULL,
    symbol TEXT NOT NULL,
    venue TEXT NOT NULL CHECK (venue = 'KRX'),
    open NUMERIC NOT NULL,
    high NUMERIC NOT NULL,
    low NUMERIC NOT NULL,
    close NUMERIC NOT NULL,
    volume NUMERIC NOT NULL CHECK (volume > 0),
    value NUMERIC,
    revised_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (time_utc, symbol, venue)
);
