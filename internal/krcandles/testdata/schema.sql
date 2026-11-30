-- Schema snapshot of the two tables this writer touches, vendored from
-- auto_trader@e6f8cd27b (hk 7492; replace with the hk 7488 snapshot once it
-- lands):
--   alembic/versions/20260803_research_kr_candles.py (CREATE TABLE)
--   alembic/versions/20261124_hk6145_session_minutes.py (KRX_AFTER, value NULL)
--   alembic/versions/20261126_hk6757_kr_auction_revisions.py
-- Hypertable, caggs, indexes and grants are omitted: they do not change what
-- an INSERT accepts. Used only by the opt-in integration test.
CREATE SCHEMA IF NOT EXISTS research;

CREATE TABLE research.kr_candles_1m (
    time_utc TIMESTAMPTZ NOT NULL,
    session_date_kst DATE NOT NULL,
    symbol TEXT NOT NULL,
    venue TEXT NOT NULL,
    session_segment TEXT NOT NULL,
    source TEXT NOT NULL,
    open NUMERIC NOT NULL,
    high NUMERIC NOT NULL,
    low NUMERIC NOT NULL,
    close NUMERIC NOT NULL,
    volume NUMERIC NOT NULL,
    value NUMERIC,
    retrieved_at TIMESTAMPTZ NOT NULL,
    batch_id TEXT NOT NULL,
    CONSTRAINT ck_research_kr_candles_1m_venue
        CHECK (venue IN ('KRX', 'NTX')),
    CONSTRAINT ck_research_kr_candles_1m_session_segment
        CHECK (session_segment IN ('KRX_REGULAR', 'NXT_PRE', 'NXT_OVERLAP', 'NXT_POST', 'UNKNOWN', 'KRX_AFTER')),
    CONSTRAINT ck_research_kr_candles_1m_source
        CHECK (source IN ('KIWOOM', 'KIS', 'TOSS', 'UNKNOWN')),
    CONSTRAINT uq_research_kr_candles_1m_time_symbol_venue
        UNIQUE (time_utc, symbol, venue)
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
