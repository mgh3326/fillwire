-- +goose Up
CREATE TABLE crypto_minute_bars (
    venue             text        NOT NULL CHECK (venue IN ('BINANCE_SPOT', 'UPBIT')),
    market            text        NOT NULL CHECK (market <> ''),
    symbol            text        NOT NULL CHECK (symbol <> ''),
    time_utc          timestamptz NOT NULL CHECK (time_utc = date_trunc('minute', time_utc)),
    open              numeric     NOT NULL,
    high              numeric     NOT NULL,
    low               numeric     NOT NULL,
    close             numeric     NOT NULL,
    volume            numeric     NOT NULL,
    quote_volume      numeric     NOT NULL,
    trade_count       bigint      CHECK (trade_count >= 0),
    source            text        NOT NULL,
    fetched_at        timestamptz NOT NULL,
    first_received_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (venue, market, symbol, time_utc)
);
SELECT create_hypertable('crypto_minute_bars', 'time_utc',
    chunk_time_interval => INTERVAL '30 days');
