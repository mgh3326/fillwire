-- +goose Up
CREATE SCHEMA fillwire_scheduler;

CREATE TABLE fillwire_scheduler.checkpoints (
    source text PRIMARY KEY,
    cursor jsonb NOT NULL DEFAULT '{}'::jsonb
        CHECK (jsonb_typeof(cursor) = 'object'),
    last_attempt_at timestamptz,
    last_success_at timestamptz,
    last_error text NOT NULL DEFAULT '',
    consecutive_failures integer NOT NULL DEFAULT 0 CHECK (consecutive_failures >= 0),
    updated_at timestamptz NOT NULL DEFAULT clock_timestamp()
);

-- +goose Down
DROP SCHEMA IF EXISTS fillwire_scheduler CASCADE;
