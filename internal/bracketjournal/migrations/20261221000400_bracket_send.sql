-- +goose Up
CREATE TABLE fillwire_exec.journal_account (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    account_sha256 text NOT NULL CHECK (account_sha256 ~ '^[0-9a-f]{64}$')
);

CREATE TABLE fillwire_exec.stop_events (
    plan_id uuid NOT NULL,
    version bigint NOT NULL,
    kind text NOT NULL CHECK (kind IN ('stop_latched', 'stop_manual')),
    quote_at timestamptz NOT NULL,
    bid bigint NOT NULL CHECK (bid > 0),
    stop_price bigint NOT NULL CHECK (stop_price >= bid),
    position bigint NOT NULL CHECK (position > 0),
    observed_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (plan_id, version, kind),
    FOREIGN KEY (plan_id, version) REFERENCES fillwire_exec.plans_seen (plan_id, version)
);

CREATE TRIGGER journal_account_append_only BEFORE UPDATE OR DELETE OR TRUNCATE
    ON fillwire_exec.journal_account FOR EACH STATEMENT
    EXECUTE FUNCTION fillwire_exec.reject_journal_mutation();
CREATE TRIGGER stop_events_append_only BEFORE UPDATE OR DELETE OR TRUNCATE
    ON fillwire_exec.stop_events FOR EACH STATEMENT
    EXECUTE FUNCTION fillwire_exec.reject_journal_mutation();

ALTER TABLE fillwire_exec.journal_account ENABLE ALWAYS TRIGGER journal_account_append_only;
ALTER TABLE fillwire_exec.stop_events ENABLE ALWAYS TRIGGER stop_events_append_only;

CREATE OR REPLACE VIEW fillwire_exec.plan_execution_report AS
SELECT r.plan_id, r.version, r.sha256,
       CASE
           WHEN s.kind = 'stop_latched' AND r.filled_qty > 0 AND r.state IN
                ('entry_filled', 'entry_working', 'partial', 'exits_armed', 'expired', 'cancelled')
               THEN 'stop_triggered'
           WHEN r.state <> 'armed' OR e.kind IS NULL THEN r.state
           WHEN e.kind = 'entry_expired' THEN 'expired'
           ELSE 'cancelled'
       END AS state,
       r.filled_qty, r.avg_price, r.exit_orders,
       greatest(r.last_event_at, e.observed_at, s.observed_at) AS last_event_at,
       CASE WHEN s.observed_at >= r.last_event_at OR (s.kind IS NOT NULL AND r.reason IS NULL) THEN s.kind
            ELSE coalesce(r.reason, e.kind) END AS reason
FROM fillwire_exec.plan_order_report r
LEFT JOIN fillwire_exec.plan_events e ON e.plan_id = r.plan_id AND e.version = r.version
LEFT JOIN LATERAL (
    SELECT kind, observed_at FROM fillwire_exec.stop_events s
    WHERE s.plan_id = r.plan_id AND s.version = r.version
    ORDER BY observed_at DESC, kind LIMIT 1
) s ON true;

-- +goose Down
LOCK TABLE fillwire_exec.journal_account, fillwire_exec.stop_events IN ACCESS EXCLUSIVE MODE;

-- +goose StatementBegin
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM fillwire_exec.journal_account)
        OR EXISTS (SELECT 1 FROM fillwire_exec.stop_events) THEN
        RAISE EXCEPTION 'cannot downgrade a populated bracket send journal' USING ERRCODE = '55000';
    END IF;
END;
$$;
-- +goose StatementEnd

CREATE OR REPLACE VIEW fillwire_exec.plan_execution_report AS
SELECT r.plan_id, r.version, r.sha256,
       CASE
           WHEN r.state <> 'armed' OR e.kind IS NULL THEN r.state
           WHEN e.kind = 'entry_expired' THEN 'expired'
           ELSE 'cancelled'
       END AS state,
       r.filled_qty, r.avg_price, r.exit_orders,
       greatest(r.last_event_at, e.observed_at) AS last_event_at,
       coalesce(r.reason, e.kind) AS reason
FROM fillwire_exec.plan_order_report r
LEFT JOIN fillwire_exec.plan_events e ON e.plan_id = r.plan_id AND e.version = r.version;

DROP TABLE fillwire_exec.stop_events;
DROP TABLE fillwire_exec.journal_account;
