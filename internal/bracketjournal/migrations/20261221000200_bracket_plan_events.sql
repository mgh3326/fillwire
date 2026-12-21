-- +goose Up
CREATE TABLE fillwire_exec.plan_events (
    plan_id uuid NOT NULL,
    version bigint NOT NULL,
    kind text NOT NULL CHECK (kind IN (
        'stop_latched', 'stop_triggered_manual', 'entry_cancelled', 'entry_superseded', 'entry_expired')),
    evidence jsonb NOT NULL CHECK (jsonb_typeof(evidence) = 'object'),
    observed_at timestamptz NOT NULL,
    PRIMARY KEY (plan_id, version, kind),
    FOREIGN KEY (plan_id, version) REFERENCES fillwire_exec.plans_seen (plan_id, version)
);

CREATE TRIGGER plan_events_append_only BEFORE UPDATE OR DELETE OR TRUNCATE
    ON fillwire_exec.plan_events FOR EACH STATEMENT
    EXECUTE FUNCTION fillwire_exec.reject_journal_mutation();

ALTER TABLE fillwire_exec.plan_events ENABLE ALWAYS TRIGGER plan_events_append_only;

-- One journal serves one broker account. The digest is not a secret store:
-- it only lets a restart detect that the configured account changed.
CREATE TABLE fillwire_exec.journal_account (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    account_sha256 text NOT NULL CHECK (account_sha256 ~ '^[0-9a-f]{64}$'),
    bound_at timestamptz NOT NULL DEFAULT clock_timestamp()
);

CREATE TRIGGER journal_account_append_only BEFORE UPDATE OR DELETE OR TRUNCATE
    ON fillwire_exec.journal_account FOR EACH STATEMENT
    EXECUTE FUNCTION fillwire_exec.reject_journal_mutation();

ALTER TABLE fillwire_exec.journal_account ENABLE ALWAYS TRIGGER journal_account_append_only;

-- The order projection moves to its own view unchanged. The report keeps its
-- name, columns and grants, and adds how a plan without an order ended.
-- +goose StatementBegin
DO $$
BEGIN
    EXECUTE 'CREATE VIEW fillwire_exec.plan_order_report AS '
        || pg_get_viewdef('fillwire_exec.plan_execution_report'::regclass);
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
LEFT JOIN LATERAL (
    SELECT p.kind, p.observed_at
    FROM fillwire_exec.plan_events p
    WHERE p.plan_id = r.plan_id AND p.version = r.version AND p.kind LIKE 'entry\_%'
    ORDER BY p.observed_at, p.kind LIMIT 1
) e ON true;

-- +goose Down
LOCK TABLE fillwire_exec.plan_events, fillwire_exec.journal_account IN ACCESS EXCLUSIVE MODE;

-- +goose StatementBegin
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM fillwire_exec.plan_events)
        OR EXISTS (SELECT 1 FROM fillwire_exec.journal_account) THEN
        RAISE EXCEPTION 'cannot downgrade populated fillwire_exec plan events'
            USING ERRCODE = '55000';
    END IF;
    EXECUTE 'CREATE OR REPLACE VIEW fillwire_exec.plan_execution_report AS '
        || pg_get_viewdef('fillwire_exec.plan_order_report'::regclass);
END;
$$;
-- +goose StatementEnd

DROP VIEW fillwire_exec.plan_order_report;
DROP TABLE fillwire_exec.journal_account;
DROP TABLE fillwire_exec.plan_events;
