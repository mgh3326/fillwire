-- +goose Up
-- A plan missing from the approved list was cancelled or had expired. Only its
-- deadline tells which. Rows written before this column have none.
ALTER TABLE fillwire_exec.plans_seen ADD COLUMN valid_until timestamptz;

CREATE TABLE fillwire_exec.plan_events (
    plan_id uuid NOT NULL,
    version bigint NOT NULL,
    kind text NOT NULL CHECK (kind IN ('entry_cancelled', 'entry_superseded', 'entry_expired')),
    observed_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (plan_id, version),
    FOREIGN KEY (plan_id, version) REFERENCES fillwire_exec.plans_seen (plan_id, version)
);

CREATE TRIGGER plan_events_append_only BEFORE UPDATE OR DELETE OR TRUNCATE
    ON fillwire_exec.plan_events FOR EACH STATEMENT
    EXECUTE FUNCTION fillwire_exec.reject_journal_mutation();

ALTER TABLE fillwire_exec.plan_events ENABLE ALWAYS TRIGGER plan_events_append_only;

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
LEFT JOIN fillwire_exec.plan_events e ON e.plan_id = r.plan_id AND e.version = r.version;

-- +goose Down
LOCK TABLE fillwire_exec.plans_seen, fillwire_exec.plan_events IN ACCESS EXCLUSIVE MODE;

-- +goose StatementBegin
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM fillwire_exec.plan_events)
        OR EXISTS (SELECT 1 FROM fillwire_exec.plans_seen WHERE valid_until IS NOT NULL) THEN
        RAISE EXCEPTION 'cannot downgrade populated fillwire_exec plan events'
            USING ERRCODE = '55000';
    END IF;
    EXECUTE 'CREATE OR REPLACE VIEW fillwire_exec.plan_execution_report AS '
        || pg_get_viewdef('fillwire_exec.plan_order_report'::regclass);
END;
$$;
-- +goose StatementEnd

DROP VIEW fillwire_exec.plan_order_report;
DROP TABLE fillwire_exec.plan_events;
ALTER TABLE fillwire_exec.plans_seen DROP COLUMN valid_until;
