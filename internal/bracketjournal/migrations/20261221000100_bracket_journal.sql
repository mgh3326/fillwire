-- +goose Up
CREATE SCHEMA fillwire_exec;

CREATE TABLE fillwire_exec.plans_seen (
    plan_id uuid NOT NULL,
    version bigint NOT NULL CHECK (version BETWEEN 1 AND 9007199254740991),
    sha256 text NOT NULL CHECK (sha256 ~ '^[0-9a-f]{64}$'),
    first_seen_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (plan_id, version)
);

CREATE TABLE fillwire_exec.claims (
    claim_id uuid PRIMARY KEY,
    plan_id uuid NOT NULL,
    version bigint NOT NULL,
    leg text NOT NULL CHECK (leg IN ('entry', 'target', 'stop', 'cancel')),
    seq bigint NOT NULL CHECK (seq >= 0),
    client_order_id text NOT NULL UNIQUE CHECK (client_order_id ~ '^[0-9a-f]{64}$'),
    payload jsonb NOT NULL CHECK (jsonb_typeof(payload) = 'object'),
    claimed_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    cancel_target_claim_id uuid,
    CHECK ((leg = 'cancel') = (cancel_target_claim_id IS NOT NULL)),
    CHECK (cancel_target_claim_id <> claim_id),
    UNIQUE (claim_id, plan_id, version),
    FOREIGN KEY (cancel_target_claim_id, plan_id, version)
        REFERENCES fillwire_exec.claims (claim_id, plan_id, version),
    CONSTRAINT claims_plan_version_leg_seq_key UNIQUE (plan_id, version, leg, seq),
    FOREIGN KEY (plan_id, version) REFERENCES fillwire_exec.plans_seen (plan_id, version)
);

CREATE INDEX claims_cancel_target_idx ON fillwire_exec.claims (cancel_target_claim_id)
    WHERE cancel_target_claim_id IS NOT NULL;

CREATE TABLE fillwire_exec.outcomes (
    observation_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    claim_id uuid NOT NULL REFERENCES fillwire_exec.claims (claim_id),
    outcome text NOT NULL CHECK (outcome IN
        ('accepted', 'rejected', 'uncertain', 'filled', 'partial', 'cancelled', 'expired')),
    broker_order_id text CHECK (broker_order_id <> ''),
    filled_qty numeric CHECK (filled_qty >= 0 AND filled_qty < 'Infinity'::numeric),
    avg_price numeric CHECK (avg_price > 0 AND avg_price < 'Infinity'::numeric),
    evidence jsonb NOT NULL CHECK (jsonb_typeof(evidence) = 'object'),
    observed_at timestamptz NOT NULL,
    CHECK ((filled_qty IS NULL) = (avg_price IS NULL)),
    CHECK (outcome NOT IN ('filled', 'partial') OR (filled_qty IS NOT NULL AND filled_qty > 0)),
    CHECK (filled_qty IS NULL OR filled_qty = 0 OR
        (broker_order_id IS NOT NULL AND evidence <> '{}'::jsonb))
);

CREATE INDEX outcomes_claim_observation_idx
    ON fillwire_exec.outcomes (claim_id, observed_at DESC, observation_id DESC);

-- +goose StatementBegin
CREATE FUNCTION fillwire_exec.reject_journal_mutation() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'fillwire_exec journal is append-only' USING ERRCODE = '55000';
END;
$$;
-- +goose StatementEnd

CREATE TRIGGER plans_seen_append_only BEFORE UPDATE OR DELETE OR TRUNCATE
    ON fillwire_exec.plans_seen FOR EACH STATEMENT
    EXECUTE FUNCTION fillwire_exec.reject_journal_mutation();
CREATE TRIGGER claims_append_only BEFORE UPDATE OR DELETE OR TRUNCATE
    ON fillwire_exec.claims FOR EACH STATEMENT
    EXECUTE FUNCTION fillwire_exec.reject_journal_mutation();
CREATE TRIGGER outcomes_append_only BEFORE UPDATE OR DELETE OR TRUNCATE
    ON fillwire_exec.outcomes FOR EACH STATEMENT
    EXECUTE FUNCTION fillwire_exec.reject_journal_mutation();

ALTER TABLE fillwire_exec.plans_seen ENABLE ALWAYS TRIGGER plans_seen_append_only;
ALTER TABLE fillwire_exec.claims ENABLE ALWAYS TRIGGER claims_append_only;
ALTER TABLE fillwire_exec.outcomes ENABLE ALWAYS TRIGGER outcomes_append_only;

CREATE VIEW fillwire_exec.plan_execution_report AS
WITH cancel_confirmations AS NOT MATERIALIZED (
    SELECT c.cancel_target_claim_id AS target_claim_id, o.*
    FROM fillwire_exec.claims c
    JOIN fillwire_exec.outcomes o USING (claim_id)
    WHERE c.leg = 'cancel' AND o.outcome = 'cancelled'
), claim_reports AS (
    SELECT c.*,
           CASE
               WHEN last.outcome IS DISTINCT FROM 'filled' AND EXISTS (
                   SELECT 1 FROM cancel_confirmations x WHERE x.target_claim_id = c.claim_id
               ) THEN 'cancelled'
               ELSE last.outcome
           END AS outcome,
           last.observed_at, last.evidence->>'reason' AS reason,
           broker.broker_order_id, fill.filled_qty, fill.avg_price
    FROM fillwire_exec.claims c
    LEFT JOIN LATERAL (
        SELECT o.outcome, o.observed_at, o.evidence
        FROM fillwire_exec.outcomes o
        WHERE o.claim_id = c.claim_id
        ORDER BY o.observed_at DESC, o.observation_id DESC LIMIT 1
    ) last ON true
    LEFT JOIN LATERAL (
        SELECT o.broker_order_id
        FROM fillwire_exec.outcomes o
        WHERE o.claim_id = c.claim_id AND o.broker_order_id IS NOT NULL
        ORDER BY o.observed_at DESC, o.observation_id DESC LIMIT 1
    ) broker ON true
    LEFT JOIN LATERAL (
        SELECT snapshot.filled_qty, snapshot.avg_price
        FROM (
            SELECT o.filled_qty, o.avg_price, o.observed_at, o.observation_id
            FROM fillwire_exec.outcomes o WHERE o.claim_id = c.claim_id
            UNION ALL
            SELECT x.filled_qty, x.avg_price, x.observed_at, x.observation_id
            FROM cancel_confirmations x WHERE x.target_claim_id = c.claim_id
        ) snapshot
        WHERE snapshot.filled_qty IS NOT NULL AND snapshot.avg_price IS NOT NULL
        ORDER BY snapshot.observed_at DESC, snapshot.observation_id DESC LIMIT 1
    ) fill ON true
), plan_reports AS (
    SELECT plan_id, version,
           CASE
               WHEN bool_or(outcome IS NULL OR outcome = 'uncertain') THEN 'uncertain'
               WHEN bool_or(leg = 'stop' AND outcome = 'filled') THEN 'stop_filled'
               WHEN bool_or(leg = 'target' AND outcome = 'filled') THEN 'target_filled'
               WHEN bool_or(leg = 'stop' AND outcome = 'accepted') THEN 'stop_triggered'
               WHEN bool_or(outcome = 'partial') THEN 'partial'
               WHEN bool_or(leg = 'target' AND outcome = 'accepted') THEN 'exits_armed'
               WHEN bool_or(leg = 'entry' AND outcome = 'filled') THEN 'entry_filled'
               WHEN bool_or(leg = 'entry' AND outcome = 'accepted') THEN 'entry_working'
               WHEN bool_or(outcome = 'expired') THEN 'expired'
               WHEN bool_or(outcome IN ('cancelled', 'rejected')) THEN 'cancelled'
               ELSE 'uncertain'
           END AS state,
           sum(filled_qty) FILTER (WHERE leg = 'entry') AS filled_qty,
           sum(filled_qty * avg_price) FILTER (WHERE leg = 'entry') AS entry_notional,
           coalesce(jsonb_agg(jsonb_build_object(
               'leg', leg, 'seq', seq, 'client_order_id', client_order_id,
               'broker_order_id', broker_order_id, 'outcome', outcome,
               'filled_qty', filled_qty::text, 'avg_price', avg_price::text
           ) ORDER BY leg, seq) FILTER (WHERE leg IN ('target', 'stop')), '[]'::jsonb) AS exit_orders,
           max(greatest(claimed_at, observed_at)) AS last_event_at,
           (array_agg(reason ORDER BY greatest(claimed_at, observed_at) DESC, claim_id DESC))[1] AS reason
    FROM claim_reports
    GROUP BY plan_id, version
)
SELECT p.plan_id, p.version, p.sha256, coalesce(r.state, 'armed') AS state,
       coalesce(r.filled_qty, 0::numeric) AS filled_qty,
       r.entry_notional / nullif(r.filled_qty, 0) AS avg_price,
       coalesce(r.exit_orders, '[]'::jsonb) AS exit_orders,
       greatest(p.first_seen_at, r.last_event_at) AS last_event_at, r.reason
FROM fillwire_exec.plans_seen p
LEFT JOIN plan_reports r USING (plan_id, version);

-- +goose Down
LOCK TABLE fillwire_exec.plans_seen, fillwire_exec.claims, fillwire_exec.outcomes
    IN ACCESS EXCLUSIVE MODE;

-- +goose StatementBegin
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM fillwire_exec.plans_seen)
        OR EXISTS (SELECT 1 FROM fillwire_exec.claims)
        OR EXISTS (SELECT 1 FROM fillwire_exec.outcomes) THEN
        RAISE EXCEPTION 'cannot downgrade a populated fillwire_exec journal'
            USING ERRCODE = '55000';
    END IF;
END;
$$;
-- +goose StatementEnd

DROP VIEW fillwire_exec.plan_execution_report;
DROP TABLE fillwire_exec.outcomes;
DROP TABLE fillwire_exec.claims;
DROP TABLE fillwire_exec.plans_seen;
DROP FUNCTION fillwire_exec.reject_journal_mutation();
DROP SCHEMA fillwire_exec;
