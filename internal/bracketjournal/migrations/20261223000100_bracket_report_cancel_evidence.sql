-- +goose Up
ALTER TABLE fillwire_exec.outcomes
    ADD CONSTRAINT outcomes_filled_qty_positive
    CHECK (filled_qty IS NULL OR filled_qty > 0);

CREATE OR REPLACE VIEW fillwire_exec.plan_order_report AS
WITH cancel_confirmations AS NOT MATERIALIZED (
    SELECT c.cancel_target_claim_id AS target_claim_id, o.*
    FROM fillwire_exec.claims c
    JOIN fillwire_exec.outcomes o USING (claim_id)
    LEFT JOIN LATERAL (
        SELECT own.broker_order_id
        FROM fillwire_exec.outcomes own
        WHERE own.claim_id = c.cancel_target_claim_id
          AND own.broker_order_id IS NOT NULL
        ORDER BY own.observed_at DESC, own.observation_id DESC
        LIMIT 1
    ) own ON true
    WHERE c.leg = 'cancel'
      AND o.outcome = 'cancelled'
      AND o.broker_order_id IS NOT NULL
      AND o.evidence <> '{}'::jsonb
      AND (own.broker_order_id IS NULL
           OR ltrim(btrim(o.broker_order_id), '0') = ltrim(btrim(own.broker_order_id), '0'))
), claim_reports AS (
    SELECT c.*,
           CASE
               WHEN last.outcome IS DISTINCT FROM 'filled'
                   AND last.outcome IS DISTINCT FROM 'expired'
                   AND EXISTS (
                       SELECT 1 FROM cancel_confirmations x WHERE x.target_claim_id = c.claim_id
                   ) THEN 'cancelled'
               ELSE last.outcome
           END AS outcome,
           last.observed_at, last.evidence->>'reason' AS reason,
           coalesce(broker.broker_order_id, confirmation.broker_order_id) AS broker_order_id,
           fill.filled_qty, fill.avg_price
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
        SELECT x.broker_order_id
        FROM cancel_confirmations x
        WHERE x.target_claim_id = c.claim_id
        ORDER BY x.observed_at DESC, x.observation_id DESC LIMIT 1
    ) confirmation ON true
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
CREATE OR REPLACE VIEW fillwire_exec.plan_order_report AS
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

ALTER TABLE fillwire_exec.outcomes
    DROP CONSTRAINT outcomes_filled_qty_positive;
