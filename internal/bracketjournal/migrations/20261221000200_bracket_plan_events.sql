-- +goose Up
CREATE TABLE fillwire_exec.plan_events (
    plan_id uuid NOT NULL,
    version bigint NOT NULL,
    kind text NOT NULL CHECK (kind IN ('stop_latched', 'stop_triggered_manual')),
    evidence jsonb NOT NULL CHECK (jsonb_typeof(evidence) = 'object'),
    observed_at timestamptz NOT NULL,
    PRIMARY KEY (plan_id, version, kind),
    FOREIGN KEY (plan_id, version) REFERENCES fillwire_exec.plans_seen (plan_id, version)
);

CREATE TRIGGER plan_events_append_only BEFORE UPDATE OR DELETE OR TRUNCATE
    ON fillwire_exec.plan_events FOR EACH STATEMENT
    EXECUTE FUNCTION fillwire_exec.reject_journal_mutation();

ALTER TABLE fillwire_exec.plan_events ENABLE ALWAYS TRIGGER plan_events_append_only;

-- +goose Down
LOCK TABLE fillwire_exec.plan_events IN ACCESS EXCLUSIVE MODE;

-- +goose StatementBegin
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM fillwire_exec.plan_events) THEN
        RAISE EXCEPTION 'cannot downgrade populated fillwire_exec plan events'
            USING ERRCODE = '55000';
    END IF;
END;
$$;
-- +goose StatementEnd

DROP TABLE fillwire_exec.plan_events;
