-- +goose Up
CREATE TABLE fillwire_exec.dry_run_decisions (
    decision_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    plan_id uuid NOT NULL,
    version bigint NOT NULL,
    observed_at timestamptz NOT NULL,
    kind text NOT NULL CHECK (kind IN ('would_enter', 'wait')),
    reason text NOT NULL CHECK (reason IN (
        'entry_ready', 'entry_expired', 'entry_expiry_skew', 'krx_session_closed',
        'calendar_unavailable', 'unsupported_trigger', 'quote_read_failed', 'quote_unavailable',
        'no_book_time', 'quote_ahead', 'quote_stale', 'quote_other_session', 'best_ask_missing',
        'best_bid_missing', 'invalid_level', 'crossed_book', 'ask_above_limit',
        'bid_at_or_below_stop', 'claimed_version_not_judged'
    )),
    quote_at timestamptz,
    bid bigint,
    ask bigint,
    quantity bigint,
    price bigint,
    target_price bigint,
    stop_price bigint,
    CHECK ((quote_at IS NULL AND bid IS NULL AND ask IS NULL) OR
        (quote_at IS NOT NULL AND bid IS NOT NULL AND ask IS NOT NULL AND bid > 0 AND ask > bid)),
    CHECK ((kind = 'wait' AND quantity IS NULL AND price IS NULL) OR
        (kind = 'would_enter' AND quantity IS NOT NULL AND price IS NOT NULL AND quantity > 0 AND price > 0)),
    CHECK ((reason = 'claimed_version_not_judged' AND kind = 'wait'
            AND target_price IS NULL AND stop_price IS NULL AND quote_at IS NULL) OR
        (reason <> 'claimed_version_not_judged' AND target_price IS NOT NULL AND stop_price IS NOT NULL
            AND target_price > stop_price AND stop_price > 0)),
    FOREIGN KEY (plan_id, version) REFERENCES fillwire_exec.plans_seen (plan_id, version)
);
CREATE INDEX dry_run_decisions_plan_idx ON fillwire_exec.dry_run_decisions (plan_id, version, decision_id);
CREATE UNIQUE INDEX dry_run_decisions_claimed_once ON fillwire_exec.dry_run_decisions (plan_id, version)
    WHERE reason = 'claimed_version_not_judged';

CREATE TRIGGER dry_run_decisions_append_only BEFORE UPDATE OR DELETE OR TRUNCATE
    ON fillwire_exec.dry_run_decisions FOR EACH STATEMENT
    EXECUTE FUNCTION fillwire_exec.reject_journal_mutation();

ALTER TABLE fillwire_exec.dry_run_decisions ENABLE ALWAYS TRIGGER dry_run_decisions_append_only;

-- +goose Down
LOCK TABLE fillwire_exec.dry_run_decisions IN ACCESS EXCLUSIVE MODE;
-- +goose StatementBegin
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM fillwire_exec.dry_run_decisions) THEN
        RAISE EXCEPTION 'cannot downgrade populated dry-run journal' USING ERRCODE = '55000';
    END IF;
END;
$$;
-- +goose StatementEnd
DROP TABLE fillwire_exec.dry_run_decisions;
