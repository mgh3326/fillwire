-- +goose Up
ALTER TABLE backfill_manifest
    DROP CONSTRAINT IF EXISTS backfill_manifest_status_check;
ALTER TABLE backfill_manifest
    ADD CONSTRAINT backfill_manifest_status_check
    CHECK (status IN ('ok', 'empty', 'error', 'skipped'));

-- +goose Down
UPDATE backfill_manifest
SET status = 'error'
WHERE status = 'skipped';
ALTER TABLE backfill_manifest
    DROP CONSTRAINT IF EXISTS backfill_manifest_status_check;
ALTER TABLE backfill_manifest
    ADD CONSTRAINT backfill_manifest_status_check
    CHECK (status IN ('ok', 'empty', 'error'));
