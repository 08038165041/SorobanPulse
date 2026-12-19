DROP INDEX IF EXISTS idx_contract_metadata_revisions_lookup;
DROP TABLE IF EXISTS contract_metadata_revisions;

ALTER TABLE contract_metadata
    DROP COLUMN IF EXISTS network,
    DROP COLUMN IF EXISTS revision;
