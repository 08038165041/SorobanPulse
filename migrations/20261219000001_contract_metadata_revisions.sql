-- Track contract metadata revisions with optimistic concurrency (#1781)
-- and network-scoped contract identity (#1782).

ALTER TABLE contract_metadata
    ADD COLUMN IF NOT EXISTS revision BIGINT NOT NULL DEFAULT 1,
    ADD COLUMN IF NOT EXISTS network  TEXT   NOT NULL DEFAULT 'mainnet';

CREATE TABLE IF NOT EXISTS contract_metadata_revisions (
    id          BIGSERIAL PRIMARY KEY,
    contract_id TEXT        NOT NULL,
    network     TEXT        NOT NULL DEFAULT 'mainnet',
    revision    BIGINT      NOT NULL,
    name        TEXT        NOT NULL,
    description TEXT,
    project_url TEXT,
    source_repo TEXT,
    tags        TEXT[]      NOT NULL DEFAULT '{}',
    verified    BOOLEAN     NOT NULL DEFAULT FALSE,
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (contract_id, network, revision)
);

CREATE INDEX IF NOT EXISTS idx_contract_metadata_revisions_lookup
    ON contract_metadata_revisions (contract_id, network, revision DESC);
