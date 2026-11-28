SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '60s';

CREATE TABLE hubuum_control.history_archive_reconciled_handoffs (
    publication_id UUID PRIMARY KEY,
    record JSONB NOT NULL CHECK (jsonb_typeof(record) = 'object'
        AND octet_length(record::text) <= 524288
        AND record #>> '{manifest,execution,parent}' IS NOT NULL
        AND (record #>> '{manifest,execution,parent}')::uuid = publication_id),
    catalog_digest BYTEA NOT NULL CHECK (octet_length(catalog_digest) = 32)
);
REVOKE ALL ON hubuum_control.history_archive_reconciled_handoffs FROM PUBLIC;
