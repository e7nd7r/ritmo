-- Add document-level ownership columns for distributed work distribution.
-- These columns support the generic claim/renew/release pattern on StorageBackend.

ALTER TABLE orchestrator.documents
    ADD COLUMN owner_id VARCHAR(255),
    ADD COLUMN lease_until TIMESTAMPTZ;

-- Index for efficient claim queries: find unowned or expired-lease documents
CREATE INDEX idx_orchestrator_documents_ownership
    ON orchestrator.documents(collection, owner_id, lease_until);

COMMENT ON COLUMN orchestrator.documents.owner_id IS
    'Owner identifier for document-level leasing. NULL means unowned.';

COMMENT ON COLUMN orchestrator.documents.lease_until IS
    'Lease expiry time. If past, the document can be reclaimed by another owner.';
