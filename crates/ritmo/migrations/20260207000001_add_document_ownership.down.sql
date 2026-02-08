-- Remove document-level ownership columns.

DROP INDEX IF EXISTS orchestrator.idx_orchestrator_documents_ownership;

ALTER TABLE orchestrator.documents
    DROP COLUMN IF EXISTS owner_id,
    DROP COLUMN IF EXISTS lease_until;
