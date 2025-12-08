-- Create orchestrator schema for storage backend
-- This schema stores documents in a generic key-value format with JSONB data.

CREATE SCHEMA IF NOT EXISTS orchestrator;

-- Generic document store for orchestrator persistence
CREATE TABLE orchestrator.documents (
    -- Collection name (e.g., "dag_executions", "task_states")
    collection VARCHAR(100) NOT NULL,
    -- Unique key within the collection
    key VARCHAR(255) NOT NULL,
    -- Document data as JSONB for flexible querying
    data JSONB NOT NULL,
    -- Timestamps for auditing
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    -- Composite primary key
    PRIMARY KEY (collection, key)
);

-- Index for efficient collection queries
CREATE INDEX idx_orchestrator_documents_collection
    ON orchestrator.documents(collection);

-- GIN index for efficient JSONB queries
CREATE INDEX idx_orchestrator_documents_data
    ON orchestrator.documents USING GIN (data);

-- Add comment for documentation
COMMENT ON TABLE orchestrator.documents IS
    'Generic document storage for orchestrator components. Each row is a key-value pair within a collection, with JSONB data for flexible schema.';

COMMENT ON COLUMN orchestrator.documents.collection IS
    'Logical grouping of documents (e.g., dag_executions, task_states)';

COMMENT ON COLUMN orchestrator.documents.key IS
    'Unique identifier within the collection';

COMMENT ON COLUMN orchestrator.documents.data IS
    'Document content as JSONB. Structure varies by collection.';
