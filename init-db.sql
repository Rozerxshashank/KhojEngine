CREATE EXTENSION IF NOT EXISTS vector;

CREATE TABLE IF NOT EXISTS api_keys (
    key_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    api_key_hash VARCHAR NOT NULL UNIQUE,
    rate_limit INT DEFAULT 1000,
    is_active BOOLEAN DEFAULT TRUE,
    created_at TIMESTAMP WITH TIME ZONE DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS ingestion_jobs (
    job_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    source VARCHAR NOT NULL,
    status VARCHAR NOT NULL,
    total_docs INT DEFAULT 0,
    processed_docs INT DEFAULT 0,
    failed_docs INT DEFAULT 0,
    started_at TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
    completed_at TIMESTAMP WITH TIME ZONE
);

CREATE TABLE IF NOT EXISTS documents (
    doc_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    external_id VARCHAR NOT NULL,
    source VARCHAR NOT NULL,
    title TEXT NOT NULL,
    body TEXT,
    tags TEXT[],
    metadata JSONB,
    content_hash VARCHAR NOT NULL,
    embedding VECTOR(384),
    created_at TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
    updated_at TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
    UNIQUE(external_id, source)
);

CREATE INDEX IF NOT EXISTS documents_embedding_idx ON documents USING hnsw (embedding vector_cosine_ops) WITH (m = 16, ef_construction = 64);

-- Seed API Key
-- Plaintext: khoj_test_key_123
INSERT INTO api_keys (api_key_hash, rate_limit)
VALUES ('457fab9724362421b87c479afe7eb9d7100386392930c5977a13f5cae7fc927d', 100)
ON CONFLICT (api_key_hash) DO NOTHING;
