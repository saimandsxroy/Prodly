-- CloudForge Phase 1 Foundation Schema
-- PostgreSQL 16 + pgvector + pgcrypto

CREATE EXTENSION IF NOT EXISTS vector;
CREATE EXTENSION IF NOT EXISTS pgcrypto;

CREATE TABLE projects (
    id                  UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    name                VARCHAR(128) NOT NULL UNIQUE,
    repo_url            TEXT NOT NULL,
    default_branch      VARCHAR(128) NOT NULL DEFAULT 'main',
    is_sandbox_template BOOLEAN NOT NULL DEFAULT FALSE,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE deployments (
    id                              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    project_id                      UUID NOT NULL REFERENCES projects(id) ON DELETE CASCADE,
    commit_sha                      VARCHAR(64) NOT NULL,
    branch                          VARCHAR(128) NOT NULL,
    status                          VARCHAR(32) NOT NULL CHECK (
        status IN (
            'QUEUED',
            'BUILDING',
            'DEPLOYING',
            'PROBING',
            'LIVE',
            'FAILED',
            'ROLLING_BACK',
            'ROLLED_BACK',
            'CANCELLED'
        )
    ),
    active_url                      TEXT,
    rollback_target_deployment_id   UUID REFERENCES deployments(id) ON DELETE SET NULL,
    created_at                      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    finished_at                     TIMESTAMPTZ
);

CREATE INDEX idx_deployments_project_created
    ON deployments (project_id, created_at DESC);

CREATE INDEX idx_deployments_status
    ON deployments (status);

CREATE TABLE dag_runs (
    id                  UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    deployment_id       UUID NOT NULL REFERENCES deployments(id) ON DELETE CASCADE,
    status              VARCHAR(32) NOT NULL CHECK (
        status IN ('PENDING', 'RUNNING', 'SUCCEEDED', 'FAILED', 'CANCELLED')
    ),
    critical_path_ms    BIGINT NOT NULL DEFAULT 0 CHECK (critical_path_ms >= 0),
    started_at          TIMESTAMPTZ,
    finished_at         TIMESTAMPTZ
);

CREATE INDEX idx_dag_runs_deployment
    ON dag_runs (deployment_id);

CREATE INDEX idx_dag_runs_status
    ON dag_runs (status);

CREATE TABLE dag_nodes (
    id                  UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    dag_run_id          UUID NOT NULL REFERENCES dag_runs(id) ON DELETE CASCADE,
    node_key            VARCHAR(128) NOT NULL,
    step_type           VARCHAR(32) NOT NULL CHECK (
        step_type IN ('BUILD', 'DEPLOY', 'PROBE', 'ROLLBACK')
    ),
    status              VARCHAR(32) NOT NULL CHECK (
        status IN ('PENDING', 'READY', 'RUNNING', 'SUCCEEDED', 'FAILED', 'CANCELLED', 'SKIPPED')
    ),
    depends_on          JSONB NOT NULL DEFAULT '[]'::jsonb,
    assigned_worker_id  VARCHAR(128),
    fencing_token       BIGINT NOT NULL DEFAULT 0 CHECK (fencing_token >= 0),
    attempt             INT NOT NULL DEFAULT 0 CHECK (attempt >= 0),
    max_attempts        INT NOT NULL DEFAULT 3 CHECK (max_attempts >= 1),
    next_retry_at       TIMESTAMPTZ,
    version             BIGINT NOT NULL DEFAULT 0 CHECK (version >= 0),
    started_at          TIMESTAMPTZ,
    finished_at         TIMESTAMPTZ,
    CONSTRAINT uq_dag_nodes_run_key UNIQUE (dag_run_id, node_key)
);

CREATE INDEX idx_dag_nodes_run_status
    ON dag_nodes (dag_run_id, status);

CREATE INDEX idx_dag_nodes_retry_queue
    ON dag_nodes (status, next_retry_at)
    WHERE next_retry_at IS NOT NULL;

CREATE INDEX idx_dag_nodes_worker_fencing
    ON dag_nodes (assigned_worker_id, fencing_token);

CREATE TABLE deployment_configs (
    id                  UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    project_id          UUID NOT NULL REFERENCES projects(id) ON DELETE CASCADE,
    deployment_id       UUID REFERENCES deployments(id) ON DELETE CASCADE,
    env_vars_encrypted  TEXT NOT NULL DEFAULT '',
    port                INT NOT NULL DEFAULT 8080 CHECK (port BETWEEN 1 AND 65535),
    health_check_path   VARCHAR(255) NOT NULL DEFAULT '/health',
    created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_deployment_configs_project
    ON deployment_configs (project_id, created_at DESC);

CREATE INDEX idx_deployment_configs_deployment
    ON deployment_configs (deployment_id);

CREATE TABLE incident_reports (
    id                  UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    deployment_id       UUID NOT NULL REFERENCES deployments(id) ON DELETE CASCADE,
    failed_node_id      UUID REFERENCES dag_nodes(id) ON DELETE SET NULL,
    root_cause          TEXT NOT NULL,
    suggested_fix       JSONB NOT NULL DEFAULT '{}'::jsonb,
    confidence          DOUBLE PRECISION NOT NULL CHECK (confidence >= 0.0 AND confidence <= 1.0),
    approved_by_user    BOOLEAN NOT NULL DEFAULT FALSE,
    search_vector       TSVECTOR,
    embedding           vector(768),
    created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_incident_reports_deployment
    ON incident_reports (deployment_id, created_at DESC);

CREATE INDEX idx_incident_reports_search_vector
    ON incident_reports USING GIN (search_vector);

CREATE INDEX idx_incident_reports_embedding_hnsw
    ON incident_reports USING hnsw (embedding vector_cosine_ops);

CREATE OR REPLACE FUNCTION incident_reports_sync_search_vector()
RETURNS TRIGGER AS $$
BEGIN
    NEW.search_vector := to_tsvector('english', COALESCE(NEW.root_cause, ''));
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER trg_incident_reports_search_vector
    BEFORE INSERT OR UPDATE OF root_cause ON incident_reports
    FOR EACH ROW
    EXECUTE FUNCTION incident_reports_sync_search_vector();
