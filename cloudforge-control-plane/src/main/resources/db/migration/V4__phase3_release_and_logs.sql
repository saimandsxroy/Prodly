-- CloudForge Phase 3 Schema: Release metadata, Rollback tracking, deployment_logs, and sandbox repo URLs

ALTER TABLE deployments
    ADD COLUMN IF NOT EXISTS image_tag VARCHAR(512),
    ADD COLUMN IF NOT EXISTS previous_image_tag VARCHAR(512);

DO $$
DECLARE
    constraint_row RECORD;
BEGIN
    FOR constraint_row IN
        SELECT conname
        FROM pg_constraint
        WHERE conrelid = 'deployments'::regclass
          AND contype = 'c'
          AND pg_get_constraintdef(oid) LIKE '%status%'
    LOOP
        EXECUTE format('ALTER TABLE deployments DROP CONSTRAINT %I', constraint_row.conname);
    END LOOP;
END $$;

ALTER TABLE deployments
    ADD CONSTRAINT chk_deployments_status CHECK (
        status IN (
            'PENDING',
            'QUEUED',
            'BUILDING',
            'DEPLOYING',
            'PROBING',
            'RUNNING',
            'RETRYING',
            'LIVE',
            'SUCCEEDED',
            'FAILED',
            'ROLLING_BACK',
            'ROLLED_BACK',
            'CANCELLED'
        )
    );

CREATE TABLE IF NOT EXISTS deployment_logs (
    id              BIGSERIAL PRIMARY KEY,
    deployment_id   UUID NOT NULL REFERENCES deployments(id) ON DELETE CASCADE,
    node_id         UUID REFERENCES dag_nodes(id) ON DELETE SET NULL,
    step_type       VARCHAR(64) NOT NULL,
    level           VARCHAR(16) NOT NULL,
    message         TEXT NOT NULL,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_deployment_logs_deployment_id_id
    ON deployment_logs (deployment_id, id);

UPDATE projects
SET repo_url = 'sandbox://spring-demo-healthy',
    updated_at = NOW()
WHERE name = 'spring-demo-healthy';

UPDATE projects
SET repo_url = 'sandbox://spring-demo-broken-db',
    updated_at = NOW()
WHERE name = 'spring-demo-broken-db';

UPDATE deployment_configs
SET env_vars_encrypted = 'APP_VERSION=v1',
    port = 8080,
    health_check_path = '/health'
WHERE id = '22222222-2222-4222-8222-222222222201';

UPDATE deployment_configs
SET env_vars_encrypted = E'DB_HOST=localhost\nDB_PORT=5432',
    port = 8080,
    health_check_path = '/health'
WHERE id = '22222222-2222-4222-8222-222222222202';
