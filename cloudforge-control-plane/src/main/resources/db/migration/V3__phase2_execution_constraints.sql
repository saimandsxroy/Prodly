-- CloudForge Phase 2 Schema Extensions: Unified FSM statuses & node diagnostics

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

    FOR constraint_row IN
        SELECT conname
        FROM pg_constraint
        WHERE conrelid = 'dag_nodes'::regclass
          AND contype = 'c'
          AND pg_get_constraintdef(oid) LIKE '%status%'
    LOOP
        EXECUTE format('ALTER TABLE dag_nodes DROP CONSTRAINT %I', constraint_row.conname);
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

ALTER TABLE dag_nodes
    ADD CONSTRAINT chk_dag_nodes_status CHECK (
        status IN (
            'PENDING',
            'READY',
            'QUEUED',
            'RUNNING',
            'RETRYING',
            'SUCCEEDED',
            'FAILED',
            'CANCELLED',
            'SKIPPED'
        )
    );

ALTER TABLE dag_nodes
    ADD COLUMN IF NOT EXISTS estimated_duration_ms BIGINT NOT NULL DEFAULT 1000 CHECK (estimated_duration_ms >= 0),
    ADD COLUMN IF NOT EXISTS last_error TEXT,
    ADD COLUMN IF NOT EXISTS outputs JSONB NOT NULL DEFAULT '{}'::jsonb;
