-- CloudForge Database Performance Optimization: Composite indexes for deployment history & retry queries

CREATE INDEX IF NOT EXISTS idx_deployments_project_status_created
    ON deployments (project_id, status, created_at DESC);

CREATE INDEX IF NOT EXISTS idx_dag_nodes_run_status_retry
    ON dag_nodes (dag_run_id, status, next_retry_at);
