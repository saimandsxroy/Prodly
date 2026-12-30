package com.cloudforge.controlplane.domain;

/**
 * Canonical deployment lifecycle statuses persisted in PostgreSQL {@code deployments.status}.
 */
public enum DeploymentStatus {
    PENDING,
    QUEUED,
    BUILDING,
    DEPLOYING,
    PROBING,
    RUNNING,
    RETRYING,
    LIVE,
    SUCCEEDED,
    FAILED,
    ROLLING_BACK,
    ROLLED_BACK,
    CANCELLED;

    public boolean isTerminal() {
        return this == LIVE
                || this == SUCCEEDED
                || this == FAILED
                || this == ROLLED_BACK
                || this == CANCELLED;
    }
}
