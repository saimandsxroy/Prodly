package com.cloudforge.controlplane.domain;

/**
 * Canonical deployment lifecycle statuses persisted in PostgreSQL {@code deployments.status}.
 */
public enum DeploymentStatus {
    QUEUED,
    BUILDING,
    DEPLOYING,
    PROBING,
    LIVE,
    FAILED,
    ROLLING_BACK,
    ROLLED_BACK,
    CANCELLED
}
