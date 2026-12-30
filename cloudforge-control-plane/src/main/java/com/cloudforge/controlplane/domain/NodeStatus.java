package com.cloudforge.controlplane.domain;

/**
 * Canonical execution statuses persisted in PostgreSQL {@code dag_nodes.status}.
 */
public enum NodeStatus {
    PENDING,
    QUEUED,
    RUNNING,
    RETRYING,
    SUCCEEDED,
    FAILED,
    CANCELLED;

    public boolean isTerminal() {
        return this == SUCCEEDED || this == FAILED || this == CANCELLED;
    }
}
