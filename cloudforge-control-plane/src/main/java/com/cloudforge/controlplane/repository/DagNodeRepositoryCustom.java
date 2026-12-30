package com.cloudforge.controlplane.repository;

import com.cloudforge.controlplane.domain.NodeStatus;

import java.time.Instant;
import java.util.Map;
import java.util.UUID;

public interface DagNodeRepositoryCustom {

    /**
     * Atomically claims a DAG node for {@code workerId}, increments {@code fencing_token}
     * and {@code attempt}, sets {@code status = 'RUNNING'}, and returns the new fencing token.
     */
    long claimAndIncrementFencingToken(UUID nodeId, String workerId);

    /**
     * Conditionally mutates node status only when {@code id = nodeId AND fencing_token = fencingToken}
     * (and current status is valid for the transition). Returns affected row count (0 if stale/rejected).
     */
    int updateStatusWithFencingGuard(UUID nodeId, long fencingToken, NodeStatus newStatus, Instant finishedAt);

    /**
     * Overload storing error message and JSON outputs alongside the fenced status update.
     */
    int updateStatusWithFencingGuard(
            UUID nodeId,
            long fencingToken,
            NodeStatus newStatus,
            Instant finishedAt,
            String lastError,
            Map<String, String> outputs);

    /**
     * Transitions an in-flight node to {@code RETRYING} only if the fencing token matches.
     */
    int markRetryingWithFencingGuard(
            UUID nodeId,
            long fencingToken,
            Instant nextRetryAt,
            String reason);

    /**
     * Atomically promotes a {@code PENDING} child node to {@code QUEUED} when all upstream dependencies succeed.
     */
    int transitionPendingToQueued(UUID nodeId);

    /**
     * Cancels remaining non-terminal nodes in a DAG run when the run fails terminally.
     */
    int cancelRemainingNodes(UUID dagRunId, Instant finishedAt, String reason);
}
