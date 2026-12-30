package com.cloudforge.controlplane.domain;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import jakarta.persistence.Version;
import org.hibernate.annotations.JdbcTypeCode;
import org.hibernate.type.SqlTypes;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/**
 * JPA entity mapped to {@code dag_nodes} enforcing optimistic locking ({@code version})
 * and strictly monotonic {@code fencing_token} validation against zombie worker writes.
 */
@Entity
@Table(name = "dag_nodes")
public class DagNodeEntity {

    @Id
    private UUID id;

    @Column(name = "dag_run_id", nullable = false)
    private UUID dagRunId;

    @Column(name = "node_key", nullable = false, length = 128)
    private String nodeKey;

    @Column(name = "step_type", nullable = false, length = 32)
    private String stepType;

    @Column(name = "status", nullable = false, length = 32)
    private String status;

    @JdbcTypeCode(SqlTypes.JSON)
    @Column(name = "depends_on", nullable = false, columnDefinition = "jsonb")
    private List<String> dependsOn = List.of();

    @Column(name = "assigned_worker_id", length = 128)
    private String assignedWorkerId;

    @Column(name = "fencing_token", nullable = false)
    private long fencingToken;

    @Column(name = "attempt", nullable = false)
    private int attempt;

    @Column(name = "max_attempts", nullable = false)
    private int maxAttempts = 3;

    @Column(name = "next_retry_at")
    private Instant nextRetryAt;

    @Version
    @Column(name = "version", nullable = false)
    private long version;

    @Column(name = "started_at")
    private Instant startedAt;

    @Column(name = "finished_at")
    private Instant finishedAt;

    @Column(name = "estimated_duration_ms", nullable = false)
    private long estimatedDurationMs = 1000L;

    @Column(name = "last_error", columnDefinition = "text")
    private String lastError;

    @JdbcTypeCode(SqlTypes.JSON)
    @Column(name = "outputs", nullable = false, columnDefinition = "jsonb")
    private Map<String, String> outputs = Map.of();

    protected DagNodeEntity() {
    }

    public DagNodeEntity(
            UUID id,
            UUID dagRunId,
            String nodeKey,
            String stepType,
            String status,
            List<String> dependsOn,
            int maxAttempts) {
        this(id, dagRunId, nodeKey, stepType, status, dependsOn, maxAttempts, 1000L);
    }

    public DagNodeEntity(
            UUID id,
            UUID dagRunId,
            String nodeKey,
            String stepType,
            String status,
            List<String> dependsOn,
            int maxAttempts,
            long estimatedDurationMs) {
        this.id = id;
        this.dagRunId = dagRunId;
        this.nodeKey = nodeKey;
        this.stepType = stepType;
        this.status = status;
        this.dependsOn = dependsOn == null ? List.of() : List.copyOf(dependsOn);
        this.maxAttempts = maxAttempts;
        this.estimatedDurationMs = estimatedDurationMs;
        this.outputs = Map.of();
    }

    /**
     * Claims this node for execution with a strictly greater fencing token.
     */
    public void claimExecution(String workerId, long newFencingToken, Instant claimedAt) {
        if (workerId == null || workerId.isBlank()) {
            throw new IllegalArgumentException("workerId must not be null or blank");
        }
        if (newFencingToken <= this.fencingToken) {
            throw new IllegalStateException(
                    "Fencing token must advance monotonically: incoming="
                            + newFencingToken + ", current=" + this.fencingToken);
        }
        this.assignedWorkerId = workerId;
        this.fencingToken = newFencingToken;
        this.status = "RUNNING";
        this.attempt += 1;
        this.startedAt = claimedAt;
    }

    /**
     * Verifies whether a worker result/heartbeat carries the active fencing token (rejecting zombie writes).
     */
    public boolean acceptsFencingToken(long incomingFencingToken) {
        return incomingFencingToken > 0 && incomingFencingToken == this.fencingToken;
    }

    public UUID getId() {
        return id;
    }

    public UUID getDagRunId() {
        return dagRunId;
    }

    public String getNodeKey() {
        return nodeKey;
    }

    public String getStepType() {
        return stepType;
    }

    public String getStatus() {
        return status;
    }

    public NodeStatus getStatusEnum() {
        return NodeStatus.valueOf(status);
    }

    public List<String> getDependsOn() {
        return dependsOn;
    }

    public String getAssignedWorkerId() {
        return assignedWorkerId;
    }

    public long getFencingToken() {
        return fencingToken;
    }

    public int getAttempt() {
        return attempt;
    }

    public int getMaxAttempts() {
        return maxAttempts;
    }

    public Instant getNextRetryAt() {
        return nextRetryAt;
    }

    public long getVersion() {
        return version;
    }

    public Instant getStartedAt() {
        return startedAt;
    }

    public Instant getFinishedAt() {
        return finishedAt;
    }

    public long getEstimatedDurationMs() {
        return estimatedDurationMs;
    }

    public String getLastError() {
        return lastError;
    }

    public Map<String, String> getOutputs() {
        return outputs;
    }
}
