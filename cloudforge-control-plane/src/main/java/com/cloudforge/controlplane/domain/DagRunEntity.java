package com.cloudforge.controlplane.domain;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

import java.time.Instant;
import java.util.UUID;

/**
 * JPA entity mapped to PostgreSQL table {@code dag_runs}.
 */
@Entity
@Table(name = "dag_runs")
public class DagRunEntity {

    @Id
    private UUID id;

    @Column(name = "deployment_id", nullable = false)
    private UUID deploymentId;

    @Column(name = "status", nullable = false, length = 32)
    private String status;

    @Column(name = "critical_path_ms", nullable = false)
    private long criticalPathMs;

    @Column(name = "started_at")
    private Instant startedAt;

    @Column(name = "finished_at")
    private Instant finishedAt;

    protected DagRunEntity() {
    }

    public DagRunEntity(
            UUID id,
            UUID deploymentId,
            String status,
            long criticalPathMs,
            Instant startedAt) {
        this.id = id;
        this.deploymentId = deploymentId;
        this.status = status;
        this.criticalPathMs = criticalPathMs;
        this.startedAt = startedAt;
    }

    public UUID getId() {
        return id;
    }

    public UUID getDeploymentId() {
        return deploymentId;
    }

    public String getStatus() {
        return status;
    }

    public void setStatus(String status) {
        this.status = status;
    }

    public long getCriticalPathMs() {
        return criticalPathMs;
    }

    public Instant getStartedAt() {
        return startedAt;
    }

    public Instant getFinishedAt() {
        return finishedAt;
    }

    public void setFinishedAt(Instant finishedAt) {
        this.finishedAt = finishedAt;
    }
}
