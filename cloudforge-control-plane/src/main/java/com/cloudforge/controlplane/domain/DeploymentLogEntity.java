package com.cloudforge.controlplane.domain;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.GenerationType;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

import java.time.Instant;
import java.util.UUID;

/**
 * JPA entity mapped to PostgreSQL table {@code deployment_logs} storing sanitized build and runtime logs.
 */
@Entity
@Table(name = "deployment_logs")
public class DeploymentLogEntity {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(name = "deployment_id", nullable = false)
    private UUID deploymentId;

    @Column(name = "node_id")
    private UUID nodeId;

    @Column(name = "step_type", nullable = false, length = 64)
    private String stepType;

    @Column(name = "level", nullable = false, length = 16)
    private String level;

    @Column(name = "message", nullable = false, columnDefinition = "text")
    private String message;

    @Column(name = "created_at", nullable = false)
    private Instant createdAt;

    protected DeploymentLogEntity() {
    }

    public DeploymentLogEntity(
            UUID deploymentId,
            UUID nodeId,
            String stepType,
            String level,
            String message,
            Instant createdAt) {
        this.deploymentId = deploymentId;
        this.nodeId = nodeId;
        this.stepType = stepType;
        this.level = level;
        this.message = message;
        this.createdAt = createdAt;
    }

    public Long getId() {
        return id;
    }

    public UUID getDeploymentId() {
        return deploymentId;
    }

    public UUID getNodeId() {
        return nodeId;
    }

    public String getStepType() {
        return stepType;
    }

    public String getLevel() {
        return level;
    }

    public String getMessage() {
        return message;
    }

    public Instant getCreatedAt() {
        return createdAt;
    }
}
