package com.cloudforge.controlplane.domain;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

import java.time.Instant;
import java.util.UUID;

/**
 * JPA entity mapped to PostgreSQL table {@code deployment_configs}.
 */
@Entity
@Table(name = "deployment_configs")
public class DeploymentConfigEntity {

    @Id
    private UUID id;

    @Column(name = "project_id", nullable = false)
    private UUID projectId;

    @Column(name = "deployment_id")
    private UUID deploymentId;

    @Column(name = "env_vars_encrypted", nullable = false, columnDefinition = "text")
    private String envVarsEncrypted = "";

    @Column(name = "port", nullable = false)
    private int port = 8080;

    @Column(name = "health_check_path", nullable = false, length = 255)
    private String healthCheckPath = "/health";

    @Column(name = "created_at", nullable = false)
    private Instant createdAt;

    protected DeploymentConfigEntity() {
    }

    public DeploymentConfigEntity(
            UUID id,
            UUID projectId,
            UUID deploymentId,
            String envVarsEncrypted,
            int port,
            String healthCheckPath,
            Instant createdAt) {
        this.id = id;
        this.projectId = projectId;
        this.deploymentId = deploymentId;
        this.envVarsEncrypted = envVarsEncrypted == null ? "" : envVarsEncrypted;
        this.port = port;
        this.healthCheckPath = (healthCheckPath == null || healthCheckPath.isBlank()) ? "/health" : healthCheckPath;
        this.createdAt = createdAt;
    }

    public void updateSettings(String envVarsEncrypted, Integer port, String healthCheckPath) {
        if (envVarsEncrypted != null) {
            this.envVarsEncrypted = envVarsEncrypted;
        }
        if (port != null) {
            this.port = port;
        }
        if (healthCheckPath != null && !healthCheckPath.isBlank()) {
            this.healthCheckPath = healthCheckPath.trim();
        }
    }

    public UUID getId() {
        return id;
    }

    public UUID getProjectId() {
        return projectId;
    }

    public UUID getDeploymentId() {
        return deploymentId;
    }

    public String getEnvVarsEncrypted() {
        return envVarsEncrypted;
    }

    public int getPort() {
        return port;
    }

    public String getHealthCheckPath() {
        return healthCheckPath;
    }

    public Instant getCreatedAt() {
        return createdAt;
    }
}
