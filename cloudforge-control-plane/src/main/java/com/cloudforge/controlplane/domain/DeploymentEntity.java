package com.cloudforge.controlplane.domain;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

import java.time.Instant;
import java.util.UUID;

/**
 * JPA entity mapped to PostgreSQL table {@code deployments}.
 */
@Entity
@Table(name = "deployments")
public class DeploymentEntity {

    @Id
    private UUID id;

    @Column(name = "project_id", nullable = false)
    private UUID projectId;

    @Column(name = "commit_sha", nullable = false, length = 64)
    private String commitSha;

    @Column(name = "branch", nullable = false, length = 128)
    private String branch;

    @Column(name = "status", nullable = false, length = 32)
    private String status;

    @Column(name = "active_url", columnDefinition = "text")
    private String activeUrl;

    @Column(name = "rollback_target_deployment_id")
    private UUID rollbackTargetDeploymentId;

    @Column(name = "image_tag", length = 512)
    private String imageTag;

    @Column(name = "previous_image_tag", length = 512)
    private String previousImageTag;

    @Column(name = "created_at", nullable = false)
    private Instant createdAt;

    @Column(name = "finished_at")
    private Instant finishedAt;

    protected DeploymentEntity() {
    }

    public DeploymentEntity(
            UUID id,
            UUID projectId,
            String commitSha,
            String branch,
            DeploymentStatus status,
            Instant createdAt) {
        this.id = id;
        this.projectId = projectId;
        this.commitSha = commitSha;
        this.branch = branch;
        this.status = status.name();
        this.createdAt = createdAt;
    }

    public UUID getId() {
        return id;
    }

    public UUID getProjectId() {
        return projectId;
    }

    public String getCommitSha() {
        return commitSha;
    }

    public String getBranch() {
        return branch;
    }

    public String getStatus() {
        return status;
    }

    public DeploymentStatus getStatusEnum() {
        return DeploymentStatus.valueOf(status);
    }

    public void setStatus(DeploymentStatus status) {
        this.status = status.name();
    }

    public String getActiveUrl() {
        return activeUrl;
    }

    public void setActiveUrl(String activeUrl) {
        this.activeUrl = activeUrl;
    }

    public UUID getRollbackTargetDeploymentId() {
        return rollbackTargetDeploymentId;
    }

    public void setRollbackTargetDeploymentId(UUID rollbackTargetDeploymentId) {
        this.rollbackTargetDeploymentId = rollbackTargetDeploymentId;
    }

    public String getImageTag() {
        return imageTag;
    }

    public void setImageTag(String imageTag) {
        this.imageTag = imageTag;
    }

    public String getPreviousImageTag() {
        return previousImageTag;
    }

    public void setPreviousImageTag(String previousImageTag) {
        this.previousImageTag = previousImageTag;
    }

    public Instant getCreatedAt() {
        return createdAt;
    }

    public Instant getFinishedAt() {
        return finishedAt;
    }

    public void setFinishedAt(Instant finishedAt) {
        this.finishedAt = finishedAt;
    }
}
