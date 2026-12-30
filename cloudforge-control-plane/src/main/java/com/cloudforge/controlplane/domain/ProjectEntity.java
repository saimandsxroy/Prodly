package com.cloudforge.controlplane.domain;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

import java.time.Instant;
import java.util.UUID;

/**
 * JPA entity mapped to PostgreSQL table {@code projects}.
 */
@Entity
@Table(name = "projects")
public class ProjectEntity {

    @Id
    private UUID id;

    @Column(name = "name", nullable = false, unique = true, length = 128)
    private String name;

    @Column(name = "repo_url", nullable = false, columnDefinition = "text")
    private String repoUrl;

    @Column(name = "default_branch", nullable = false, length = 128)
    private String defaultBranch = "main";

    @Column(name = "is_sandbox_template", nullable = false)
    private boolean sandboxTemplate;

    @Column(name = "created_at", nullable = false)
    private Instant createdAt;

    @Column(name = "updated_at", nullable = false)
    private Instant updatedAt;

    protected ProjectEntity() {
    }

    public ProjectEntity(
            UUID id,
            String name,
            String repoUrl,
            String defaultBranch,
            boolean sandboxTemplate,
            Instant now) {
        this.id = id;
        this.name = name;
        this.repoUrl = repoUrl;
        this.defaultBranch = (defaultBranch == null || defaultBranch.isBlank()) ? "main" : defaultBranch;
        this.sandboxTemplate = sandboxTemplate;
        this.createdAt = now;
        this.updatedAt = now;
    }

    public UUID getId() {
        return id;
    }

    public String getName() {
        return name;
    }

    public String getRepoUrl() {
        return repoUrl;
    }

    public String getDefaultBranch() {
        return defaultBranch;
    }

    public boolean isSandboxTemplate() {
        return sandboxTemplate;
    }

    public Instant getCreatedAt() {
        return createdAt;
    }

    public Instant getUpdatedAt() {
        return updatedAt;
    }
}
