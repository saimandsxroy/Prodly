package com.cloudforge.controlplane.domain;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

import java.time.Instant;
import java.util.UUID;

/**
 * JPA entity mapped to PostgreSQL table {@code users} for GitHub OAuth sessions.
 */
@Entity
@Table(name = "users")
public class UserEntity {

    @Id
    private UUID id;

    @Column(name = "github_id", nullable = false, unique = true)
    private long githubId;

    @Column(name = "login", nullable = false, unique = true, length = 128)
    private String login;

    @Column(name = "name", length = 255)
    private String name;

    @Column(name = "email", length = 255)
    private String email;

    @Column(name = "avatar_url", columnDefinition = "text")
    private String avatarUrl;

    @Column(name = "access_token_encrypted", nullable = false, columnDefinition = "text")
    private String accessTokenEncrypted = "";

    @Column(name = "created_at", nullable = false)
    private Instant createdAt;

    @Column(name = "last_login_at", nullable = false)
    private Instant lastLoginAt;

    protected UserEntity() {
    }

    public UserEntity(
            UUID id,
            long githubId,
            String login,
            String name,
            String email,
            String avatarUrl,
            String accessTokenEncrypted,
            Instant now) {
        this.id = id;
        this.githubId = githubId;
        this.login = login;
        this.name = name;
        this.email = email;
        this.avatarUrl = avatarUrl;
        this.accessTokenEncrypted = accessTokenEncrypted == null ? "" : accessTokenEncrypted;
        this.createdAt = now;
        this.lastLoginAt = now;
    }

    public void updateLoginProfile(
            String login,
            String name,
            String email,
            String avatarUrl,
            String accessTokenEncrypted,
            Instant loginAt) {
        this.login = login;
        this.name = name;
        this.email = email;
        this.avatarUrl = avatarUrl;
        if (accessTokenEncrypted != null) {
            this.accessTokenEncrypted = accessTokenEncrypted;
        }
        this.lastLoginAt = loginAt;
    }

    public UUID getId() {
        return id;
    }

    public long getGithubId() {
        return githubId;
    }

    public String getLogin() {
        return login;
    }

    public String getName() {
        return name;
    }

    public String getEmail() {
        return email;
    }

    public String getAvatarUrl() {
        return avatarUrl;
    }

    public String getAccessTokenEncrypted() {
        return accessTokenEncrypted;
    }

    public Instant getCreatedAt() {
        return createdAt;
    }

    public Instant getLastLoginAt() {
        return lastLoginAt;
    }
}
