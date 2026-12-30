-- CloudForge GitHub OAuth Users

CREATE TABLE IF NOT EXISTS users (
    id                      UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    github_id               BIGINT NOT NULL UNIQUE,
    login                   VARCHAR(128) NOT NULL UNIQUE,
    name                    VARCHAR(255),
    email                   VARCHAR(255),
    avatar_url              TEXT,
    access_token_encrypted  TEXT NOT NULL DEFAULT '',
    created_at              TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    last_login_at           TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_users_github_id
    ON users (github_id);
