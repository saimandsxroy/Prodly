-- CloudForge Phase 2 Seed Data: Default Sandbox Projects

INSERT INTO projects (id, name, repo_url, default_branch, is_sandbox_template)
VALUES (
    '11111111-1111-4111-8111-111111111101',
    'spring-demo-healthy',
    'https://github.com/cloudforge-sandbox/spring-demo-healthy.git',
    'main',
    TRUE
),
(
    '11111111-1111-4111-8111-111111111102',
    'spring-demo-broken-db',
    'https://github.com/cloudforge-sandbox/spring-demo-broken-db.git',
    'main',
    TRUE
)
ON CONFLICT (name) DO NOTHING;

INSERT INTO deployment_configs (id, project_id, deployment_id, env_vars_encrypted, port, health_check_path)
SELECT
    '22222222-2222-4222-8222-222222222201',
    p.id,
    NULL,
    'SPRING_PROFILES_ACTIVE=sandbox',
    8080,
    '/actuator/health'
FROM projects p
WHERE p.name = 'spring-demo-healthy'
  AND NOT EXISTS (
      SELECT 1 FROM deployment_configs dc WHERE dc.id = '22222222-2222-4222-8222-222222222201'
  );

INSERT INTO deployment_configs (id, project_id, deployment_id, env_vars_encrypted, port, health_check_path)
SELECT
    '22222222-2222-4222-8222-222222222202',
    p.id,
    NULL,
    'SPRING_PROFILES_ACTIVE=sandbox,DB_HOST=unreachable.invalid',
    8080,
    '/actuator/health'
FROM projects p
WHERE p.name = 'spring-demo-broken-db'
  AND NOT EXISTS (
      SELECT 1 FROM deployment_configs dc WHERE dc.id = '22222222-2222-4222-8222-222222222202'
  );
