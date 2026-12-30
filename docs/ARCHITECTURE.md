# CloudForge Control Plane Architecture & Request Flow

CloudForge is a self-hosted cloud deployment platform powered by **FluxCore** (pure Java 21 DAG scheduling, cycle detection, critical-path calculation, consistent hashing, and jittered retry heap), **PostgreSQL 16 + pgvector**, **Redis 7 Lua leases & Pub/Sub**, **bidirectional gRPC streams**, and **Fabric8 Kubernetes**.

---

## 1. End-to-End Request & Execution Flow

```mermaid
sequenceDiagram
    autonumber
    actor User
    participant Web as cloudforge-web (Next.js)
    participant API as Control Plane REST/Auth
    participant Flux as FluxCore Engine
    participant PG as PostgreSQL 16 (pgvector)
    participant Redis as Redis 7 (Lua + Pub/Sub)
    participant gRPC as WorkerOrchestrator gRPC
    participant Worker as cloudforge-worker (Virtual Threads)
    participant K8s as Kubernetes / Traefik

    User->>API: GET /api/v1/auth/github/login
    API->>Redis: SET oauth:state:{state} (TTL 10m)
    API-->>User: GitHub OAuth authorizeUrl
    User->>API: GET /api/v1/auth/github/callback?code=...&state=...
    API->>Redis: GETDEL oauth:state:{state}
    API->>PG: Upsert users (AES-256-GCM encrypted token)
    API-->>User: HS256 JWT + cf_session cookie

    User->>API: POST /api/v1/deployments (projectId, branch, commitSha)
    API->>Flux: CycleDetector.validateAcyclic + CriticalPathCalculator
    API->>PG: ACID tx (deployments, dag_runs, dag_nodes, config snapshot)
    API-->>User: 202 Accepted (deploymentId, dagRunId, criticalPathMs)

    API->>Flux: KahnTopologicalScheduler wave-0 + ConsistentHashRing.getNode()
    API->>PG: UPDATE dag_nodes SET fencing_token = fencing_token + 1 RETURNING fencing_token
    API->>Redis: EVAL acquire_lease.lua (NX PX ttlMs)
    API->>gRPC: TaskAssignment (fencing_token, decrypted env_config)
    gRPC->>Worker: ConnectWorker stream (Virtual Thread per task)

    Worker->>Worker: LogSanitizer.sanitize() on every line
    Worker-->>gRPC: LogChunk stream
    gRPC->>PG: Async save sanitized row -> deployment_logs
    gRPC->>Redis: PUBLISH cloudforge:events:{deploymentId}
    Redis-->>Web: SSE /api/v1/deployments/{id}/stream

    Worker->>K8s: Fabric8 Secret, Deployment, Service, Traefik Ingress + Health Probe
    Worker-->>gRPC: StepResult (status, fencing_token, outputs)
    gRPC->>PG: UPDATE dag_nodes ... WHERE id = :id AND fencing_token = :token
    alt Update affects 0 rows
        gRPC-->>gRPC: Log STALE_FENCING_TOKEN_REJECTED & discard zombie write
    else HEALTH_CHECK terminal failure & previous healthy release exists
        gRPC->>PG: Transition deployment -> ROLLING_BACK, enqueue ROLLBACK node
        gRPC->>Worker: Dispatch ROLLBACK (previous_image_tag + previous Secret)
        Worker->>K8s: Patch Deployment & Secret back to v1
        gRPC->>PG: Transition deployment -> ROLLED_BACK
    end
```

---

## 2. Module Responsibilities

| Module | Purpose |
| --- | --- |
| `cloudforge-proto` | Protobuf v3 contracts (`WorkerOrchestrator.ConnectWorker` bidirectional stream) |
| `cloudforge-fluxcore` | Pure Java 21 engine (`CycleDetector`, `KahnTopologicalScheduler`, `DagDependencyResolver`, `CriticalPathCalculator`, `ConsistentHashRing`, `RetryDelayHeap`, `LogSanitizer`) |
| `cloudforge-control-plane` | Spring Boot 3.4 REST/SSE APIs, GitHub OAuth & HS256 JWT filter, AES-256-GCM config encryption, Flyway migrations (`V1`–`V6`), Redis Lua leases, gRPC server, durable DAG & rollback orchestrator |
| `cloudforge-worker` | Stateless gRPC worker runtime (`SIMULATED` / `REAL` backends), BuildKit OCI builder, static workspace security scanner, Fabric8 Kubernetes deployer & pod log tailer |
| `cloudforge-web` | Next.js App Router JavaScript console proxying `/api/*` to Control Plane |

---

## 3. Split-Brain & Secret Protection Guarantees

1. **Monotonic Fencing Tokens**: Every task claim atomically increments `dag_nodes.fencing_token` in PostgreSQL before dispatch; every worker mutation guards on `WHERE id = :nodeId AND fencing_token = :fencingToken`.
2. **Atomic Redis Lua Leases**: `acquire_lease.lua`, `renew_lease.lua`, and `release_lease.lua` enforce owner-checked check-and-set (`{workerId}:{fencingToken}`).
3. **End-to-End Secret Hygiene**: Environment variables are encrypted at rest in `deployment_configs` and GitHub OAuth tokens in `users` using AES-256-GCM; `LogSanitizer` redacts tokens, passwords, and connection strings before gRPC transport, SSE fan-out, and PostgreSQL log persistence.
