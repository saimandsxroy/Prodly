# CloudForge (`Prodly`)

Self-hosted cloud deployment platform powered by **FluxCore** DAG orchestration, bidirectional gRPC worker streams, atomic Redis Lua leases, Fabric8 Kubernetes deployments, Traefik ingress, and automatic rollback.

See [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) for the Control Plane request flow and architecture diagrams.

## Modules

- `cloudforge-proto` — Protobuf v3 & gRPC bidirectional stream contracts
- `cloudforge-fluxcore` — Pure Java 21 DAG, consistent hashing, min-heap retry scheduler, and log sanitizer
- `cloudforge-control-plane` — Spring Boot 3.4 Control Plane (REST, SSE, GitHub OAuth, PostgreSQL + `pgvector`, Redis Lua leases, gRPC server)
- `cloudforge-worker` — Stateless Java 21 worker node (`SIMULATED` & `REAL` BuildKit + Fabric8 Kubernetes execution)
- `cloudforge-web` — Next.js App Router JavaScript console
- `sandbox-apps` — Runnable `spring-demo-healthy` and `spring-demo-broken-db` sandbox workloads

## Quick Verification

```bash
# Run all unit, Fabric8 K8s mock, and Testcontainers integration tests
mvn clean verify

# Validate local infra & k3d bootstrap script
docker compose -f infra/docker-compose.yml config --quiet
bash -n infra/k3d-setup.sh
```
