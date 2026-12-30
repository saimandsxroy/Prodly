#!/usr/bin/env bash
set -euo pipefail

# CloudForge Local Kubernetes (k3d) Bootstrap Script
# Compatible with macOS (Apple Silicon & Intel) and Linux.
# Idempotently creates:
#   - k3d-managed local OCI registry: k3d-cloudforge-registry:5000 (host localhost:5000)
#   - k3d cluster "cloudforge" with Traefik ingress on host port 8088
#   - Kubernetes namespace "cloudforge-apps"

CLUSTER_NAME="${CLOUDFORGE_K8S_CLUSTER:-cloudforge}"
REGISTRY_NAME="${CLOUDFORGE_K3D_REGISTRY:-cloudforge-registry}"
REGISTRY_PORT="${CLOUDFORGE_K3D_REGISTRY_PORT:-5000}"
INGRESS_PORT="${CLOUDFORGE_INGRESS_PORT:-8088}"
NAMESPACE="${CLOUDFORGE_K8S_NAMESPACE:-cloudforge-apps}"

for bin in docker k3d kubectl; do
    if ! command -v "${bin}" >/dev/null 2>&1; then
        echo "ERROR: Required CLI '${bin}' is not installed or not on PATH." >&2
        exit 1
    fi
done

if ! docker info >/dev/null 2>&1; then
    echo "ERROR: Docker daemon is not running. Start Docker Desktop / dockerd first." >&2
    exit 1
fi

REG_FULL_NAME="k3d-${REGISTRY_NAME}"

if ! k3d registry list --no-headers 2>/dev/null | awk '{print $1}' | grep -qx "${REG_FULL_NAME}"; then
    echo "==> Creating k3d registry '${REG_FULL_NAME}' on localhost:${REGISTRY_PORT}..."
    k3d registry create "${REGISTRY_NAME}" --port "${REGISTRY_PORT}"
else
    echo "==> k3d registry '${REG_FULL_NAME}' already exists."
fi

TMP_REG_CONFIG="$(mktemp)"
trap 'rm -f "${TMP_REG_CONFIG}"' EXIT

cat > "${TMP_REG_CONFIG}" <<EOF
mirrors:
  "localhost:${REGISTRY_PORT}":
    endpoint:
      - "http://${REG_FULL_NAME}:${REGISTRY_PORT}"
  "${REG_FULL_NAME}:${REGISTRY_PORT}":
    endpoint:
      - "http://${REG_FULL_NAME}:${REGISTRY_PORT}"
EOF

if ! k3d cluster list --no-headers 2>/dev/null | awk '{print $1}' | grep -qx "${CLUSTER_NAME}"; then
    echo "==> Creating k3d cluster '${CLUSTER_NAME}' (Traefik ingress on host port ${INGRESS_PORT})..."
    k3d cluster create "${CLUSTER_NAME}" \
        --servers 1 \
        --agents 1 \
        -p "${INGRESS_PORT}:80@loadbalancer" \
        --registry-use "${REG_FULL_NAME}:${REGISTRY_PORT}" \
        --registry-config "${TMP_REG_CONFIG}" \
        --wait
else
    echo "==> k3d cluster '${CLUSTER_NAME}' already exists. Ensuring kubeconfig context is selected..."
    k3d kubeconfig merge "${CLUSTER_NAME}" --kubeconfig-switch-context >/dev/null
fi

echo "==> Ensuring namespace '${NAMESPACE}' exists..."
kubectl create namespace "${NAMESPACE}" --dry-run=client -o yaml | kubectl apply -f -

echo ""
echo "CloudForge local k3d cluster '${CLUSTER_NAME}' is ready!"
echo "Verify with:"
echo "  kubectl get nodes"
echo "  kubectl -n ${NAMESPACE} get all"
echo "  curl -I http://spring-demo-healthy.127.0.0.1.sslip.io:${INGRESS_PORT}/health"
