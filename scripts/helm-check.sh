#!/usr/bin/env bash
# Validate deploy/helm/dse using `helm lint` and `helm template` only.
# Never connects to a Kubernetes cluster and never runs `helm install` or `kubectl`.
set -euo pipefail

REPO_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
CHART_DIR="${REPO_DIR}/deploy/helm/dse"

if ! command -v helm >/dev/null 2>&1; then
    echo "ERROR: helm CLI not found in PATH." >&2
    exit 1
fi

TMP_DIR="$(mktemp -d)"
trap 'rm -rf "${TMP_DIR}"' EXIT

echo "[helm-check] 1/5 helm lint (pg mode, default values)"
helm lint "${CHART_DIR}"

echo "[helm-check] 2/5 helm lint (k8s mode + MinIO S3 state)"
helm lint "${CHART_DIR}" -f "${CHART_DIR}/values-k8s-minio.example.yaml"

echo "[helm-check] 3/5 helm lint (pg mode + KEDA enabled)"
helm lint "${CHART_DIR}" -f "${CHART_DIR}/values-pg.example.yaml"

echo "[helm-check] 4/5 helm template renders (pg, k8s, keda)"
helm template dse-pg "${CHART_DIR}" -n dse \
    --set coordination.mode=pg \
    > "${TMP_DIR}/pg.yaml"

helm template dse-k8s "${CHART_DIR}" -n dse \
    -f "${CHART_DIR}/values-k8s-minio.example.yaml" \
    --set keda.enabled=false \
    > "${TMP_DIR}/k8s.yaml"

helm template dse-keda "${CHART_DIR}" -n dse \
    -f "${CHART_DIR}/values-pg.example.yaml" \
    --set keda.enabled=true \
    > "${TMP_DIR}/keda.yaml"

helm template dse-mon "${CHART_DIR}" -n dse \
    --set monitoring.podMonitor.enabled=true \
    --set monitoring.prometheusRule.enabled=true \
    --set monitoring.grafanaDashboard.enabled=true \
    > "${TMP_DIR}/monitoring.yaml"
for kind in PodMonitor PrometheusRule; do
    grep -q "^kind: ${kind}$" "${TMP_DIR}/monitoring.yaml" || { echo "[helm-check] monitoring render missing ${kind}" >&2; exit 1; }
done
grep -q "grafana_dashboard" "${TMP_DIR}/monitoring.yaml" || { echo "[helm-check] monitoring render missing dashboard ConfigMap" >&2; exit 1; }
if grep -qE "^kind: (PodMonitor|PrometheusRule)$" "${TMP_DIR}/pg.yaml"; then
    echo "[helm-check] monitoring resources must be off by default" >&2; exit 1
fi

echo "[helm-check] 5/5 asserting manifest invariants (no inline secrets, securityContext, k8s RBAC/NetworkPolicy, KEDA)"
python3 - "${TMP_DIR}/pg.yaml" "${TMP_DIR}/k8s.yaml" "${TMP_DIR}/keda.yaml" <<'PY'
import re
import sys
from pathlib import Path

pg_path, k8s_path, keda_path = [Path(p) for p in sys.argv[1:4]]

def split_docs(text: str):
    docs = []
    for raw in re.split(r"(?m)^---\s*$", text):
        cleaned = "\n".join(
            line for line in raw.splitlines()
            if not line.strip().startswith("#") and line.strip() != ""
        )
        if cleaned.strip():
            docs.append(cleaned)
    return docs

def doc_kind(doc: str) -> str:
    m = re.search(r"(?m)^kind:\s*(\S+)", doc)
    return m.group(1) if m else ""

def doc_name(doc: str) -> str:
    m = re.search(r"(?m)^\s{2}name:\s*(\S+)", doc)
    return m.group(1) if m else ""

def assert_common_invariants(label: str, docs: list[str]):
    kinds = [doc_kind(d) for d in docs]
    assert "Secret" not in kinds, f"{label}: chart must NEVER render inline Secret objects"
    assert "ServiceAccount" in kinds, f"{label}: missing ServiceAccount"
    assert "Service" in kinds, f"{label}: missing server Service"
    assert kinds.count("Deployment") == 2, f"{label}: expected 2 Deployments (server + worker), got {kinds.count('Deployment')}"
    assert kinds.count("PodDisruptionBudget") == 2, f"{label}: expected 2 PodDisruptionBudgets"

    full_text = "\n---\n".join(docs)
    assert "0.0.0.0" not in full_text, f"{label}: must not bind 0.0.0.0"

    # Verify every Deployment enforces non-root, readOnlyRootFilesystem, drop ALL, RuntimeDefault,
    # probes, resources, topologySpreadConstraints, and zero inline secret env values.
    for d in docs:
        if doc_kind(d) != "Deployment":
            continue
        name = doc_name(d)
        for required in [
            "runAsNonRoot: true",
            "readOnlyRootFilesystem: true",
            "allowPrivilegeEscalation: false",
            "- ALL",
            "type: RuntimeDefault",
            "livenessProbe:",
            "readinessProbe:",
            "startupProbe:",
            "resources:",
            "topologySpreadConstraints:",
        ]:
            assert required in d, f"{label} Deployment/{name} missing `{required}`"

        # Check env entries: any sensitive env name MUST NOT have a literal `value:`
        lines = d.splitlines()
        for idx, line in enumerate(lines):
            m = re.match(r"^(\s*)-\s+name:\s*(\S+)\s*$", line)
            if not m:
                continue
            env_name = m.group(2)
            is_sensitive = (
                env_name.endswith("_TOKEN")
                or env_name == "DSE_TOKEN"
                or any(
                    tok in env_name
                    for tok in ("PASSWORD", "SECRET", "PG_URL", "ACCESS_KEY", "SECRET_KEY")
                )
            )
            if is_sensitive:
                # Inspect lines belonging to this env item
                indent = len(m.group(1))
                block = []
                for nxt in lines[idx + 1:]:
                    if nxt.strip() == "":
                        continue
                    nxt_indent = len(nxt) - len(nxt.lstrip(" "))
                    if nxt_indent <= indent:
                        break
                    block.append(nxt)
                block_text = "\n".join(block)
                assert "secretKeyRef:" in block_text, (
                    f"{label} Deployment/{name} env {env_name} must use secretKeyRef"
                )
                assert not re.search(r"(?m)^\s+value:", block_text), (
                    f"{label} Deployment/{name} env {env_name} must NOT set inline value:"
                )

pg_docs = split_docs(pg_path.read_text())
k8s_docs = split_docs(k8s_path.read_text())
keda_docs = split_docs(keda_path.read_text())

# 1. Common invariants across all rendered modes
assert_common_invariants("pg", pg_docs)
assert_common_invariants("k8s", k8s_docs)
assert_common_invariants("keda", keda_docs)

# 2. PG mode specifics
pg_kinds = {doc_kind(d) for d in pg_docs}
assert "Lease" not in pg_kinds, "pg mode must not render Lease"
assert "Role" not in pg_kinds, "pg mode must not render Lease Role"
assert "RoleBinding" not in pg_kinds, "pg mode must not render Lease RoleBinding"
assert "NetworkPolicy" not in pg_kinds, "pg mode must not render k8s RPC NetworkPolicy"
assert "ScaledObject" not in pg_kinds, "pg default must not render ScaledObject"
pg_all = "\n".join(pg_docs)
assert "DSE_PG_URL" in pg_all and "dse-postgres-secret" in pg_all

# 3. K8s mode specifics
k8s_kinds = {doc_kind(d) for d in k8s_docs}
for expected in ("Lease", "Role", "RoleBinding", "NetworkPolicy"):
    assert expected in k8s_kinds, f"k8s mode missing {expected}"

role_docs = [d for d in k8s_docs if doc_kind(d) == "Role"]
assert len(role_docs) == 1
role = role_docs[0]
assert "coordination.k8s.io" in role, "k8s Role must target coordination.k8s.io"
assert "- leases" in role, "k8s Role must target leases"
assert "- secrets" not in role and "- pods" not in role and "*" not in role, (
    "k8s Role must be limited strictly to leases"
)

np_docs = [d for d in k8s_docs if doc_kind(d) == "NetworkPolicy"]
assert len(np_docs) == 1
np = np_docs[0]
assert "port: 18081" in np, "NetworkPolicy must restrict internal RPC port"
assert "podSelector:" in np and "app.kubernetes.io/name: dse" in np, (
    "NetworkPolicy must limit RPC port to dse pods"
)

k8s_all = "\n".join(k8s_docs)
assert "DSE_K8S_RPC_SECRET" in k8s_all and "dse-rpc-secret" in k8s_all
assert "DSE_S3_ENDPOINT" in k8s_all and "dse-s3-secret" in k8s_all

# 4. KEDA mode specifics
keda_kinds = {doc_kind(d) for d in keda_docs}
assert "ScaledObject" in keda_kinds, "keda enabled mode must render ScaledObject"
so = [d for d in keda_docs if doc_kind(d) == "ScaledObject"][0]
assert "apiVersion: keda.sh/v1alpha1" in so
assert "dse_work_queue_depth" in so, "KEDA ScaledObject must scale on dse_work_queue_depth"
assert "dse-keda-dse-worker" in so or "dse-keda-worker" in so

print("[helm-check] ALL CHECKS PASSED (pg, k8s, keda).")
PY
