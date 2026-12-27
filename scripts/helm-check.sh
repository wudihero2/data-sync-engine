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

echo "[helm-check] 2/5 helm lint (k8s mode + Doris state)"
helm lint "${CHART_DIR}" -f "${CHART_DIR}/values-k8s-doris.example.yaml"

echo "[helm-check] 3/5 helm lint (pg mode + KEDA enabled)"
helm lint "${CHART_DIR}" -f "${CHART_DIR}/values-pg.example.yaml"

echo "[helm-check] 4/5 helm template renders (pg, k8s, keda)"
helm template dse-pg "${CHART_DIR}" -n dse \
    --set coordination.mode=pg \
    > "${TMP_DIR}/pg.yaml"

helm template dse-k8s "${CHART_DIR}" -n dse \
    -f "${CHART_DIR}/values-k8s-doris.example.yaml" \
    --set keda.enabled=false \
    > "${TMP_DIR}/k8s.yaml"

helm template dse-keda "${CHART_DIR}" -n dse \
    -f "${CHART_DIR}/values-pg.example.yaml" \
    --set keda.enabled=true \
    > "${TMP_DIR}/keda.yaml"

helm template dse-keda-lag "${CHART_DIR}" -n dse \
    -f "${CHART_DIR}/values-pg.example.yaml" \
    --set keda.enabled=true \
    --set keda.cdcLag.enabled=true \
    > "${TMP_DIR}/keda-lag.yaml"

helm template dse-mon "${CHART_DIR}" -n dse \
    --set monitoring.podMonitor.enabled=true \
    --set monitoring.prometheusRule.enabled=true \
    --set monitoring.grafanaDashboard.enabled=true \
    > "${TMP_DIR}/monitoring.yaml"
helm template dse-k8s-mon "${CHART_DIR}" -n dse \
    -f "${CHART_DIR}/values-k8s-doris.example.yaml" \
    --set keda.enabled=false \
    --set monitoring.podMonitor.enabled=true \
    --set 'monitoring.networkPolicy.namespaceSelector.kubernetes\.io/metadata\.name=monitoring' \
    --set 'monitoring.networkPolicy.podSelector.app\.kubernetes\.io/name=prometheus' \
    > "${TMP_DIR}/k8s-mon.yaml"
for kind in PodMonitor PrometheusRule; do
    grep -q "^kind: ${kind}$" "${TMP_DIR}/monitoring.yaml" || { echo "[helm-check] monitoring render missing ${kind}" >&2; exit 1; }
done
grep -q "grafana_dashboard" "${TMP_DIR}/monitoring.yaml" || { echo "[helm-check] monitoring render missing dashboard ConfigMap" >&2; exit 1; }
if grep -qE "^kind: (PodMonitor|PrometheusRule)$" "${TMP_DIR}/pg.yaml"; then
    echo "[helm-check] monitoring resources must be off by default" >&2; exit 1
fi

echo "[helm-check] ingress + TLS + OIDC render"
helm template dse-sso "${CHART_DIR}" -n dse \
    --set server.ingress.enabled=true \
    --set server.ingress.host=dse.example.com \
    --set server.ingress.tls.enabled=true \
    --set server.ingress.tls.secretName=dse-tls \
    --set server.oidc.enabled=true \
    --set server.oidc.issuerUrl=https://sso.example.com/realms/corp \
    --set server.oidc.clientSecret.existingSecret=dse-oidc-client \
    --set 'server.oidc.roleMap[0].value=/dse-admins' \
    --set 'server.oidc.roleMap[0].role=admin' \
    --set 'server.oidc.roleMap[1].value=/dse-viewers' \
    --set 'server.oidc.roleMap[1].role=viewer' \
    > "${TMP_DIR}/sso.yaml"
helm template dse-sso-cookie "${CHART_DIR}" -n dse \
    --set server.publicUrl=https://dse.internal.example \
    --set server.cookieSecure=false \
    > "${TMP_DIR}/cookie.yaml"
# Misconfigurations must fail to render.
# Unworkable coordination / stateStore combinations fail with a message naming the fix.
expect_render_failure() {
    local msg="$1"; shift
    local out
    if out="$(helm template x "${CHART_DIR}" -n dse "$@" 2>&1)"; then
        echo "[helm-check] render must fail ($*)" >&2; exit 1
    fi
    grep -qF -- "${msg}" <<<"${out}" || {
        echo "[helm-check] render of ($*) failed without '${msg}':" >&2; echo "${out}" >&2; exit 1
    }
}
K8S_ARGS=(--set coordination.mode=k8s --set coordination.k8s.rpcSecret.existingSecret=dse-rpc-secret)
S3_ARGS=(--set secrets.s3.endpoint=http://s3:9000)
expect_render_failure "stateStore.mode must be 'pg', 'doris', or 's3', got 'x'" --set stateStore.mode=x
expect_render_failure "stateStore.mode=local is single-node only" --set stateStore.mode=local
expect_render_failure "metaStore.mode=sqlite is single-node only" --set metaStore.mode=sqlite
expect_render_failure "metaStore.mode=sqlite is single-node only" "${K8S_ARGS[@]}" --set metaStore.mode=sqlite --set server.replicas=1 --set worker.replicas=1
expect_render_failure "auditStore.mode=sqlite is single-node only" --set auditStore.mode=sqlite
expect_render_failure "coordination.mode must be 'pg' or 'k8s', got 'local'" --set coordination.mode=local
expect_render_failure "secrets.doris.enabled is required when a store uses doris" --set stateStore.mode=doris --set secrets.doris.enabled=false
expect_render_failure "secrets.doris.enabled is required when a store uses doris" "${K8S_ARGS[@]}" --set stateStore.mode=pg --set secrets.doris.enabled=false
expect_render_failure "secrets.s3.endpoint and secrets.s3.bucket are required" --set stateStore.mode=s3
expect_render_failure "secrets.s3.endpoint and secrets.s3.bucket are required" --set metaStore.mode=s3
expect_render_failure "secrets.s3.existingSecret is required" --set stateStore.mode=s3 --set secrets.s3.existingSecret= "${S3_ARGS[@]}"
expect_render_failure "secrets.postgres.existingSecret is required" "${K8S_ARGS[@]}" --set stateStore.mode=pg --set secrets.postgres.existingSecret=
expect_render_failure "secrets.postgres.existingSecret is required" --set secrets.postgres.existingSecret=
# The workable ones render.
helm template x "${CHART_DIR}" -n dse "${K8S_ARGS[@]}" --set stateStore.mode=doris >/dev/null
helm template x "${CHART_DIR}" -n dse --set stateStore.mode=s3 "${S3_ARGS[@]}" >/dev/null
# pg coordination with single-writer meta (doris, s3 without CAS) and several replicas: PG
# serializes their writes, so no replica limit.
helm template x "${CHART_DIR}" -n dse --set metaStore.mode=doris --set server.replicas=3 --set worker.replicas=3 --set keda.enabled=true >/dev/null
helm template x "${CHART_DIR}" -n dse --set metaStore.mode=s3 --set metaStore.s3.conditionalWrites=false "${S3_ARGS[@]}" \
    --set server.replicas=2 --set worker.replicas=2 >/dev/null
helm template x "${CHART_DIR}" -n dse --set auditStore.mode=doris --set server.replicas=2 >/dev/null
helm template x "${CHART_DIR}" -n dse --set metaStore.mode=s3 "${S3_ARGS[@]}" --set server.replicas=3 >/dev/null
helm template x "${CHART_DIR}" -n dse "${K8S_ARGS[@]}" --set metaStore.mode=s3 --set stateStore.mode=s3 \
    --set metaStore.s3.conditionalWrites=false "${S3_ARGS[@]}" --set server.replicas=3 >/dev/null
# k8s+pg: every store on pg, several server replicas (writes go through the leader); the PG URL
# and the RPC routing must be rendered for both server and worker.
K8S_PG="$(helm template x "${CHART_DIR}" -n dse "${K8S_ARGS[@]}" --set metaStore.mode=pg --set stateStore.mode=pg --set server.replicas=3)"
for want in 'name: DSE_PG_URL$' 'name: DSE_META_STORE_MODE' 'value: "pg"'; do
    [[ "$(grep -c -- "${want}" <<<"${K8S_PG}")" -ge 2 ]] || { echo "[helm-check] k8s+pg render lacks '${want}' on server and worker" >&2; exit 1; }
done
# pg coordination with doris meta: the server gets the Doris connection even with a pg stateStore.
PG_DORIS="$(helm template x "${CHART_DIR}" -n dse --set metaStore.mode=doris --show-only templates/deployment-server.yaml)"
grep -q 'name: dse-doris-secret' <<<"${PG_DORIS}" || { echo "[helm-check] server lacks the Doris secret with metaStore.mode=doris" >&2; exit 1; }
grep -q 'value: "doris"' <<<"${PG_DORIS}" || { echo "[helm-check] server lacks DSE_META_STORE_MODE=doris" >&2; exit 1; }
NOCAS="$(helm template x "${CHART_DIR}" -n dse --set metaStore.mode=s3 --set metaStore.s3.conditionalWrites=false "${S3_ARGS[@]}" --show-only templates/deployment-worker.yaml)"
grep -A1 'name: DSE_S3_META_CONDITIONAL_WRITES' <<<"${NOCAS}" | grep -q 'value: "false"' || { echo "[helm-check] worker lacks DSE_S3_META_CONDITIONAL_WRITES=false" >&2; exit 1; }
if helm template x "${CHART_DIR}" --set server.oidc.enabled=true \
    --set server.oidc.issuerUrl=https://sso.example.com/realms/corp \
    --set server.oidc.clientSecret.existingSecret=s \
    --set 'server.oidc.roleMap[0].value=a' --set 'server.oidc.roleMap[0].role=admin' >/dev/null 2>&1; then
    echo "[helm-check] OIDC without a public URL must fail to render" >&2; exit 1
fi
if helm template x "${CHART_DIR}" --set server.publicUrl=https://a.example --set server.oidc.enabled=true \
    --set server.oidc.issuerUrl=https://sso.example.com/realms/corp \
    --set server.oidc.clientSecret.existingSecret=s >/dev/null 2>&1; then
    echo "[helm-check] OIDC without a role map must fail to render" >&2; exit 1
fi
if helm template x "${CHART_DIR}" --set server.cookieSecure=maybe >/dev/null 2>&1; then
    echo "[helm-check] invalid server.cookieSecure must fail to render" >&2; exit 1
fi

echo "[helm-check] 5/5 asserting manifest invariants (no inline secrets, securityContext, k8s RBAC/NetworkPolicy, KEDA)"
python3 - "${TMP_DIR}/pg.yaml" "${TMP_DIR}/k8s.yaml" "${TMP_DIR}/keda.yaml" "${TMP_DIR}/sso.yaml" "${TMP_DIR}/cookie.yaml" "${TMP_DIR}/monitoring.yaml" "${TMP_DIR}/keda-lag.yaml" "${TMP_DIR}/k8s-mon.yaml" <<'PY'
import re
import sys
from pathlib import Path

pg_path, k8s_path, keda_path, sso_path, cookie_path, mon_path, keda_lag_path, k8s_mon_path = [Path(p) for p in sys.argv[1:9]]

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
                # `*_SECRET_REF` names a secret (`env:VAR` / `env-allow-empty:VAR` / `file:/path`) rather than holding one.
                if env_name.endswith("_SECRET_REF") and re.search(
                    r'value:\s*"?(env|env-allow-empty|file):', block_text
                ):
                    continue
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
assert "DSE_DORIS_META_DB" in k8s_all and "dse-doris-secret" in k8s_all
assert "DSE_S3_ENDPOINT" not in k8s_all, "k8s example uses the Doris state store"

# 4. KEDA mode specifics
keda_kinds = {doc_kind(d) for d in keda_docs}
assert "ScaledObject" in keda_kinds, "keda enabled mode must render ScaledObject"
so = [d for d in keda_docs if doc_kind(d) == "ScaledObject"][0]
assert "apiVersion: keda.sh/v1alpha1" in so
assert "dse_work_queue_depth" in so, "KEDA ScaledObject must scale on dse_work_queue_depth"
# Every server replica exports the same backlog gauge; summing across pods would count the
# backlog once per replica and over-scale workers (load safety). Take max, never sum.
m = re.search(r"(?m)^\s+query:\s*(.+)$", so)
assert m, "KEDA ScaledObject must carry a Prometheus query"
query = m.group(1)
assert "max(dse_work_queue_depth{namespace=\\\"dse\\\",release=\\\"dse-keda\\\",state=\\\"pending\\\"})" in query, (
    f"KEDA query must scope by namespace and release and use max(): {query}"
)
assert not re.search(r"\bsum\s*(by\s*\([^)]*\)\s*)?\(\s*dse_work_queue_depth", query), (
    f"KEDA query must not sum across server pods: {query}"
)
assert "dse_table_lag_seconds" not in so, "KEDA CDC lag trigger must be off by default"
assert "dse-keda-dse-worker" in so or "dse-keda-worker" in so

keda_lag_docs = split_docs(keda_lag_path.read_text())
assert_common_invariants("keda-lag", keda_lag_docs)
so_lag = [d for d in keda_lag_docs if doc_kind(d) == "ScaledObject"][0]
assert 'metricName: dse_table_lag_seconds' in so_lag, "KEDA CDC lag trigger missing metricName"
assert 'max(dse_table_lag_seconds{namespace=\\"dse\\",release=\\"dse-keda-lag\\"})' in so_lag, (
    "KEDA CDC lag trigger must scope by namespace and release and aggregate with max()"
)
assert "sum(dse_table_lag_seconds" not in so_lag, (
    "KEDA CDC lag trigger must never use sum() across server replicas"
)

# 4b. Audit #6 M8: k8s NetworkPolicy opens worker healthPort for Prometheus when monitoring is enabled,
# while keeping internal RPC port strictly restricted to the release's pods.
k8s_mon_docs = split_docs(k8s_mon_path.read_text())
assert_common_invariants("k8s-mon", k8s_mon_docs)
np_mon_docs = [d for d in k8s_mon_docs if doc_kind(d) == "NetworkPolicy"]
assert len(np_mon_docs) == 1
np_mon = np_mon_docs[0]
assert "port: 18081" in np_mon, "k8s-mon NetworkPolicy must keep RPC port 18081"
assert "port: 8081" in np_mon, "k8s-mon NetworkPolicy must allow worker health/metrics port 8081"
assert "kubernetes.io/metadata.name: monitoring" in np_mon, (
    "k8s-mon NetworkPolicy must render configured monitoring namespaceSelector"
)
assert "app.kubernetes.io/name: prometheus" in np_mon, (
    "k8s-mon NetworkPolicy must render configured monitoring podSelector"
)

# 4c. Audit #6 M9: PodMonitor stamps release label and PrometheusRule scopes every query by namespace and release.
mon_docs = split_docs(mon_path.read_text())
pm_doc = [d for d in mon_docs if doc_kind(d) == "PodMonitor"][0]
assert "targetLabel: release" in pm_doc and 'replacement: "dse-mon"' in pm_doc, (
    "PodMonitor must stamp release label matching the Helm release name"
)
pr_doc = [d for d in mon_docs if doc_kind(d) == "PrometheusRule"][0]
pr_exprs = [
    line.strip()[len("expr: "):]
    for line in pr_doc.splitlines()
    if line.strip().startswith("expr: ")
]
assert len(pr_exprs) >= 20, f"expected >=20 PrometheusRule exprs, got {len(pr_exprs)}"
for expr in pr_exprs:
    assert 'namespace="dse",release="dse-mon"' in expr, (
        f"PrometheusRule expr must be scoped by namespace and release: {expr}"
    )

# 5. Ingress + TLS + OIDC
sso_docs = split_docs(sso_path.read_text())
assert_common_invariants("sso", sso_docs)
ing = [d for d in sso_docs if doc_kind(d) == "Ingress"]
assert len(ing) == 1, "sso render must have exactly one Ingress"
assert 'host: "dse.example.com"' in ing[0] and "secretName: dse-tls" in ing[0], "Ingress host/TLS"
svc_name = doc_name([d for d in sso_docs if doc_kind(d) == "Service"][0])
assert re.search(r"(?m)^\s+service:\s*\n\s+name:\s*" + re.escape(svc_name) + r"\s*$", ing[0]), (
    f"Ingress must target the server Service {svc_name}"
)

def env_block(doc: str, name: str) -> str:
    lines = doc.splitlines()
    for idx, line in enumerate(lines):
        m = re.match(r"^(\s*)-\s+name:\s*" + re.escape(name) + r"\s*$", line)
        if not m:
            continue
        indent = len(m.group(1))
        block = []
        for nxt in lines[idx + 1:]:
            if len(nxt) - len(nxt.lstrip(" ")) <= indent:
                break
            block.append(nxt)
        return "\n".join(block)
    return ""

def component(docs, comp):
    return [d for d in docs if doc_kind(d) == "Deployment" and f"app.kubernetes.io/component: {comp}" in d][0]

server = component(sso_docs, "server")
assert 'value: "https://dse.example.com"' in env_block(server, "DSE_PUBLIC_URL"), "DSE_PUBLIC_URL from ingress host + TLS"
assert env_block(server, "DSE_COOKIE_SECURE") == "", "cookieSecure empty: server derives it from the https public URL"
for name, value in [
    ("DSE_OIDC_ISSUER", '"https://sso.example.com/realms/corp"'),
    ("DSE_OIDC_CLIENT_ID", '"dse-console"'),
    ("DSE_OIDC_ROLE_MAP", '"/dse-admins=admin,/dse-viewers=viewer"'),
    ("DSE_OIDC_DISABLE_LOCAL_LOGIN", '"false"'),
]:
    assert f"value: {value}" in env_block(server, name), f"sso render {name}"
secret = env_block(server, "DSE_OIDC_CLIENT_SECRET")
assert "secretKeyRef:" in secret and "name: dse-oidc-client" in secret and "key: client_secret" in secret
assert not re.search(r"(?m)^\s+value:", secret), "OIDC client secret must only be a secretKeyRef"
sso_all = "\n".join(sso_docs)
assert sso_all.count("DSE_OIDC_CLIENT_SECRET") == 1, "client secret referenced once (server only)"
worker = component(sso_docs, "worker")
assert "DSE_OIDC" not in worker and "DSE_PUBLIC_URL" not in worker, "worker gets no console settings"

cookie_docs = split_docs(cookie_path.read_text())
cookie_server = component(cookie_docs, "server")
assert 'value: "https://dse.internal.example"' in env_block(cookie_server, "DSE_PUBLIC_URL")
assert 'value: "false"' in env_block(cookie_server, "DSE_COOKIE_SECURE"), "explicit cookieSecure"

# 6. Default renders carry none of the optional console settings.
for label, path in [("pg", pg_path), ("k8s", k8s_path), ("keda", keda_path), ("monitoring", mon_path)]:
    text = path.read_text()
    for needle in ("kind: Ingress", "DSE_PUBLIC_URL", "DSE_COOKIE_SECURE", "DSE_OIDC"):
        assert needle not in text, f"{label} default render must not contain {needle}"

print("[helm-check] ALL CHECKS PASSED (pg, k8s, keda, ingress + TLS + OIDC).")
PY
"${REPO_DIR}/scripts/alerts-check.sh"
