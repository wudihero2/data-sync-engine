#!/usr/bin/env bash
# Render locally. No cluster or running Prometheus server is needed.
set -euo pipefail
repo="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
chart="$repo/deploy/helm/dse"
image=prom/prometheus:v3.5.0
tmp="$(mktemp -d "$repo/.alerts-check.XXXXXXXX")"
cleanup() {
    rm -rf "$tmp"
    if [[ $pulled == yes ]]; then
        docker image rm "$image"
    fi
}
pulled=no
trap cleanup EXIT
if ! docker image inspect "$image" >/dev/null 2>&1; then
    docker pull "$image"
    pulled=yes
fi

# Mount only the extracted rules and test files, read-only for the container user.
umask 022
chmod 755 "$tmp"
cp "$chart"/tests/alerts/*.yaml "$tmp/"
chmod 644 "$tmp"/*.yaml
promtool() {
    docker run --rm --network none --memory 512m --entrypoint /bin/promtool \
        -v "$tmp:/rules:ro" -w /rules "$image" "$@"
}

for mode in pg k8s; do
    echo "[alerts-check] $mode"
    helm template dse "$chart" -n dse --show-only templates/prometheusrule.yaml \
        --set monitoring.prometheusRule.enabled=true --set coordination.mode="$mode" \
        --set coordination.k8s.rpcSecret.existingSecret=dse-rpc-secret |
        sed -n '/^spec:$/,$ { /^spec:$/d; s/^  //; p; }' > "$tmp/rules.yaml"
    grep -q '^groups:' "$tmp/rules.yaml"
    promtool check rules rules.yaml
    tests=(common.yaml)
    if [[ $mode == k8s ]]; then
        tests+=(leader.yaml)
    elif grep -q 'alert: DseLeaderMissing' "$tmp/rules.yaml"; then
        echo 'Unexpected leader alert in pg mode' >&2
        exit 1
    fi
    promtool test rules "${tests[@]}"
done
