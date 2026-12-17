#!/bin/sh
# One-shot bucket initializer for dse-s3 using chrislusf/seaweedfs:latest (weed shell).
set -eu

MASTER="${S3_MASTER_ADDR:-172.30.90.12:9333}"
FILER="${S3_FILER_ADDR:-172.30.90.12:8888}"
BUCKET="${DSE_S3_BUCKET:-dse-state}"

echo "[dse-s3-init] Waiting for SeaweedFS S3 & filer at ${FILER}..."
i=0
while [ "$i" -lt 30 ]; do
    if curl -sf "http://172.30.90.12:8333/readyz" >/dev/null 2>&1; then
        break
    fi
    i=$((i + 1))
    sleep 1
done

echo "[dse-s3-init] Ensuring S3 bucket '${BUCKET}' exists..."
printf 's3.bucket.create -name %s\ns3.bucket.list\n' "${BUCKET}" \
  | weed shell -master="${MASTER}" -filer="${FILER}"

echo "[dse-s3-init] Bucket '${BUCKET}' ready."
