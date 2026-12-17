#!/bin/sh
# Entrypoint wrapper for dse-s3 (chrislusf/seaweedfs:latest) in S3 gateway mode.
# Generates static dev S3 credentials from DSE_S3_ACCESS_KEY / DSE_S3_SECRET_KEY.
set -eu

ACCESS_KEY="${DSE_S3_ACCESS_KEY:-dseadmin}"
SECRET_KEY="${DSE_S3_SECRET_KEY:-dse_s3_secret_key}"

cat > /tmp/s3.json <<EOF
{
  "identities": [
    {
      "name": "dse-dev-admin",
      "credentials": [
        {
          "accessKey": "${ACCESS_KEY}",
          "secretKey": "${SECRET_KEY}"
        }
      ],
      "actions": [
        "Admin",
        "Read",
        "List",
        "Tagging",
        "Write"
      ]
    }
  ]
}
EOF

exec weed server \
  -dir=/data \
  -ip=172.30.90.12 \
  -ip.bind=0.0.0.0 \
  -master.port=9333 \
  -volume.port=8080 \
  -volume.max=100 \
  -filer=true \
  -filer.port=8888 \
  -s3=true \
  -s3.port=8333 \
  -s3.config=/tmp/s3.json \
  -s3.port.iceberg=0 \
  -s3.port.lance=0
