#!/bin/sh
# One-shot (service catalog-bootstrap, image curlimages/curl):
# accepts Lakekeeper's terms once, then creates the "lakehouse" warehouse on MinIO.
# Safe to run again: an existing bootstrap or warehouse is reported and ignored.
set -eu
L=http://lakekeeper:8181

code=$(curl -s -o /tmp/boot -w "%{http_code}" -X POST "$L/management/v1/bootstrap" \
  -H "Content-Type: application/json" -d '{"accept-terms-of-use": true}')
echo "bootstrap: HTTP $code"; cat /tmp/boot; echo

cat > /tmp/warehouse.json <<EOF
{
  "warehouse-name": "lakehouse",
  "project-id": "00000000-0000-0000-0000-000000000000",
  "storage-profile": {
    "type": "s3",
    "bucket": "lakehouse",
    "key-prefix": "warehouse",
    "endpoint": "http://minio-lb:9000",
    "region": "local-01",
    "path-style-access": true,
    "flavor": "minio",
    "sts-enabled": false
  },
  "storage-credential": {
    "type": "s3",
    "credential-type": "access-key",
    "aws-access-key-id": "${MINIO_ROOT_USER}",
    "aws-secret-access-key": "${MINIO_ROOT_PASSWORD}"
  }
}
EOF

code=$(curl -s -o /tmp/wh -w "%{http_code}" -X POST "$L/management/v1/warehouse" \
  -H "Content-Type: application/json" --data @/tmp/warehouse.json)
echo "warehouse: HTTP $code"; cat /tmp/wh; echo
case "$code" in
  2*|409) echo "catalog ready" ;;
  *) if grep -qi "already exists" /tmp/wh; then echo "catalog ready (warehouse existed)"; else exit 1; fi ;;
esac
