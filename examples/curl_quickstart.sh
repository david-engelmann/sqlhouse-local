#!/usr/bin/env bash
set -euo pipefail

ENDPOINT="${SQLHOUSE_ENDPOINT:-http://127.0.0.1:8086}"
WAREHOUSE_ID="${SQLHOUSE_WAREHOUSE_ID:-local-wh-0001}"

TOKEN="$(curl -sf -X POST "${ENDPOINT}/oidc/v1/token" \
  -H 'Content-Type: application/x-www-form-urlencoded' \
  -d 'grant_type=client_credentials&client_id=sqlhouse-admin&client_secret=local-admin-dev-secret' \
  | jq -r '.access_token')"

echo "==> Running Pipe SQL query against ${ENDPOINT}"
curl -sf -X POST "${ENDPOINT}/api/2.0/sql/statements" \
  -H "Authorization: Bearer ${TOKEN}" \
  -H 'Content-Type: application/json' \
  -d "{
    \"warehouse_id\": \"${WAREHOUSE_ID}\",
    \"catalog\": \"workspace\",
    \"schema\": \"default\",
    \"statement\": \"FROM workspace.default.sample_events |> WHERE id >= 2 |> SELECT id, name |> ORDER BY id\",
    \"disposition\": \"INLINE\",
    \"format\": \"JSON_ARRAY\",
    \"wait_timeout\": \"30s\"
  }" | jq .

echo "==> Uploading and reading a UC Volume file"
curl -sf -X PUT "${ENDPOINT}/api/2.0/fs/files/Volumes/workspace/default/sample_vol/hello.txt?overwrite=true" \
  -H "Authorization: Bearer ${TOKEN}" \
  --data-binary 'hello from curl'
curl -sf "${ENDPOINT}/api/2.0/fs/files/Volumes/workspace/default/sample_vol/hello.txt" \
  -H "Authorization: Bearer ${TOKEN}"
echo
