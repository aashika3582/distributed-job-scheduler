#!/bin/bash
# ============================================================================
# Quick test script — submits jobs and checks results
# Usage: ./scripts/test_submit.sh [API_URL]
# ============================================================================

API_URL="${1:-http://localhost:8080}"

echo "=== Health Check ==="
curl -s "$API_URL/health" | jq .

echo -e "\n=== Submitting 10 jobs ==="
JOB_IDS=()
for i in $(seq 1 10); do
  PAYLOAD=$(jq -n \
    --arg key "demo-$(date +%s)-$i" \
    --argjson ms $(( RANDOM % 2000 + 100 )) \
    '{
      idempotency_key: $key,
      payload: { action: "compute", duration_ms: $ms },
      queue: "default",
      priority: (1 + ($i % 10)),
      max_retries: 3
    }')

  RESP=$(curl -s -X POST "$API_URL/jobs" \
    -H "Content-Type: application/json" \
    -d "$PAYLOAD")

  JOB_ID=$(echo "$RESP" | jq -r '.id')
  STATUS=$(echo "$RESP" | jq -r '.status')
  echo "  Job $i: $JOB_ID (status: $STATUS)"
  JOB_IDS+=("$JOB_ID")
done

echo -e "\n=== Waiting 10 seconds for processing ==="
sleep 10

echo -e "\n=== Checking job statuses ==="
for JOB_ID in "${JOB_IDS[@]}"; do
  RESP=$(curl -s "$API_URL/jobs/$JOB_ID")
  STATUS=$(echo "$RESP" | jq -r '.status')
  RETRIES=$(echo "$RESP" | jq -r '.retry_count')
  echo "  $JOB_ID: status=$STATUS retries=$RETRIES"
done

echo -e "\n=== Queue Stats ==="
curl -s "$API_URL/queues" | jq .

echo -e "\n=== Active Workers ==="
curl -s "$API_URL/workers" | jq .

echo -e "\n=== DLQ ==="
curl -s "$API_URL/dlq" | jq .

echo -e "\n=== Job List (page 1) ==="
curl -s "$API_URL/jobs?page=1&page_size=5" | jq '.total_count, .jobs | length'
