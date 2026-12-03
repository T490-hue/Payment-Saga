#!/usr/bin/env bash
# demo-recovery.sh - kill the orchestrator after the wallet hold, restart it,
# and prove the transfer finishes with exactly ONE debit.
set -euo pipefail

BASE=${BASE_URL:-http://localhost:8090}
WALLET=${WALLET_URL:-http://localhost:8081}
TOKEN=${INTERNAL_TOKEN:-dev-internal-token}
KEY="recovery-demo-$(date +%s)"
BODY='{"from_account_id":"alice","to_account_id":"bob","amount_cents":1000,"currency":"USD"}'

post()  { curl -s -X POST "$BASE/v1/transfers" -H "Content-Type: application/json" -H "Idempotency-Key: $KEY" -d "$BODY" --max-time 5; }
total() { curl -sf "$WALLET/v1/accounts/$1" -H "X-Internal-Token: $TOKEN" | jq '.available_cents + .reserved_cents'; }
wait_health() { for _ in $(seq 1 30); do curl -sf "$BASE/health" >/dev/null 2>&1 && return; sleep 1; done; echo "orchestrator did not come up"; exit 1; }

echo "=== Crash Recovery Demo (key: $KEY) ==="
BEFORE=$(total alice)
echo "alice total before: $BEFORE"

echo "1. Start orchestrator with PAUSE_AFTER=reserved (stalls right after the wallet hold)..."
PAUSE_AFTER=reserved docker compose up -d --force-recreate orchestrator >/dev/null 2>&1
wait_health

echo "2. Send the transfer in the background; it will stall at 'reserved'..."
curl -s -X POST "$BASE/v1/transfers" -H "Content-Type: application/json" -H "Idempotency-Key: $KEY" -d "$BODY" --max-time 40 >/dev/null 2>&1 &
BG=$!
sleep 2
HOLDS=$(curl -sf "$WALLET/v1/audit" -H "X-Internal-Token: $TOKEN" | jq .pending_reservations)
echo "   pending holds in wallet: $HOLDS (alice's money is held, Bob has not received it)"

echo "3. Killing orchestrator (simulated crash)..."
docker compose kill orchestrator >/dev/null 2>&1
wait $BG 2>/dev/null || true

echo "4. Restarting orchestrator (no pause)..."
PAUSE_AFTER= docker compose up -d --force-recreate orchestrator >/dev/null 2>&1
wait_health

echo "5. Replaying the SAME idempotency key until the recovery worker finishes the saga (max ~60s)..."
STATUS=""
for i in $(seq 1 30); do
  R=$(post || true)
  STATUS=$(echo "$R" | jq -r '.status // empty' 2>/dev/null || true)
  echo "   attempt $i: status=${STATUS:-none}"
  [ "$STATUS" = "committed" ] && break
  sleep 2
done
echo "$R" | jq .

AFTER=$(total alice)
echo "alice total after: $AFTER  (expected $((BEFORE-1000)))"
if [ "$STATUS" = "committed" ] && [ "$AFTER" -eq $((BEFORE-1000)) ]; then
  echo "PASS: saga committed exactly once after crash recovery"
else
  echo "FAIL: status=$STATUS, alice moved by $((BEFORE-AFTER)) cents"
  exit 1
fi
