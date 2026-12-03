#!/usr/bin/env bash
# run-all-tests.sh - end-to-end suite against the running stack.
# Requires: docker compose up -d --build, curl, jq. k6 is optional (load test).
set -uo pipefail

BASE=${BASE_URL:-http://localhost:8090}
NOTIF=${NOTIF_URL:-http://localhost:8083}
TOKEN=${INTERNAL_TOKEN:-dev-internal-token}
MGMT=http://localhost:15672
DIR="$(cd "$(dirname "$0")" && pwd)"
PASS=0; FAIL=0
ok()   { echo "  PASS  $*"; PASS=$((PASS+1)); }
fail() { echo "  FAIL  $*"; FAIL=$((FAIL+1)); }
h()    { echo ""; echo "-- $* --"; }

for tool in curl jq docker; do command -v $tool >/dev/null || { echo "$tool is required"; exit 2; }; done

CODE_FILE=$(mktemp)
post() {
  local out; out=$(curl -s -w '\n%{http_code}' -X POST "$BASE/v1/transfers" \
    -H "Content-Type: application/json" -H "Idempotency-Key: $1" -d "$2" --max-time 30)
  echo "$out" | tail -n1 > "$CODE_FILE"
  echo "$out" | sed '$d'
}
code() { cat "$CODE_FILE"; }
transfer() { echo "{\"from_account_id\":\"$1\",\"to_account_id\":\"$2\",\"amount_cents\":$3,\"currency\":\"USD\"}"; }
TS=$(date +%s)

h "0. Wait for stack"
for _ in $(seq 1 30); do curl -sf "$BASE/health" >/dev/null 2>&1 && break; sleep 2; done
curl -sf "$BASE/health" >/dev/null || { echo "stack not up"; exit 1; }

h "1. Happy path"
R=$(post "t-happy-$TS" "$(transfer alice bob 500)"); echo "  $R"
[ "$(echo "$R" | jq -r .status)" = committed ] && [ "$(code)" = 201 ] && ok "committed, 201" || fail "got $(echo "$R" | jq -r .status) / $(code)"

h "2. Risk decline - amount over 1,000,000 cents"
R=$(post "t-risk-$TS" "$(transfer alice bob 1500000)")
[ "$(echo "$R" | jq -r .status)" = compensated ] && ok "compensated (hold released)" || fail "got $(echo "$R" | jq -r .status)"

h "3. Risk decline - fraud recipient"
R=$(post "t-fraud-$TS" "$(transfer alice fraud 500)")
[ "$(echo "$R" | jq -r .status)" = compensated ] && ok "compensated" || fail "got $(echo "$R" | jq -r .status)"

h "4. Insufficient funds"
START=$(date +%s)
R=$(post "t-insuf-$TS" "$(transfer carol bob 9999999)")
ELAPSED=$(( $(date +%s) - START ))
[ "$(echo "$R" | jq -r .status)" = failed ] && ok "failed (no hold placed), answered in ${ELAPSED}s" || fail "got $(echo "$R" | jq -r .status)"

h "5. Unknown destination account is rejected (money must not vanish)"
R=$(post "t-nodest-$TS" "$(transfer alice nobody 100)")
[ "$(echo "$R" | jq -r .status)" = failed ] && ok "failed" || fail "got $(echo "$R" | jq -r .status)"

h "6. Idempotency - same key twice, one debit"
KEY="t-idem-$TS"; B=$(transfer alice bob 200)
R1=$(post "$KEY" "$B"); C1=$(code)
R2=$(post "$KEY" "$B"); C2=$(code)
ID1=$(echo "$R1" | jq -r .id); ID2=$(echo "$R2" | jq -r .id)
[ "$ID1" = "$ID2" ] && [ "$C1" = 201 ] && [ "$C2" = 200 ] && ok "same saga $ID1 (201 then 200)" || fail "ids $ID1 / $ID2, codes $C1 / $C2"

h "7. Idempotency - same key, DIFFERENT body is rejected"
R=$(post "$KEY" "$(transfer alice bob 999)")
[ "$(code)" = 422 ] && ok "422 key reuse rejected" || fail "expected 422, got $(code)"

h "8. Concurrent duplicates - 20 parallel requests, one key"
KEY="t-race-$TS"; B=$(transfer alice bob 100); TMP=$(mktemp -d)
for i in $(seq 1 20); do
  ( curl -s -X POST "$BASE/v1/transfers" -H "Content-Type: application/json" -H "Idempotency-Key: $KEY" -d "$B" --max-time 30 | jq -r .id > "$TMP/$i" ) &
done; wait
UNIQ=$(cat "$TMP"/* | sort -u | grep -vc '^null$' || true); rm -rf "$TMP"
[ "$UNIQ" = 1 ] && ok "all 20 responses refer to ONE saga" || fail "$UNIQ distinct saga ids"

h "9. Crash recovery"
bash "$DIR/demo-recovery.sh" && ok "crash recovery: exactly one debit" || fail "crash recovery"

h "10. Notification outage does not affect the wallet, and the event is delivered later"
docker compose stop notification >/dev/null 2>&1
R=$(post "t-notif-$TS" "$(transfer alice bob 100)"); SID=$(echo "$R" | jq -r .id)
[ "$(echo "$R" | jq -r .status)" = committed ] && ok "committed with notification service DOWN" || fail "not committed"
docker compose start notification >/dev/null 2>&1
DELIVERED=no
for _ in $(seq 1 30); do
  curl -sf "$NOTIF/v1/notifications/$SID" -H "X-Internal-Token: $TOKEN" >/dev/null 2>&1 && { DELIVERED=yes; break; }; sleep 1
done
[ "$DELIVERED" = yes ] && ok "event delivered after notification came back" || fail "event not delivered in 30s"

h "11. Dead-letter queue - a poison message lands in the DLQ after retries"
dlq() { curl -s -u guest:guest "$MGMT/api/queues/%2F/notification.transfer.dlq" | jq '.messages // 0'; }
BEFORE=$(dlq)
curl -s -u guest:guest -X POST "$MGMT/api/exchanges/%2F/payments/publish" -H 'content-type: application/json' \
  -d '{"properties":{"delivery_mode":2},"routing_key":"transfer.committed","payload":"not-json","payload_encoding":"string"}' >/dev/null
GOT=no
for _ in $(seq 1 30); do [ "$(dlq)" -gt "$BEFORE" ] && { GOT=yes; break; }; sleep 1; done
[ "$GOT" = yes ] && ok "poison message dead-lettered (DLQ $BEFORE -> $(dlq))" || fail "DLQ did not grow"

h "12. Load test"
if command -v k6 >/dev/null 2>&1; then k6 run "$DIR/load-test.js" && ok "k6 thresholds met" || fail "k6 thresholds"; else echo "  k6 not installed - skipped (https://k6.io)"; fi

h "13. Wallet invariants"
bash "$DIR/verify-balances.sh" && ok "invariants hold" || fail "invariants violated"

echo ""; echo "======================================="
echo "  PASSED: $PASS   FAILED: $FAIL"
echo "======================================="
[ "$FAIL" -eq 0 ]
