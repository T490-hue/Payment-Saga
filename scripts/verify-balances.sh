#!/usr/bin/env bash
# verify-balances.sh - checks three invariants on the wallet:
#   1. total (available + reserved) == seed total        (no money created/destroyed)
#   2. accounts.reserved_cents == sum of PENDING holds    (books agree with each other)
#   3. no pending holds once the system is idle           (no leaked holds)
# Check 1 alone is NOT enough: a hold stuck forever still sums to the same total.
set -euo pipefail

WALLET=${WALLET_URL:-http://localhost:8081}
TOKEN=${INTERNAL_TOKEN:-dev-internal-token}
SEED_TOTAL=16000000   # must match scripts/schema.sql
audit() { curl -sf "$WALLET/v1/audit" -H "X-Internal-Token: $TOKEN"; }

echo "Waiting for in-flight sagas to drain (max 60s)..."
for _ in $(seq 1 30); do
  [ "$(audit | jq .pending_reservations)" -eq 0 ] && break
  sleep 2
done

echo ""
echo "========================================"
echo "  Wallet invariants"
echo "========================================"
printf "  %-8s %14s %14s %14s\n" Account Available Reserved Total
for acc in alice bob carol fraud; do
  R=$(curl -sf "$WALLET/v1/accounts/$acc" -H "X-Internal-Token: $TOKEN")
  A=$(echo "$R" | jq .available_cents); V=$(echo "$R" | jq .reserved_cents)
  printf "  %-8s %14d %14d %14d\n" "$acc" "$A" "$V" $((A+V))
done

A=$(audit)
TOTAL=$(echo "$A" | jq .total_cents)
RESV=$(echo "$A" | jq .reserved_cents)
PEND_AMT=$(echo "$A" | jq .pending_reservations_cents)
PEND_CNT=$(echo "$A" | jq .pending_reservations)
echo ""
FAIL=0
[ "$TOTAL" -eq "$SEED_TOTAL" ] && echo "  PASS 1: total $TOTAL == seed $SEED_TOTAL" || { echo "  FAIL 1: total $TOTAL != seed $SEED_TOTAL"; FAIL=1; }
[ "$RESV" -eq "$PEND_AMT" ]   && echo "  PASS 2: reserved $RESV == pending holds $PEND_AMT" || { echo "  FAIL 2: reserved $RESV != pending holds $PEND_AMT"; FAIL=1; }
[ "$PEND_CNT" -eq 0 ]         && echo "  PASS 3: no leaked holds" || { echo "  FAIL 3: $PEND_CNT hold(s) still pending (${PEND_AMT} cents)"; FAIL=1; }
echo "========================================"
exit $FAIL
