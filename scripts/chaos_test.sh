#!/usr/bin/env bash
# Chaos test against the running compose stack (`make docker-up`, run from
# the repo root via `make chaos`). A probe keeps sending real traffic
# (deposits + profile reads through the LB) while faults are injected one
# at a time; each fault has a success-rate budget. Then it checks the two
# invariants that matter most for a payments system:
#
#   1. money: every wallet balance equals the sum of its ledger - chaos
#      neither created nor destroyed a cent;
#   2. events: every ledger row written during the run reached analytics
#      via outbox -> Kafka -> consumer exactly once in effect (none lost,
#      duplicates deduped).
set -uo pipefail

BASE_URL="${BASE_URL:-http://localhost:8080}"
PASS=0
FAIL=0
pass() { PASS=$((PASS+1)); echo "  OK   $1"; }
fail() { FAIL=$((FAIL+1)); echo "  FAIL $1"; }

psql_q() { docker compose exec -T postgres psql -U postgres -d "$1" -tAc "$2"; }
jget() { python3 -c "import json,sys; print(json.load(sys.stdin)$1)"; }

wait_healthy() {
  # start, not up: up would recreate containers whose config came from
  # shell env (e.g. the raised rate limit of `make docker-up-highload`).
  docker compose start >/dev/null 2>&1
  for _ in $(seq 1 60); do
    curl -sf -m 2 "$BASE_URL/health" >/dev/null && break
    sleep 1
  done
  sleep 8 # let Consul health checks re-admit restarted replicas
}

# probe SECONDS OUTFILE: alternating deposit / profile read, one line per
# request with its HTTP code.
probe() {
  local end=$((SECONDS + $1)) i=0
  : >"$2"
  while [ $SECONDS -lt $end ]; do
    i=$((i + 1))
    if [ $((i % 2)) -eq 0 ]; then
      curl -s -o /dev/null -m 5 -w '%{http_code}\n' -X POST "$BASE_URL/api/v1/wallets/$WALLET_ID/deposit" \
        -H "$AUTH" -H 'Content-Type: application/json' -H "Idempotency-Key: chaos-$RUN-$i" \
        -d '{"amount_cents":1}' >>"$2"
    else
      curl -s -o /dev/null -m 5 -w '%{http_code}\n' "$BASE_URL/api/v1/users/me" -H "$AUTH" >>"$2"
    fi
  done
}

# fault NAME MIN_SUCCESS_PCT DURATION INJECT_CMD
fault() {
  local name="$1" budget="$2" dur="$3" inject="$4" out
  out=$(mktemp)
  probe "$dur" "$out" &
  local probe_pid=$!
  sleep 2
  eval "$inject" >/dev/null 2>&1
  wait "$probe_pid"
  local total ok rate
  total=$(wc -l <"$out")
  ok=$(grep -c '^200$' "$out")
  rate=$(python3 -c "print(round(100*$ok/max($total,1),2))")
  local summary="$name: $ok/$total ok (${rate}%, budget >= ${budget}%) codes: $(sort "$out" | uniq -c | tr -s ' ' | tr '\n' ' ')"
  python3 -c "import sys; sys.exit(0 if $rate >= $budget else 1)" && pass "$summary" || fail "$summary"
  rm -f "$out"
  wait_healthy
}

echo "=== chaos test against $BASE_URL ==="
RUN=$(date +%s)
EMAIL="chaos-$RUN@example.com"
curl -s -X POST "$BASE_URL/api/v1/auth/register" -H 'Content-Type: application/json' \
  -d "{\"name\":\"Chaos\",\"email\":\"$EMAIL\",\"password\":\"chaospass123\"}" >/dev/null
TOKEN=$(curl -s -X POST "$BASE_URL/api/v1/auth/login" -H 'Content-Type: application/json' \
  -d "{\"email\":\"$EMAIL\",\"password\":\"chaospass123\"}" | jget "['access_token']")
AUTH="Authorization: Bearer $TOKEN"
WALLET_ID=$(curl -s -X POST "$BASE_URL/api/v1/wallets" -H "$AUTH" -H 'Content-Type: application/json' \
  -d '{"currency":"USD"}' | jget "['id']")
[ -n "$WALLET_ID" ] || { echo "setup failed"; exit 1; }

LEDGER0=$(psql_q wallet_db "SELECT count(*) FROM wallet_transactions")
EVENTS0=$(psql_q analytics_db "SELECT count(*) FROM processed_events")

first() { docker compose ps -q "$1" | head -1; }

echo "--- faults (probe traffic runs through each) ---"
fault "baseline, no fault"                 99.9 10 "true"
fault "SIGKILL one wallet replica"         99   20 'docker kill "$(first wallet-service)"'
fault "SIGKILL one user replica"           99   20 'docker kill "$(first user-service)"'
fault "graceful stop of one gateway"       99   20 'docker stop -t 30 "$(first gateway-service)"'
fault "Redis down (limiter fails open)"    99   20 'docker compose stop redis'
fault "Kafka down (outbox buffers events)" 99   30 'docker compose stop kafka'
# A consumer's own database down for 12s while traffic keeps flowing: the
# consumer must retry in place, not skip and later commit past the failed
# events (which loses them - see pkg/eventbus). Checked by the events invariant.
analytics_db_outage() {
  psql_q postgres "ALTER DATABASE analytics_db ALLOW_CONNECTIONS false"
  psql_q postgres "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = 'analytics_db'"
  (sleep 12; psql_q postgres "ALTER DATABASE analytics_db ALLOW_CONNECTIONS true") &
}
fault "analytics DB down (consumer retries)" 99 25 'analytics_db_outage'
# Single Postgres, no replica: an outage of the source of truth is expected
# to fail writes. What's judged is that nothing is corrupted and the system
# recovers by itself once it is back.
fault "Postgres restart (no HA - recovery)" 50  30 'docker compose restart postgres'

echo "--- risk-service outage: fail open for small payments, closed for large ---"
withdraw_code() { # KEY AMOUNT
  curl -s -o /dev/null -m 10 -w '%{http_code}' -X POST "$BASE_URL/api/v1/wallets/$WALLET_ID/withdraw" -H "$AUTH" \
    -H 'Content-Type: application/json' -H "Idempotency-Key: chaos-$RUN-$1" -d "{\"amount_cents\":$2}"
}
curl -s -o /dev/null -X POST "$BASE_URL/api/v1/wallets/$WALLET_ID/deposit" -H "$AUTH" -H 'Content-Type: application/json' \
  -H "Idempotency-Key: chaos-$RUN-fund" -d '{"amount_cents":100000}'
docker compose stop risk-service >/dev/null 2>&1
sleep 8 # Consul marks the instances critical; wallet's resolver drops them
code=$(withdraw_code risk-down-small 500)
[ "$code" = "200" ] && pass "risk down: \$5 withdraw fails open (200)" || fail "risk down: \$5 withdraw got $code, want 200"
code=$(withdraw_code risk-down-large 50000)
[ "$code" = "503" ] && pass "risk down: \$500 withdraw fails closed (503)" || fail "risk down: \$500 withdraw got $code, want 503"
wait_healthy
code=$(withdraw_code risk-back 50000)
[ "$code" = "200" ] && pass "risk back: \$500 withdraw allowed again" || fail "risk back: \$500 withdraw got $code, want 200"

echo "--- payments-service down while the PSP delivers webhooks ---"
balance() { curl -s "$BASE_URL/api/v1/wallets/$WALLET_ID" -H "$AUTH" | jget "['balance_cents']"; }
B0=$(balance)
PIDS=""
for i in 1 2 3 4 5 6 7 8 9 10; do
  PIDS="$PIDS $(curl -s -X POST "$BASE_URL/api/v1/payments/topups" -H "$AUTH" -H 'Content-Type: application/json' \
    -H "Idempotency-Key: chaos-$RUN-pay-$i" -d "{\"wallet_id\":\"$WALLET_ID\",\"amount_cents\":100,\"card_token\":\"tok_visa\"}" | jget "['id']")"
done
docker compose stop payments-service >/dev/null 2>&1 # webhooks now fail; the PSP retries
sleep 10
wait_healthy
DONE=0
for _ in $(seq 1 60); do
  DONE=0
  for p in $PIDS; do
    [ "$(curl -s "$BASE_URL/api/v1/payments/$p" -H "$AUTH" | jget "['status']")" = "completed" ] && DONE=$((DONE + 1))
  done
  [ "$DONE" = 10 ] && break
  sleep 1
done
[ "$DONE" = 10 ] && pass "payments: 10/10 top-ups completed after the outage" || fail "payments: only $DONE/10 top-ups completed"
B1=$(balance)
[ $((B1 - B0)) = 1000 ] && pass "payments: wallet credited exactly once each (+1000)" || fail "payments: wallet changed by $((B1 - B0)), want +1000"

echo "--- wallet-service down when a failed payout must be reversed ---"
B0=$(balance)
PO=$(curl -s -X POST "$BASE_URL/api/v1/payouts" -H "$AUTH" -H 'Content-Type: application/json' \
  -H "Idempotency-Key: chaos-$RUN-po" -d "{\"wallet_id\":\"$WALLET_ID\",\"amount_cents\":700,\"destination\":\"tok_payout_fail\"}" | jget "['id']")
docker compose kill wallet-service >/dev/null 2>&1 # PSP's failure webhook lands in 1-2 s: refund cannot run
sleep 10
wait_healthy
for _ in $(seq 1 60); do
  [ "$(curl -s "$BASE_URL/api/v1/payouts/$PO" -H "$AUTH" | jget "['status']")" = "failed" ] && break
  sleep 1
done
B1=$(balance)
[ "$B1" = "$B0" ] && pass "payouts: debit reversed after wallet came back (balance restored)" \
  || fail "payouts: balance $B1, want $B0 (status $(curl -s "$BASE_URL/api/v1/payouts/$PO" -H "$AUTH" | jget "['status']"))"

echo "--- invariants ---"
MISMATCH=$(psql_q wallet_db "
  SELECT count(*) FROM wallets w
  LEFT JOIN (SELECT wallet_id, sum(CASE WHEN type IN ('deposit','transfer_in','exchange_in') THEN amount_cents ELSE -amount_cents END) s
             FROM wallet_transactions GROUP BY wallet_id) l ON l.wallet_id = w.id
  WHERE w.balance_cents <> coalesce(l.s, 0)")
[ "$MISMATCH" = "0" ] && pass "money: every balance equals its ledger sum" || fail "money: $MISMATCH wallets disagree with their ledger"

# Wait for the outbox to drain and consumers to catch up.
for _ in $(seq 1 90); do
  LEDGER1=$(psql_q wallet_db "SELECT count(*) FROM wallet_transactions")
  EVENTS1=$(psql_q analytics_db "SELECT count(*) FROM processed_events")
  PENDING=$(psql_q wallet_db "SELECT count(*) FROM outbox")
  # +1: the probe user's own user.registered event also lands in analytics
  [ "$PENDING" = "0" ] && [ $((EVENTS1 - EVENTS0)) -ge $((LEDGER1 - LEDGER0)) ] && break
  sleep 1
done
NEW_TX=$((LEDGER1 - LEDGER0))
NEW_EV=$((EVENTS1 - EVENTS0))
[ "$PENDING" = "0" ] && pass "outbox drained after Kafka came back" || fail "outbox still has $PENDING events"
[ "$NEW_EV" -ge "$NEW_TX" ] && pass "events: $NEW_TX ledger rows -> $NEW_EV analytics events (none lost)" \
  || fail "events: $NEW_TX ledger rows but only $NEW_EV analytics events - events were lost"

# Cross-service books after every fault: payments, payouts, fx vs ledger.
RECON=""
for _ in $(seq 1 30); do # in-flight records settle within the reconcilers' period
  RECON=$(curl -s -m 60 "$BASE_URL/api/v1/admin/recon" -H "X-Admin-Token: ${ADMIN_TOKEN:-dev-admin-token}")
  [ "$(echo "$RECON" | python3 -c "import json,sys; print(len(json.load(sys.stdin)['discrepancies']))" 2>/dev/null)" = "0" ] && break
  sleep 2
done
N=$(echo "$RECON" | python3 -c "import json,sys; print(len(json.load(sys.stdin)['discrepancies']))" 2>/dev/null)
[ "$N" = "0" ] && pass "recon: payments, payouts, fx and balances agree with the ledger" \
  || fail "recon: ${N:-?} discrepancies: $RECON"

echo "=== chaos results: $PASS passed, $FAIL failed ==="
[ "$FAIL" -eq 0 ]
