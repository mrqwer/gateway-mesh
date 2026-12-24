#!/usr/bin/env bash
# Kill a Kafka broker under load (`make docker-up-kafka-ha`, then
# `make chaos-kafka`). With replication factor 3, min.insync.replicas=2 and
# acks=all producers, losing one broker must lose no acknowledged event:
#
#   every wallet ledger row written during the run (one event each) must
#   show up in the audit log, the outboxes must drain, consumer lag must
#   return to zero, and the books must still reconcile.
set -uo pipefail

# kafka-2 and kafka-3 exist only in the override file.
export COMPOSE_FILE=docker-compose.yml:docker-compose.kafka-ha.yml
BASE_URL="${BASE_URL:-http://localhost:8080}"
ADMIN_TOKEN="${ADMIN_API_TOKEN:-dev-admin-token}"
RPS="${RPS:-300}"
PASS=0
FAIL=0
pass() { PASS=$((PASS+1)); echo "  OK   $1"; }
fail() { FAIL=$((FAIL+1)); echo "  FAIL $1"; }
psql_q() { docker compose exec -T postgres psql -U postgres -d "$1" -tAc "$2"; }
topics() { docker compose exec -T kafka-3 /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka-3:9092 "$@"; }
lag() {
  docker compose exec -T kafka-3 /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka-3:9092 --group "$1" --describe 2>/dev/null |
    awk 'NR>2 && $6 ~ /^[0-9]+$/ {s+=$6} END {print s+0}'
}

if ! docker ps --format '{{.Names}}' | grep -q '^gateway-mesh-kafka-3$'; then
  echo "kafka-3 is not running: start the 3-broker cluster with make docker-up-kafka-ha"
  exit 1
fi

TMP=$(mktemp -d)
trap 'rm -rf "$TMP"' EXIT

echo "=== Kafka broker failure under load ==="
topics --describe --topic domain-events | sed -n '2,4p'
T0=$(psql_q wallet_db "SELECT now()")

echo "--- load: $RPS rps for 60s ---"
make -s load-test-highload TARGET_RPS="$RPS" DURATION=60s USERS=200 >$TMP/k6.log 2>&1 &
LOAD=$!
sleep 15

# Kill the broker leading partition 0 - the worst case for its producers.
LEADER=$(topics --describe --topic domain-events | awk '$0 ~ /Partition: 0\t/ || $0 ~ /Partition: 0 / {for (i=1;i<=NF;i++) if ($i=="Leader:") print $(i+1)}' | head -1)
VICTIM=$([ "$LEADER" = 1 ] && echo kafka || echo "kafka-$LEADER")
VICTIM="${KILL:-$VICTIM}" # KILL=kafka: the broker every client bootstraps from first
echo "--- killing $VICTIM (partition 0 leader: broker $LEADER) ---"
docker compose kill "$VICTIM"
sleep 12 # the controller fences a silent broker after broker.session.timeout.ms (9 s)
[ -z "$(docker compose ps -q --status running "$VICTIM")" ] && pass "$VICTIM is down" || fail "$VICTIM still running"
ALIVE=$([ "$VICTIM" = kafka-3 ] && echo kafka-2 || echo kafka-3)
AFTER=$(docker compose exec -T "$ALIVE" /opt/kafka/bin/kafka-topics.sh --bootstrap-server "$ALIVE":9092 --describe --topic domain-events)
echo "$AFTER" | sed -n '2,4p'
NEW=$(echo "$AFTER" | awk '{for (i=1;i<=NF;i++) if ($i=="Partition:" && $(i+1)=="0") p=1; if (p) for (i=1;i<=NF;i++) if ($i=="Leader:") {print $(i+1); exit}}')
VICTIM_ID=$([ "$VICTIM" = kafka ] && echo 1 || echo "${VICTIM#kafka-}")
[ "$NEW" != "$VICTIM_ID" ] && pass "no partition 0 leadership on the dead broker (leader $LEADER -> $NEW)" || fail "partition 0 still led by dead broker $VICTIM_ID"
sleep 12
echo "--- restarting $VICTIM ---"
docker compose start "$VICTIM"
wait "$LOAD"
grep -E "http_reqs|checks" $TMP/k6.log | head -2

echo "--- waiting for outboxes and consumers to drain ---"
for _ in $(seq 1 90); do
  left=0
  for db in wallet_db payments_db billing_db cards_db risk_db user_db; do
    n=$(psql_q "$db" "SELECT count(*) FROM outbox")
    left=$((left + n))
  done
  [ "$left" -eq 0 ] && [ "$(lag audit-service)" -eq 0 ] && break
  sleep 2
done
[ "$left" -eq 0 ] && pass "every outbox drained" || fail "outboxes still hold $left events"
for g in audit-service analytics-service notification-service; do
  l=$(lag "$g")
  [ "$l" -eq 0 ] && pass "$g caught up (lag 0)" || fail "$g lag $l"
done

# One event per ledger row except the receiving side of a transfer/exchange.
psql_q wallet_db "SELECT id FROM wallet_transactions WHERE created_at >= '$T0' AND type NOT IN ('transfer_in','exchange_in')" | sort >$TMP/ledger.txt
psql_q audit_db "SELECT (record::jsonb)->'data'->>'transaction_id' FROM audit_log
  WHERE (record::jsonb)->>'type' = 'wallet.transaction_completed' AND ((record::jsonb)->>'timestamp')::timestamptz >= '$T0'::timestamptz - interval '5 seconds'" | sort -u >$TMP/audit.txt
WRITTEN=$(wc -l <$TMP/ledger.txt)
MISSING=$(comm -23 $TMP/ledger.txt $TMP/audit.txt | wc -l)
echo "  ledger rows written during the run: $WRITTEN"
[ "$WRITTEN" -gt 1000 ] && pass "load actually ran ($WRITTEN money movements)" || fail "only $WRITTEN money movements"
[ "$MISSING" -eq 0 ] && pass "no event lost: all $WRITTEN reached the audit log" || fail "$MISSING of $WRITTEN events never reached audit"

RECON=$(curl -s "$BASE_URL/api/v1/admin/recon" -H "X-Admin-Token: $ADMIN_TOKEN")
N=$(echo "$RECON" | python3 -c "import json,sys; print(len(json.load(sys.stdin)['discrepancies']))")
[ "$N" -eq 0 ] && pass "books reconcile" || fail "recon found $N discrepancies"
UNDER=$(topics --describe --under-replicated-partitions --topic domain-events | wc -l)
[ "$UNDER" -eq 0 ] && pass "all partitions fully replicated again" || fail "$UNDER partitions under-replicated"

echo "=== results: $PASS passed, $FAIL failed ==="
[ "$FAIL" -eq 0 ]
