#!/usr/bin/env bash
# End-to-end smoke test against a running `docker compose up` stack.
# Exercises every gateway endpoint through a real user journey: register,
# login, wallet lifecycle (deposit/withdraw/transfer with idempotency and
# authorization checks), billing (invoice + saga-style payment against the
# wallet), and the async event-driven side (notifications + analytics
# populated via Kafka). Fails fast and loud - this is meant to catch the
# same class of bug a human clicking through the API by hand would catch,
# automatically and repeatably.
set -euo pipefail

BASE_URL="${BASE_URL:-http://localhost:8080}"
PASS=0
FAIL=0

pass() { PASS=$((PASS+1)); echo "  OK  $1"; }
fail() { FAIL=$((FAIL+1)); echo "  FAIL $1"; }

assert_eq() {
  local desc="$1" expected="$2" actual="$3"
  if [ "$expected" = "$actual" ]; then pass "$desc"; else fail "$desc (expected '$expected', got '$actual')"; fi
}

jget() { python3 -c "import json,sys; d=json.load(sys.stdin); print(d$1)"; }
jcount() { python3 -c "import json,sys; d=json.load(sys.stdin); print(len(d$1))"; }

echo "=== gateway-mesh smoke test against $BASE_URL ==="

echo "--- health ---"
STATUS=$(curl -s "$BASE_URL/health" | jget "['status']")
assert_eq "gateway /health" "OK" "$STATUS"

echo "--- auth ---"
EMAIL="smoketest-$RANDOM@example.com"
REG=$(curl -s -X POST "$BASE_URL/api/v1/auth/register" -H 'Content-Type: application/json' \
  -d "{\"name\":\"Smoke Test\",\"email\":\"$EMAIL\",\"password\":\"smoketestpass1\"}")
USER_ID=$(echo "$REG" | jget "['user_id']")
[ -n "$USER_ID" ] && pass "register returns user_id" || fail "register returns user_id"

DUP_CODE=$(curl -s -o /dev/null -w "%{http_code}" -X POST "$BASE_URL/api/v1/auth/register" -H 'Content-Type: application/json' \
  -d "{\"name\":\"Smoke Test\",\"email\":\"$EMAIL\",\"password\":\"smoketestpass1\"}")
assert_eq "duplicate register rejected" "409" "$DUP_CODE"

LOGIN=$(curl -s -X POST "$BASE_URL/api/v1/auth/login" -H 'Content-Type: application/json' \
  -d "{\"email\":\"$EMAIL\",\"password\":\"smoketestpass1\"}")
TOKEN=$(echo "$LOGIN" | jget "['access_token']")
REFRESH=$(echo "$LOGIN" | jget "['refresh_token']")
[ -n "$TOKEN" ] && pass "login returns access_token" || fail "login returns access_token"

BAD_LOGIN_CODE=$(curl -s -o /dev/null -w "%{http_code}" -X POST "$BASE_URL/api/v1/auth/login" -H 'Content-Type: application/json' \
  -d "{\"email\":\"$EMAIL\",\"password\":\"wrongpassword\"}")
assert_eq "wrong password rejected" "401" "$BAD_LOGIN_CODE"

REFRESH_RESP=$(curl -s -X POST "$BASE_URL/api/v1/auth/refresh" -H 'Content-Type: application/json' -d "{\"refresh_token\":\"$REFRESH\"}")
NEW_TOKEN=$(echo "$REFRESH_RESP" | jget "['access_token']")
[ -n "$NEW_TOKEN" ] && pass "refresh returns new access_token" || fail "refresh returns new access_token"

AUTH="Authorization: Bearer $TOKEN"

echo "--- profile ---"
ME=$(curl -s "$BASE_URL/api/v1/users/me" -H "$AUTH")
assert_eq "GET /users/me returns own email" "$EMAIL" "$(echo "$ME" | jget "['email']")"

NOAUTH_CODE=$(curl -s -o /dev/null -w "%{http_code}" "$BASE_URL/api/v1/users/me")
assert_eq "unauthenticated request rejected" "401" "$NOAUTH_CODE"

echo "--- wallet ---"
WALLET=$(curl -s -X POST "$BASE_URL/api/v1/wallets" -H "$AUTH" -H 'Content-Type: application/json' -d '{"currency":"USD"}')
WALLET_ID=$(echo "$WALLET" | jget "['id']")
[ -n "$WALLET_ID" ] && pass "create wallet" || fail "create wallet"

DEP1=$(curl -s -X POST "$BASE_URL/api/v1/wallets/$WALLET_ID/deposit" -H "$AUTH" -H 'Content-Type: application/json' -H "Idempotency-Key: smoke-dep-1" -d '{"amount_cents":5000}')
assert_eq "deposit 5000" "5000" "$(echo "$DEP1" | jget "['new_balance_cents']")"

DEP1_REPLAY=$(curl -s -X POST "$BASE_URL/api/v1/wallets/$WALLET_ID/deposit" -H "$AUTH" -H 'Content-Type: application/json' -H "Idempotency-Key: smoke-dep-1" -d '{"amount_cents":5000}')
assert_eq "replayed deposit is idempotent (same tx id)" "$(echo "$DEP1" | jget "['transaction_id']")" "$(echo "$DEP1_REPLAY" | jget "['transaction_id']")"

WD_CODE=$(curl -s -o /dev/null -w "%{http_code}" -X POST "$BASE_URL/api/v1/wallets/$WALLET_ID/withdraw" -H "$AUTH" -H 'Content-Type: application/json' -H "Idempotency-Key: smoke-wd-toomuch" -d '{"amount_cents":999999}')
assert_eq "over-withdraw rejected (409)" "409" "$WD_CODE"

# same user already has a USD wallet, so a second one should conflict
WALLET2_CODE=$(curl -s -o /dev/null -w "%{http_code}" -X POST "$BASE_URL/api/v1/wallets" -H "$AUTH" -H 'Content-Type: application/json' -d '{"currency":"USD"}')
assert_eq "second wallet for same user+currency conflicts" "409" "$WALLET2_CODE"

echo "--- billing ---"
INVOICE=$(curl -s -X POST "$BASE_URL/api/v1/billing/invoices" -H "$AUTH" -H 'Content-Type: application/json' -d '{"amount_cents":1200,"currency":"USD","description":"smoke test invoice"}')
INVOICE_ID=$(echo "$INVOICE" | jget "['id']")
assert_eq "invoice starts open" "open" "$(echo "$INVOICE" | jget "['status']")"

PAID=$(curl -s -X POST "$BASE_URL/api/v1/billing/invoices/$INVOICE_ID/pay" -H "$AUTH" -H 'Content-Type: application/json' -H "Idempotency-Key: smoke-pay-1" -d "{\"wallet_id\":\"$WALLET_ID\"}")
assert_eq "invoice paid" "paid" "$(echo "$PAID" | jget "['status']")"

BALANCE_AFTER=$(curl -s "$BASE_URL/api/v1/wallets/$WALLET_ID" -H "$AUTH" | jget "['balance_cents']")
assert_eq "wallet debited by invoice amount" "3800" "$BALANCE_AFTER"

echo "--- risk: fraud checks on outgoing money ---"
ADMIN_TOKEN="${ADMIN_TOKEN:-dev-admin-token}"
wd() { # wd KEY AMOUNT -> http code
  curl -s -o /dev/null -w "%{http_code}" -X POST "$BASE_URL/api/v1/wallets/$WALLET_ID/withdraw" -H "$AUTH" \
    -H 'Content-Type: application/json' -H "Idempotency-Key: $1" -d "{\"amount_cents\":$2}"
}
curl -s -o /dev/null -X POST "$BASE_URL/api/v1/wallets/$WALLET_ID/deposit" -H "$AUTH" -H 'Content-Type: application/json' \
  -H "Idempotency-Key: smoke-dep-big" -d '{"amount_cents":2000000}'
assert_eq "withdraw above single-payment limit declined" "403" "$(wd smoke-wd-big 1500000)"
assert_eq "retried declined withdraw gets the same answer" "403" "$(wd smoke-wd-big 1500000)"
DECISIONS=$(curl -s "$BASE_URL/api/v1/risk/decisions" -H "$AUTH")
assert_eq "one decision recorded despite the retry" "1" "$(echo "$DECISIONS" | jcount "['decisions']")"
assert_eq "decision reason" "amount_limit" "$(echo "$DECISIONS" | jget "['decisions'][0]['reason']")"
assert_eq "normal withdraw still allowed" "200" "$(wd smoke-wd-small 100)"

assert_eq "admin route without token rejected" "403" "$(curl -s -o /dev/null -w "%{http_code}" -X POST "$BASE_URL/api/v1/admin/risk/blocks" \
  -H 'Content-Type: application/json' -d "{\"user_id\":\"$USER_ID\",\"reason\":\"smoke\"}")"
assert_eq "admin blocks user" "200" "$(curl -s -o /dev/null -w "%{http_code}" -X POST "$BASE_URL/api/v1/admin/risk/blocks" \
  -H "X-Admin-Token: $ADMIN_TOKEN" -H 'Content-Type: application/json' -d "{\"user_id\":\"$USER_ID\",\"reason\":\"smoke test\"}")"
assert_eq "blocked user cannot withdraw" "403" "$(wd smoke-wd-blocked 100)"
assert_eq "admin unblocks user" "200" "$(curl -s -o /dev/null -w "%{http_code}" -X DELETE "$BASE_URL/api/v1/admin/risk/blocks/$USER_ID" \
  -H "X-Admin-Token: $ADMIN_TOKEN")"
assert_eq "unblocked user can withdraw again" "200" "$(wd smoke-wd-unblocked 100)"

echo "--- payments: card top-up through the PSP ---"
balance() { curl -s "$BASE_URL/api/v1/wallets/$WALLET_ID" -H "$AUTH" | jget "['balance_cents']"; }
topup() { # KEY AMOUNT CARD -> json
  curl -s -X POST "$BASE_URL/api/v1/payments/topups" -H "$AUTH" -H 'Content-Type: application/json' \
    -H "Idempotency-Key: $1" -d "{\"wallet_id\":\"$WALLET_ID\",\"amount_cents\":$2,\"card_token\":\"$3\"}"
}
wait_payment() { # ID MAX_SECONDS -> final status
  local st=""
  for _ in $(seq 1 $(( $2 * 2 ))); do
    st=$(curl -s "$BASE_URL/api/v1/payments/$1" -H "$AUTH" | jget "['status']")
    case "$st" in completed|failed|review) break ;; esac
    sleep 0.5
  done
  echo "$st"
}
B0=$(balance)
P1=$(topup smoke-pay-1 2500 tok_visa | jget "['id']")
assert_eq "top-up replay returns the same payment" "$P1" "$(topup smoke-pay-1 2500 tok_visa | jget "['id']")"
assert_eq "top-up completes via signed webhook" "completed" "$(wait_payment "$P1" 10)"
P2=$(topup smoke-pay-2 700 tok_decline | jget "['id']")
assert_eq "declined card fails the top-up" "failed" "$(wait_payment "$P2" 10)"
P3=$(topup smoke-pay-3 300 tok_nowebhook | jget "['id']")
assert_eq "lost webhook settled by the reconciler" "completed" "$(wait_payment "$P3" 30)"
for i in 1 2 3 4 5; do topup "smoke-pay-many-$i" 100 tok_visa >/dev/null; done
sleep 3
# 2500 + 300 + 5x100; the PSP duplicates ~20% of webhooks, none may double-credit
assert_eq "wallet credited exactly once per top-up" "$((B0 + 3300))" "$(balance)"
assert_eq "payments listed for the caller" "8" "$(curl -s "$BASE_URL/api/v1/payments" -H "$AUTH" | jcount "['payments']")"

echo "--- payouts: wallet -> card, reversed if the PSP fails ---"
payout() { # KEY AMOUNT DEST -> json
  curl -s -X POST "$BASE_URL/api/v1/payouts" -H "$AUTH" -H 'Content-Type: application/json' \
    -H "Idempotency-Key: $1" -d "{\"wallet_id\":\"$WALLET_ID\",\"amount_cents\":$2,\"destination\":\"$3\"}"
}
wait_payout() { # ID MAX_SECONDS -> final status
  local st=""
  for _ in $(seq 1 $(( $2 * 2 ))); do
    st=$(curl -s "$BASE_URL/api/v1/payouts/$1" -H "$AUTH" | jget "['status']")
    case "$st" in completed|failed) break ;; esac
    sleep 0.5
  done
  echo "$st"
}
B0=$(balance)
O1=$(payout smoke-po-1 400 tok_visa | jget "['id']")
assert_eq "payout completes" "completed" "$(wait_payout "$O1" 10)"
assert_eq "payout debited the wallet" "$((B0 - 400))" "$(balance)"
O2=$(payout smoke-po-2 500 tok_payout_fail | jget "['id']")
assert_eq "PSP-failed payout ends failed" "failed" "$(wait_payout "$O2" 10)"
assert_eq "failed payout reason" "destination_closed" "$(curl -s "$BASE_URL/api/v1/payouts/$O2" -H "$AUTH" | jget "['failure_reason']")"
assert_eq "failed payout refunded (compensation)" "$((B0 - 400))" "$(balance)"
O3=$(payout smoke-po-3 999999999 tok_visa)
assert_eq "payout above the risk limit declined (payouts are risk-checked)" "failed declined_by_risk" "$(echo "$O3" | jget "['status']") $(echo "$O3" | jget "['failure_reason']")"
assert_eq "declined payout moved no money" "$((B0 - 400))" "$(balance)"

echo "--- fx: multi-currency wallets ---"
KZT_WALLET=$(curl -s -X POST "$BASE_URL/api/v1/wallets" -H "$AUTH" -H 'Content-Type: application/json' -d '{"currency":"KZT"}' | jget "['id']")
assert_eq "transfer across currencies refused (no silent 1:1)" "409" "$(curl -s -o /dev/null -w "%{http_code}" -X POST "$BASE_URL/api/v1/wallets/$WALLET_ID/transfer" \
  -H "$AUTH" -H 'Content-Type: application/json' -d "{\"to_wallet_id\":\"$KZT_WALLET\",\"amount_cents\":100}")"
assert_eq "rates list KZT" "470.000000" "$(curl -s "$BASE_URL/api/v1/fx/rates" -H "$AUTH" | jget "['per_usd']['KZT']")"
QUOTE=$(curl -s -X POST "$BASE_URL/api/v1/fx/quotes" -H "$AUTH" -H 'Content-Type: application/json' \
  -d '{"from_currency":"USD","to_currency":"KZT","amount_cents":1000}')
QUOTE_ID=$(echo "$QUOTE" | jget "['id']")
assert_eq "quote: \$10 -> 4676.50 KZT after 0.5% spread" "467650" "$(echo "$QUOTE" | jget "['amount_in_cents']")"
B0=$(balance)
exec_quote() { curl -s -X POST "$BASE_URL/api/v1/fx/quotes/$QUOTE_ID/execute" -H "$AUTH" -H 'Content-Type: application/json' -d "{\"from_wallet_id\":\"$1\",\"to_wallet_id\":\"$2\"}"; }
TX1=$(exec_quote "$WALLET_ID" "$KZT_WALLET" | jget "['transaction_id']")
assert_eq "USD wallet debited by the quote" "$((B0 - 1000))" "$(balance)"
assert_eq "KZT wallet credited by the quote" "467650" "$(curl -s "$BASE_URL/api/v1/wallets/$KZT_WALLET" -H "$AUTH" | jget "['balance_cents']")"
assert_eq "executing a quote again is idempotent" "$TX1" "$(exec_quote "$WALLET_ID" "$KZT_WALLET" | jget "['transaction_id']")"
assert_eq "quote cannot be reused for other wallets" "409" "$(curl -s -o /dev/null -w "%{http_code}" -X POST "$BASE_URL/api/v1/fx/quotes/$QUOTE_ID/execute" \
  -H "$AUTH" -H 'Content-Type: application/json' -d "{\"from_wallet_id\":\"$KZT_WALLET\",\"to_wallet_id\":\"$WALLET_ID\"}")"
assert_eq "balance unchanged by the refused reuse" "$((B0 - 1000))" "$(balance)"
# A client key equal to a service-derived key must not hijack the quote.
Q2=$(curl -s -X POST "$BASE_URL/api/v1/fx/quotes" -H "$AUTH" -H 'Content-Type: application/json' \
  -d '{"from_currency":"USD","to_currency":"KZT","amount_cents":100}' | jget "['id']")
curl -s -o /dev/null -X POST "$BASE_URL/api/v1/wallets/$WALLET_ID/withdraw" -H "$AUTH" -H 'Content-Type: application/json' \
  -H "Idempotency-Key: fx:$Q2" -d '{"amount_cents":1}'
curl -s -o /dev/null -X POST "$BASE_URL/api/v1/fx/quotes/$Q2/execute" -H "$AUTH" -H 'Content-Type: application/json' \
  -d "{\"from_wallet_id\":\"$WALLET_ID\",\"to_wallet_id\":\"$KZT_WALLET\"}"
assert_eq "client key 'fx:<quote>' cannot fake an executed conversion" "$((467650 + 46765))" \
  "$(curl -s "$BASE_URL/api/v1/wallets/$KZT_WALLET" -H "$AUTH" | jget "['balance_cents']")"

echo "--- audit: hash-chained event log ---"
for _ in $(seq 1 20); do
  AUDIT=$(curl -s "$BASE_URL/api/v1/admin/audit/events?aggregate_id=$WALLET_ID&limit=200" -H "X-Admin-Token: $ADMIN_TOKEN")
  [ "$(echo "$AUDIT" | jcount "['events']")" -ge 4 ] && break; sleep 0.5
done
if [ "$(echo "$AUDIT" | jcount "['events']")" -ge 4 ]; then pass "wallet's events land in the audit log"; else fail "wallet's events land in the audit log"; fi
for _ in $(seq 1 20); do
  OPS=$(curl -s "$BASE_URL/api/v1/admin/audit/events?aggregate_id=$USER_ID&limit=50" -H "X-Admin-Token: $ADMIN_TOKEN")
  echo "$OPS" | grep -q 'unblock_user' && break; sleep 0.5
done
if echo "$OPS" | grep -q 'block_user' && echo "$OPS" | grep -q 'unblock_user' && echo "$OPS" | grep -q '"operator":"admin"'; then
  pass "admin block/unblock audited with the operator's name"; else fail "admin block/unblock audited with the operator's name"; fi
VERIFY=$(curl -s "$BASE_URL/api/v1/admin/audit/verify" -H "X-Admin-Token: $ADMIN_TOKEN")
assert_eq "audit chain verifies" "True" "$(echo "$VERIFY" | jget "['ok']")"
assert_eq "audit verify needs admin token" "403" "$(curl -s -o /dev/null -w "%{http_code}" "$BASE_URL/api/v1/admin/audit/verify")"

echo "--- cards: authorization holds, clearing, network messages ---"
# A fresh user: the card checks count their own risk velocity.
CEMAIL="smokecard-$RANDOM@example.com"
curl -s -o /dev/null -X POST "$BASE_URL/api/v1/auth/register" -H 'Content-Type: application/json' \
  -d "{\"name\":\"Card Test\",\"email\":\"$CEMAIL\",\"password\":\"smoketestpass1\"}"
CAUTH="Authorization: Bearer $(curl -s -X POST "$BASE_URL/api/v1/auth/login" -H 'Content-Type: application/json' \
  -d "{\"email\":\"$CEMAIL\",\"password\":\"smoketestpass1\"}" | jget "['access_token']")"
CW=$(curl -s -X POST "$BASE_URL/api/v1/wallets" -H "$CAUTH" -H 'Content-Type: application/json' -d '{"currency":"USD"}' | jget "['id']")
curl -s -o /dev/null -X POST "$BASE_URL/api/v1/wallets/$CW/deposit" -H "$CAUTH" -H 'Content-Type: application/json' -d '{"amount_cents":10000}'
CARD=$(curl -s -X POST "$BASE_URL/api/v1/cards" -H "$CAUTH" -H 'Content-Type: application/json' -d "{\"wallet_id\":\"$CW\"}")
CTOK=$(echo "$CARD" | jget "['token']"); CARD_ID=$(echo "$CARD" | jget "['id']")
assert_eq "card issued on the wallet" "$CW" "$(echo "$CARD" | jget "['wallet_id']")"
assert_eq "card on someone else's wallet refused" "404" "$(curl -s -o /dev/null -w "%{http_code}" -X POST "$BASE_URL/api/v1/cards" \
  -H "$AUTH" -H 'Content-Type: application/json' -d "{\"wallet_id\":\"$CW\"}")"
net() { docker compose exec -T psp-sim wget -q -O- --header 'Content-Type: application/json' --post-data "$2" "http://127.0.0.1:8090/network/$1"; }
buy() { # AMOUNT MCC THEN CLEAR_AMOUNT -> json
  net purchases "{\"card_token\":\"$CTOK\",\"amount_cents\":$1,\"currency\":\"USD\",\"merchant\":\"Smoke\",\"mcc\":\"$2\",\"then\":\"$3\",\"clear_amount_cents\":$4,\"after_ms\":1500}"; }
cwallet() { curl -s "$BASE_URL/api/v1/wallets/$CW" -H "$CAUTH" | jget "['$1']"; }
assert_eq "authorization approved" "True" "$(buy 3000 5812 clear 2500 | jget "['approved']")"
assert_eq "authorization holds money: available drops" "7000" "$(cwallet available_cents)"
assert_eq "...but the balance does not move yet" "10000" "$(cwallet balance_cents)"
assert_eq "gambling merchant declined" "merchant_category_blocked" "$(buy 100 7995 clear 0 | jget "['decline_reason']")"
assert_eq "over available declined" "insufficient_funds" "$(buy 8000 5812 clear 0 | jget "['decline_reason']")"
assert_eq "reversed authorization approved" "True" "$(buy 1000 7512 reverse 0 | jget "['approved']")"
sleep 6
assert_eq "partial clearing captured 25.00, reversal released its hold" "7500" "$(cwallet balance_cents)"
assert_eq "no money held after clearing and reversal" "0" "$(cwallet held_cents)"
curl -s -o /dev/null -X POST "$BASE_URL/api/v1/cards/$CARD_ID/freeze" -H "$CAUTH"
assert_eq "frozen card declined" "card_frozen" "$(buy 100 5812 clear 0 | jget "['decline_reason']")"
curl -s -o /dev/null -X POST "$BASE_URL/api/v1/cards/$CARD_ID/unfreeze" -H "$CAUTH"
LATE=$(buy 6000 5712 none 0 | jget "['id']")
# The hold is on whichever wallet shard the user hashes to: try each.
for shard_db in wallet_db wallet_db_1; do
  docker compose exec -T postgres psql -U postgres -d "$shard_db" -qc "UPDATE holds SET expires_at = now() WHERE idempotency_key = 'card-auth:$LATE'" >/dev/null 2>&1 || true
done
sleep 7
assert_eq "expired hold gives the money back" "0" "$(cwallet held_cents)"
curl -s -o /dev/null -X POST "$BASE_URL/api/v1/wallets/$CW/withdraw" -H "$CAUTH" -H 'Content-Type: application/json' -d '{"amount_cents":5000}'
net clearings "{\"auth_id\":\"$LATE\",\"amount_cents\":6000}" >/dev/null
assert_eq "late clearing honored after expiry: balance goes negative" "-3500" "$(cwallet balance_cents)"
assert_eq "...and nothing else may overdraw it" "409" "$(curl -s -o /dev/null -w "%{http_code}" -X POST "$BASE_URL/api/v1/wallets/$CW/withdraw" \
  -H "$CAUTH" -H 'Content-Type: application/json' -d '{"amount_cents":1}')"
assert_eq "authorizations listed" "6" "$(curl -s "$BASE_URL/api/v1/cards/$CARD_ID/authorizations" -H "$CAUTH" | jcount "['authorizations']")"
FORGED=$(docker compose exec -T psp-sim wget -q -S -O- --header 'Network-Signature: t=1,v1=00' \
  --post-data '{"id":"x","card_token":"'"$CTOK"'","amount_cents":1,"currency":"USD"}' http://cards-service:8012/network/authorize 2>&1 | grep -o "HTTP/1.1 [0-9]*" | head -1 || true)
assert_eq "unsigned network message rejected" "HTTP/1.1 401" "$FORGED"

echo "--- recon: cross-service money reconciliation ---"
RECON=$(curl -s "$BASE_URL/api/v1/admin/recon" -H "X-Admin-Token: $ADMIN_TOKEN")
assert_eq "books reconcile: no discrepancies" "0" "$(echo "$RECON" | jcount "['discrepancies']")"
if [ "$(echo "$RECON" | jget "['checked']['topups']")" -ge 8 ]; then pass "recon covered this run's top-ups"; else fail "recon covered this run's top-ups"; fi

echo "--- async: notifications + analytics (Kafka fan-out) ---"
sleep 2
NOTIFS=$(curl -s "$BASE_URL/api/v1/notifications" -H "$AUTH")
NOTIF_COUNT=$(echo "$NOTIFS" | jcount "['notifications']")
if [ "$NOTIF_COUNT" -ge 1 ]; then pass "notifications populated via Kafka consumer"; else fail "notifications populated via Kafka consumer"; fi
FOREIGN=$(echo "$NOTIFS" | python3 -c "import json,sys; print(sum(n['user_id'] != '$USER_ID' for n in json.load(sys.stdin)['notifications']))")
assert_eq "notifications contain only the caller's own" "0" "$FOREIGN"
if echo "$NOTIFS" | grep -q "declined"; then pass "risk denial notified via outbox -> Kafka"; else fail "risk denial notified via outbox -> Kafka"; fi
if echo "$NOTIFS" | grep -q "credited to your wallet"; then pass "top-up notified"; else fail "top-up notified"; fi
if echo "$NOTIFS" | grep -q "returned to your wallet"; then pass "payout reversal notified"; else fail "payout reversal notified"; fi
if curl -s "$BASE_URL/api/v1/notifications" -H "$CAUTH" | grep -q "was declined (merchant_category_blocked)"; then
  pass "card decline notified"; else fail "card decline notified"; fi

REPORTS_CODE=$(curl -s -o /dev/null -w "%{http_code}" "$BASE_URL/api/v1/analytics/reports" -H "$AUTH")
assert_eq "analytics reports endpoint returns 200" "200" "$REPORTS_CODE"
REPORTS=$(curl -s "$BASE_URL/api/v1/analytics/reports" -H "$AUTH")
if echo "$REPORTS" | grep -q 'wallet_tx_deposit:USD' && echo "$REPORTS" | grep -q 'wallet_tx_exchange_out:USD'; then
  pass "analytics keeps currencies apart"; else fail "analytics keeps currencies apart"; fi

echo "--- sessions ---"
code() { curl -s -o /dev/null -w "%{http_code}" "$@"; }
assert_eq "refresh token refused as access token" "401" "$(code "$BASE_URL/api/v1/users/me" -H "Authorization: Bearer $REFRESH")"
assert_eq "access token refused for refresh" "401" "$(code -X POST "$BASE_URL/api/v1/auth/refresh" -H 'Content-Type: application/json' -d "{\"refresh_token\":\"$TOKEN\"}")"
S2=$(curl -s -X POST "$BASE_URL/api/v1/auth/login" -H 'Content-Type: application/json' -d "{\"email\":\"$EMAIL\",\"password\":\"smoketestpass1\"}")
S2_TOKEN=$(echo "$S2" | jget "['access_token']"); S2_REFRESH=$(echo "$S2" | jget "['refresh_token']")
assert_eq "logout" "204" "$(code -X POST "$BASE_URL/api/v1/auth/logout" -H 'Content-Type: application/json' -d "{\"refresh_token\":\"$S2_REFRESH\"}")"
assert_eq "logged-out refresh token refused" "401" "$(code -X POST "$BASE_URL/api/v1/auth/refresh" -H 'Content-Type: application/json' -d "{\"refresh_token\":\"$S2_REFRESH\"}")"
assert_eq "other session unaffected by logout" "200" "$(code -X POST "$BASE_URL/api/v1/auth/refresh" -H 'Content-Type: application/json' -d "{\"refresh_token\":\"$REFRESH\"}")"
assert_eq "logout everywhere" "204" "$(code -X POST "$BASE_URL/api/v1/auth/logout" -H 'Content-Type: application/json' -d "{\"refresh_token\":\"$REFRESH\",\"all_sessions\":true}")"
assert_eq "access token dead at once after logout everywhere" "401" "$(code "$BASE_URL/api/v1/users/me" -H "Authorization: Bearer $S2_TOKEN")"
S3_TOKEN=$(curl -s -X POST "$BASE_URL/api/v1/auth/login" -H 'Content-Type: application/json' -d "{\"email\":\"$EMAIL\",\"password\":\"smoketestpass1\"}" | jget "['access_token']")
assert_eq "new login works after logout everywhere" "200" "$(code "$BASE_URL/api/v1/users/me" -H "Authorization: Bearer $S3_TOKEN")"

echo "=== results: $PASS passed, $FAIL failed ==="
[ "$FAIL" -eq 0 ]
