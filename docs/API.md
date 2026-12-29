# API Reference

All client traffic goes through the gateway at `http://localhost:8080` (local
docker-compose) or your cluster's ingress. Domain services are not reachable
directly from outside the mesh — see `docs/ARCHITECTURE.md` §2.

## Conventions

- **Auth**: `Authorization: Bearer <access_token>` on every route under `/api/v1/`
  except `/api/v1/auth/*`.
- **Content type**: `application/json` for every request body.
- **Idempotency**: mutation endpoints that move money or trigger a side effect twice
  being dangerous (`deposit`, `withdraw`, `transfer`, `pay`) accept an
  `Idempotency-Key` header. Replaying the same key against the same resource returns
  the original result instead of repeating the effect. Omitting it still works, it
  just isn't safe to blindly retry — always send one for any client that might retry
  on timeout.
- **Money**: every amount is an integer number of minor units (cents for USD), never
  a float — this is deliberate; float arithmetic on money is a classic source of
  off-by-a-cent bugs. `amount_cents: 1500` = $15.00. The field keeps the name
  `_cents`, but the unit follows ISO 4217: JPY has no minor unit (`1500` = ¥1500),
  KWD has three digits (`1500` = 1.500 KWD). FX converts between them exactly.
- **Errors**: every non-2xx response has the shape

  ```json
  { "error": { "code": "NOT_FOUND", "message": "wallet not found", "request_id": "..." } }
  ```

  `request_id` matches the `X-Request-ID` response header and every log line for
  that request across every service it touched (grep for it in `docker compose
  logs`). See the code table below.

| HTTP | `code` | Meaning |
|---|---|---|
| 400 | `INVALID_ARGUMENT` | malformed body/field |
| 401 | `UNAUTHENTICATED` | missing/invalid/expired token, or wrong credentials |
| 403 | `PERMISSION_DENIED` | valid token, but not the owner of this resource |
| 404 | `NOT_FOUND` | resource does not exist |
| 409 | `ALREADY_EXISTS` \| `FAILED_PRECONDITION` | duplicate resource, or a state conflict (insufficient funds, invoice not open) |
| 429 | `RATE_LIMIT_EXCEEDED` | token bucket exhausted (`pkg/ratelimit`): per user on authenticated routes, per IP on `/auth` and `/admin` |
| 500 | `INTERNAL` | unexpected server error — message is always generic, never the raw cause (see `pkg/apperr`) |
| 502/503/504 | `UPSTREAM_UNAVAILABLE` \| `UPSTREAM_TIMEOUT` | a downstream service is down or the circuit breaker is open |

## Auth

### `POST /api/v1/auth/register`
Public. Creates a user and immediately signs them in (registration returns a
`user_id`, not tokens — call `login` right after, or see note below).

```json
// request
{ "name": "Ada Lovelace", "email": "ada@example.com", "password": "at-least-8-chars" }
// 201
{ "user_id": "8e10bd58-..." }
// 409 if email already registered
```

### `POST /api/v1/auth/login`
Public.

```json
// request
{ "email": "ada@example.com", "password": "at-least-8-chars" }
// 200
{ "access_token": "eyJ...", "refresh_token": "eyJ..." }
// 401 on wrong email OR wrong password (deliberately the same error - see
// docs/ARCHITECTURE.md and internal/auth/service/service.go ErrInvalidCredentials;
// distinguishing them would let a client enumerate registered emails)
```

Access tokens expire in 15 minutes by default (`JWT_ACCESS_TTL_MIN`), refresh tokens
in 7 days (`JWT_REFRESH_TTL_HOURS`). The two are not interchangeable (`typ` claim):
a refresh token is refused on API calls, an access token on `/auth/refresh`.

### `POST /api/v1/auth/refresh`
Public (the refresh token itself is the credential).

```json
// request
{ "refresh_token": "eyJ..." }
// 200
{ "access_token": "eyJ..." }
// 401 if expired/invalid/revoked
```

### `POST /api/v1/auth/logout`
Public (the refresh token is the credential). Revokes that session's refresh
token; its access token runs out on its own (≤ 15 min). With `all_sessions`,
every token of the user dies at once, access tokens included (the gateway checks
the user's token generation in Redis; if Redis is down that check fails open).
Always `204` for a well-formed request, so it is safe to retry.

```json
{ "refresh_token": "eyJ...", "all_sessions": false }
```

## Users

### `GET /api/v1/users/me`
Auth required. Returns the caller's own profile — there is no "get user by ID"
route exposed publicly; you can only ever look up yourself through the gateway.

```json
// 200
{ "id": "...", "name": "Ada Lovelace", "email": "ada@example.com" }
```

## Wallets

Every route below except `POST /wallets` and `GET /wallets/me` takes a wallet
`:id` in the path and enforces **ownership**: the gateway fetches the wallet first
and 403s unless `wallet.user_id == caller`. A wallet ID alone is never authorization
to touch it.

### `POST /api/v1/wallets`
Creates a wallet for the caller. One wallet per `(user, currency)` — a second
`POST` with the same currency for the same user is `409 ALREADY_EXISTS`.

```json
// request
{ "currency": "USD" }
// 201
{ "id": "...", "user_id": "...", "currency": "USD", "balance_cents": 0 }
```

### `GET /api/v1/wallets/me`
The caller's own wallet (shortcut for "I don't know my wallet ID yet").

### `GET /api/v1/wallets/{id}`
```json
{ "id": "...", "user_id": "...", "currency": "USD", "balance_cents": 8000,
  "held_cents": 3000, "available_cents": 5000 }
```
`held_cents` is reserved by card authorizations; withdrawals, transfers and new
authorizations can only spend `available_cents`. After a late card clearing
(see Cards) `balance_cents` can be negative: the next deposit pays it back.

### `POST /api/v1/wallets/{id}/deposit`
Idempotency-Key recommended.
```json
// request
{ "amount_cents": 5000 }
// 200
{ "transaction_id": "...", "status": "completed", "new_balance_cents": 13000 }
```

### `POST /api/v1/wallets/{id}/withdraw`
Same shape as deposit. `409 FAILED_PRECONDITION` ("insufficient funds") if the
withdrawal would take the balance negative — the check and the debit happen
atomically (`SELECT ... FOR UPDATE`), so this is race-safe under concurrent
withdrawals from the same wallet.

### `POST /api/v1/wallets/{id}/transfer`
```json
// request
{ "to_wallet_id": "...", "amount_cents": 1000 }
// 200 - new_balance_cents is the SENDER's resulting balance
{ "transaction_id": "...", "status": "completed", "new_balance_cents": 4500 }
```

### `GET /api/v1/wallets/{id}/transactions`
The full ledger for this wallet, newest first.
```json
{
  "transactions": [
    { "id": "...", "type": "deposit", "amount_cents": 5000, "balance_after_cents": 13000,
      "counterparty_wallet_id": "", "created_at": "2026-09-20T21:37:31Z" }
  ]
}
```
`type` is one of `deposit`, `withdraw`, `transfer_out`, `transfer_in`.
`counterparty_wallet_id` is set only for transfers.

## Billing

### `POST /api/v1/billing/invoices`
Creates an invoice for the caller.
```json
// request
{ "amount_cents": 1500, "currency": "USD", "description": "Monthly subscription" }
// 201
{ "id": "...", "user_id": "...", "amount_cents": 1500, "currency": "USD",
  "status": "open", "description": "Monthly subscription", "created_at": "..." }
```

### `GET /api/v1/billing/invoices`
Lists the caller's own invoices (server-side filtered by `user_id`, unlike
notifications below).

### `GET /api/v1/billing/invoices/{id}`
Owner-only (403 otherwise).

### `POST /api/v1/billing/invoices/{id}/pay`
Charges the given wallet — the gateway verifies **both** the invoice and the wallet
belong to the caller before forwarding the request, so you can never pay someone
else's invoice, or pay your own invoice out of someone else's wallet.
Idempotency-Key strongly recommended: this is a cross-service saga
(billing → wallet), and the key is what makes a retried call after a
partial-failure crash safe (see `docs/ARCHITECTURE.md` §4).

```json
// request
{ "wallet_id": "..." }
// 200
{ "id": "...", "status": "paid", ... }
// 409 FAILED_PRECONDITION if the invoice isn't "open" (already paid/cancelled)
// whatever error the wallet debit produced (e.g. 409 insufficient funds) otherwise
```

## Notifications

### `GET /api/v1/notifications`
Auth required. Returns the caller's own notifications, newest first (up to
200). Notifications are created asynchronously by notification-service's
Kafka consumer (welcome on registration, payment confirmations, declined
payments) - expect a short delay after the triggering action.

```json
{ "notifications": [
  { "id": "...", "user_id": "...", "message": "Payment received: 15.00 USD. Thank you!", "status": "sent" }
] }
```

## Payments (card top-ups)

Money enters wallets from cards through an external card processor (PSP;
`psp-sim` locally). A top-up is asynchronous: `pending` → `completed` (PSP
captured the money and the wallet was credited) or `failed`. `review`
means the PSP reported a different amount than requested; it is never
credited automatically.

### `POST /api/v1/payments/topups`
Auth + `Idempotency-Key` (strongly recommended: a retry with the same key
never charges twice).
```json
{ "wallet_id": "...", "amount_cents": 2500, "card_token": "tok_visa" }
// 202
{ "id": "...", "wallet_id": "...", "amount_cents": 2500, "currency": "USD",
  "status": "pending", "failure_reason": "", "created_at": "..." }
// 503 if the PSP is unreachable: retry with the same Idempotency-Key
```
psp-sim test cards: `tok_decline` (card_declined), `tok_insufficient`
(insufficient_funds), `tok_nowebhook` (succeeds, webhook never sent:
settled by the reconciler), anything else succeeds.

### `GET /api/v1/payments/{id}` / `GET /api/v1/payments`
The caller's payment / last 50 payments. Poll the first until `status`
is final; a notification is also sent.

## FX (multi-currency wallets)

A user may hold one wallet per currency. Transfers only work between
wallets of the same currency (`409` otherwise); converting goes through a
quote, which fixes the rate and both amounts for `FX_QUOTE_TTL_SECONDS`
(30 s). Rates are units per USD (`FX_RATES`), our margin is `FX_SPREAD_BPS`
(0.5%) taken from the amount received, rounded down.

### `GET /api/v1/fx/rates`
`{ "base": "USD", "per_usd": { "EUR": "0.920000", "KZT": "470.000000", ... }, "spread_bps": 50 }`

### `POST /api/v1/fx/quotes`
```json
{ "from_currency": "USD", "to_currency": "KZT", "amount_cents": 1000 }
// 201
{ "id": "...", "amount_out_cents": 1000, "amount_in_cents": 467650,
  "rate": "467.650000", "expires_at": "...", "status": "open" }
```

### `POST /api/v1/fx/quotes/{id}/execute`
`{ "from_wallet_id": "...", "to_wallet_id": "..." }` - both the caller's,
in the quote's currencies. Moves the money in one transaction and returns
`{ "quote": {...,"status":"executed"}, "transaction_id": "..." }`. Executing
again with the same wallets returns the same transaction; with other
wallets, or after expiry, `409`. A failed attempt (insufficient funds)
releases the quote for a retry while it is still valid.

## Cards (debit cards on wallets)

A card spends from the wallet it was issued on. Purchases arrive from the card
network, not from this API: an **authorization** reserves the amount (a hold),
the merchant's **clearing** days later moves the captured amount (it may differ:
tips, partial shipment), a **reversal** releases it, and an uncleared hold
expires after `CARDS_HOLD_TTL_SECONDS` (7 days). A clearing must be honored even
after the hold expired, so it can take the balance negative.

Declines: `card_frozen`, `insufficient_funds`, `merchant_category_blocked`
(`CARDS_BLOCKED_MCC`, default 7995 gambling), `currency_not_supported`,
`risk_declined`, `issuer_unavailable`. Each decision is pushed as a notification.

### `POST /api/v1/cards`
```json
// request
{ "wallet_id": "..." }
// 201 - token stands in for the card number (real PANs live in a PCI vault)
{ "id": "...", "wallet_id": "...", "currency": "USD", "last4": "3703",
  "token": "tok_card_...", "status": "active", "created_at": "..." }
```
`404` if the wallet is not the caller's.

### `GET /api/v1/cards`
`{ "cards": [ ... ] }`

### `POST /api/v1/cards/{id}/freeze` / `POST /api/v1/cards/{id}/unfreeze`
A frozen card declines every authorization; clearings of earlier ones still settle.

### `GET /api/v1/cards/{id}/authorizations`
```json
{ "authorizations": [ { "id": "...", "amount_cents": 30000, "captured_cents": 25000,
  "currency": "USD", "merchant": "Hotel", "mcc": "7011",
  "status": "captured", "decline_reason": "", "created_at": "..." } ] }
```
`status`: `approved` (held) | `captured` | `reversed` | `declined`.

### Card network (server to server)
`POST /network/authorize`, `/network/clearing`, `/network/reversal` on
cards-service port 8012, signed with `Network-Signature: t=<unix>,v1=<hmac>`
(`CARD_NETWORK_SECRET`, same scheme as PSP webhooks). Idempotent by the
network's message id. Locally `psp-sim` plays the network:
`POST /network/purchases {card_token, amount_cents, currency, merchant, mcc,
then: clear|reverse|none, clear_amount_cents, after_ms}` and
`POST /network/clearings {auth_id, amount_cents}`.

## Payouts (wallet → card)

`POST /api/v1/payouts` debits the wallet first (risk-checked like every
withdraw), then asks the PSP to pay out. If the PSP fails, the debit is
reversed by an idempotent refund. Statuses: `pending` → `debited` →
`completed`; `failed` either without money having moved
(`insufficient_funds`, `declined_by_risk`, `invalid_wallet`) or after the
refund (`destination_closed`, ...); `reversing` while the refund is in flight.

```json
// POST /api/v1/payouts  (Auth + Idempotency-Key)
{ "wallet_id": "...", "amount_cents": 400, "destination": "tok_visa" }
// 202
{ "id": "...", "status": "debited", "failure_reason": "", ... }
```
`GET /api/v1/payouts/{id}`, `GET /api/v1/payouts` (the caller's last 50).
psp-sim: destination `tok_payout_fail` fails with `destination_closed`.

## Risk (fraud checks)

Every withdraw, transfer, card authorization and currency exchange (including
invoice payments, which withdraw from the wallet) is checked by risk-service
before any money moves. Limits are per user across all their wallets and are in
USD cents: other currencies are valued at the mid rate from `FX_RATES` (same as
fx-service), so ¥150000 counts as ~$955, and a currency without a rate is
declined (`unknown_currency`). Defaults (env on risk-service):
`RISK_MAX_SINGLE_CENTS=1000000` ($10k per operation),
`RISK_MAX_OPS_PER_MINUTE=30`, `RISK_MAX_DAILY_CENTS=5000000` ($50k/day).

A declined movement returns `403 PERMISSION_DENIED` with the reason in the
message, e.g. `transaction declined by risk checks: velocity`. Retrying with
the same `Idempotency-Key` returns the same decision and does not consume
quota again. If risk-service is unavailable, movements up to
`RISK_FAIL_OPEN_MAX_CENTS` (wallet-service env, default $100) proceed and
larger ones get `503 UPSTREAM_UNAVAILABLE`.

### `GET /api/v1/risk/decisions?limit=50`
Auth required. The caller's declined operations, newest first.
```json
{ "decisions": [
  { "id": "...", "wallet_id": "...", "operation": "withdraw", "amount_cents": 1500000,
    "reason": "amount_limit", "created_at": "2026-12-15T11:53:02Z" }
] }
```
`amount_cents` is in USD cents. Reasons: `amount_limit`, `velocity`,
`daily_limit`, `blocked`, `unknown_currency`.

## Admin

Requires `X-Admin-Token`. Each operator has their own token
(`ADMIN_API_TOKENS="alice=<token>,bob=<token>"`; a lone `ADMIN_API_TOKEN` is operator
`admin`). Block and unblock commit together with an `admin.action` event carrying the
operator's name, so the hash-chained audit log records who did what
(`GET /api/v1/admin/audit/events?aggregate_id=<user_id>`). With no token configured
the admin routes answer `403` to everyone.

### `POST /api/v1/admin/risk/blocks`
```json
{ "user_id": "...", "reason": "chargeback fraud" }
```
Blocks every outgoing movement for the user (`reason: blocked`).

### `DELETE /api/v1/admin/risk/blocks/{user_id}`
Lifts the block.

### `GET /api/v1/admin/audit/verify`
Recomputes the audit-service hash chain over every stored event.
```json
{ "ok": true, "checked": 24158, "broken_at_seq": 0, "head_seq": 24651, "head_hash": "6838...c822d" }
```
`ok: false` with `broken_at_seq` = first record whose content no longer
matches its hash. Record `head_seq`/`head_hash` somewhere outside the
database from time to time: someone able to rewrite the whole table could
recompute every hash, but not reproduce a head you kept elsewhere.

### `GET /api/v1/admin/recon`
Runs cross-service reconciliation now (it also runs every
`RECON_INTERVAL_SECONDS`, default 5 min, feeding the
`ReconciliationDiscrepancy` alert):
```json
{ "ran_at": "...", "checked": { "topups": 65, "payouts": 4, "fx": 4, "balances": 5955 },
  "discrepancies": [ { "check": "fx", "id": "<quote id>", "expected_cents": 1000, "actual_cents": 0 } ] }
```
Per payment / payout / fx quote: the net amount its owner says moved vs
what the wallet ledger holds; per wallet: balance vs ledger sum.

### `GET /api/v1/admin/audit/events?aggregate_id=...&limit=50`
Every event for one aggregate (user or wallet id), newest first, as stored:
`{ "events": [ { "seq": 812, "event": { "id": "...", "type": "wallet.transaction_completed", ... }, "hash": "..." } ] }`.

## Analytics

Read-only aggregate metrics, populated asynchronously the same way as
notifications.

### `GET /api/v1/analytics/reports`
```json
{ "reports": [
  { "id": "2026-09-20:revenue_cents:USD", "type": "revenue_cents:USD",
    "data": "{\"date\":\"2026-09-20\",\"value_cents\":1500,\"count\":1}" }
] }
```
Known metric names: `signups`, and per currency (`<name>:<CUR>`, amounts in
that currency's minor units, never summed across currencies):
`revenue_cents`, `wallet_tx_deposit`, `wallet_tx_withdraw`,
`wallet_tx_transfer_out`, `wallet_tx_exchange_out` (two-legged movements
count once, on the sending side). Names without a currency suffix are from
events recorded before currency was carried.

### `GET /api/v1/analytics/reports/{id}`
`id` is always a value copied from a `ListReports` response
(`"<YYYY-MM-DD>:<metric_name>"`), never constructed by hand.

## Operational endpoints (every service, not just the gateway)

- `GET /health` — liveness/readiness (`{"status":"OK","service":"<name>"}`)
- `GET /metrics` — Prometheus exposition format

## gRPC contracts

Every domain service's wire contract is the source of truth for what the gateway
above is actually calling — see `proto/<service>/<service>.proto`. The HTTP shapes
above are the gateway's own translation, not a 1:1 mirror of the gRPC messages (e.g.
gRPC uses `int64` cents fields with explicit names, the gateway sometimes renames
or flattens). If you're building a new consumer of a domain service directly
(bypassing the gateway, e.g. from within the mesh), read the `.proto` file, not this
document.
