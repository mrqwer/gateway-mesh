# Architecture

`gateway-mesh` is a fintech-shaped microservices platform: an API gateway in front of
six domain services (auth, user, wallet, billing, notification, analytics), talking to
each other over gRPC, coordinating through Consul for discovery and Kafka for
asynchronous domain events, with Postgres-per-service storage and a full
observability stack (Prometheus, Grafana, Jaeger).

This document describes the system **as it actually exists and runs** (verified
end-to-end via `docker compose up` and `scripts/smoke_test.sh`), not an aspirational
plan. Where something is deliberately simplified, it says so and names the upgrade
path.

## 1. Why this shape

The business domain (accounts, wallets, money movement, billing, notifications,
reporting) is a deliberate choice: it forces you to deal with the two hardest classes
of distributed-systems problems honestly — **money correctness under concurrency**
and **cross-service consistency without a distributed transaction coordinator**. A
CRUD-only demo (e.g. a blog) doesn't surface either. See
[SYSTEM_DESIGN.md](SYSTEM_DESIGN.md) for how each pattern here maps to system design
interview topics.

## 2. Topology

```
                                   ┌──────────────┐
                                   │   Consul     │◄──── every service self-registers,
                                   │ (discovery)  │      gateway/auth/billing discover
                                   └──────────────┘      their dependencies through it
                                          ▲
                     ┌────────────────────┼────────────────────────────────────┐
                     │                    │                                    │
  Clients ──HTTP──►  │  gateway-service   │                                    │
                     │  (Gin, :8080)      │                                    │
                     └─────────┬──────────┘                                    │
                                │ gRPC (resilient client: retry+breaker+otel)   │
        ┌───────────┬──────────┼───────────┬─────────────┬───────────────┐    │
        ▼           ▼          ▼           ▼             ▼               ▼    │
  ┌──────────┐ ┌──────────┐ ┌────────┐ ┌─────────┐ ┌──────────────┐ ┌──────────┐
  │   auth   │ │   user   │ │ wallet │ │ billing │ │ notification │ │analytics │
  │ :50051   │►│ :50052   │ │ :50053 │ │ :50054  │►│ :50055       │ │ :50056   │
  └──────────┘ └────┬─────┘ └───┬────┘ └────┬────┘ └──────┬───────┘ └────┬─────┘
                     │           │           │ (calls      │              │
                     │           │           │  wallet)    │              │
                 ┌───▼───┐   ┌───▼────┐  ┌───▼─────┐   ▲   │          ▲   │
                 │user_db│   │wallet_db│  │billing_db│  │   │          │   │
                 └───────┘   └────────┘  └─────────┘   │   │          │   │
                                                         └───┴──────────┴──┘
                                                     Kafka topic "domain-events"
                                                 (each of the two above is its own
                                                  consumer group - full fan-out copy)
```

- **North-south**: clients → gateway only. Domain services are never exposed
  directly; the gateway is the sole HTTP surface (`internal/gateway/`).
- **East-west**: service-to-service calls are gRPC, discovered via Consul, wrapped in
  a shared resilience stack (`pkg/resilience`).
- **Async**: `user`, `wallet`, and `billing` *publish* domain events; `notification`
  and `analytics` *consume* the same stream independently (`pkg/eventbus`,
  `pkg/events`).

## 3. Service inventory

| Service | Owns | Talks to | Publishes | Consumes |
|---|---|---|---|---|
| gateway | HTTP routing, JWT validation at the edge, rate limiting | all 6 services (gRPC) | — | — |
| auth | JWT issuance/refresh | user (gRPC) | — | — |
| user | user accounts, credentials (bcrypt) | — | `user.registered` | — |
| wallet | balances, ledger | — | `wallet.transaction_completed` | — |
| billing | invoices, payment orchestration | wallet (gRPC) | `billing.invoice_paid`, `billing.invoice_payment_failed` | — |
| notification | notification history | — | — | domain-events (all types it recognizes) |
| analytics | daily aggregate metrics | — | — | domain-events (all types it recognizes) |

Every service owns its own Postgres **database** (not just its own tables — see
§6), never reaches into another service's schema, and is only reachable from other
services through its gRPC contract (`proto/<service>/`). This is enforced
structurally, not just by convention: nothing outside `internal/wallet/` imports
`internal/wallet/repository`.

## 4. Request lifecycle (example: paying an invoice)

1. Client calls `POST /api/v1/billing/invoices/{id}/pay` with a JWT and an
   `Idempotency-Key` header.
2. `middleware.JWTAuth` validates the token, sets `userID` in the Gin context.
3. `handlers.PayInvoice` (`internal/gateway/handlers/billing_handler.go`) fetches the
   invoice, checks `invoice.UserId == middleware.CurrentUserID(c)` (403 otherwise —
   owning a valid JWT is not authorization to touch *any* resource, only your own),
   does the same ownership check on the wallet, then calls billing-service.
4. `BillingService.PayInvoice` (`internal/billing/service/service.go`) is a **saga**:
   it calls `wallet-service.Withdraw` (the side effect that actually moves money)
   first, then flips the invoice to `paid` second. If step 4b never happens
   (crash, network partition), the invoice is left `open` with the money already
   debited — not silently wrong, just recoverable: a retried call with the *same*
   idempotency key re-enters this function, finds the invoice still `open`, calls
   `Withdraw` again, and wallet-service returns the original ledger entry instead of
   debiting a second time (see §5). This is the classic saga/compensating-transaction
   pattern, chosen over two-phase commit because 2PC would require a coordinator none
   of these databases share and a blocking protocol that doesn't survive a crashed
   participant gracefully.
5. `wallet-service.Withdraw` runs inside one DB transaction: `SELECT ... FOR UPDATE`
   locks the wallet row, checks/adjusts the balance, inserts one ledger row, commits.
6. On success, wallet-service publishes `wallet.transaction_completed` to Kafka.
   billing-service publishes `billing.invoice_paid`.
7. Independently and asynchronously, notification-service writes a "payment
   received" notification, and analytics-service increments the `revenue_cents`
   daily counter — both idempotently, both without the gateway or billing-service
   waiting on them.

## 5. Money correctness (wallet ledger)

`internal/wallet/repository/wallet_repo.go` states the rules at the top of the file;
summarized:

1. **Every balance mutation writes one ledger row in the same transaction as the
   balance update.** The `balance_cents` column is never the source of truth by
   itself — it's always reconstructable from `wallet_transactions`. This is standard
   practice in real ledger systems: a bare mutable balance with no audit trail is a
   liability the moment reconciliation is needed.
2. **`SELECT ... FOR UPDATE` before deciding whether a mutation is legal.** A naive
   "read balance, check in application code, then UPDATE" has a race: two concurrent
   withdrawals can both read a sufficient balance before either commits its debit.
   Taking the row lock *before* deciding closes that window — the second transaction
   blocks until the first commits, then sees the updated balance.
3. **Transfers lock both wallets in a fixed order (lower UUID first), never in
   caller-supplied "from, to" order.** Two concurrent transfers moving money in
   opposite directions between the same pair of wallets would otherwise each hold one
   lock and wait forever for the other — a textbook deadlock. Fixed lock ordering is
   the standard fix.
4. **Every mutation accepts a client-supplied idempotency key.** Replaying the same
   key against the same wallet returns the original result instead of applying the
   change twice, implemented via a unique index on `(wallet_id, idempotency_key)`
   plus a pre-check inside the transaction. This is the same pattern Stripe's API
   uses for payment mutations.

This was exercised for real, not just designed on paper: `scripts/smoke_test.sh`
replays a deposit with the same idempotency key and asserts the same transaction ID
comes back; it also asserts an over-withdraw returns 409, not a corrupted balance.

## 6. Data ownership: database-per-service

Each of the five stateful services (user, wallet, billing, notification, analytics)
gets its **own physical Postgres database** (`user_db`, `wallet_db`, `billing_db`,
`notification_db`, `analytics_db`), provisioned by
`deploy/postgres/init-databases.sql` and mounted into the postgres container.

This was not the original design and is worth documenting *because it was a real bug
caught during testing*: the first version had every service point at one shared
`novapay` database. golang-migrate's bookkeeping table (`schema_migrations`) is
unqualified and lives in `public` — with five services sharing one database, whichever
service's migration ran first "claimed" version 1, and every other service's
different migration silently no-op'd (`ErrNoChange`), leaving their tables missing
entirely. The fix (`pkg/svcconfig.defaultDatabaseURL`, one database per service) is
also the textually-correct database-per-service pattern this repo already claimed to
follow — the bug was that the claim wasn't actually true yet. Lesson: "database per
service" has to mean a separate physical database, not just separate tables in a
shared schema, or your migration tooling's own bookkeeping becomes the thing that
breaks isolation.

## 7. Event-driven architecture: one topic, many consumer groups

There is a single Kafka topic, `domain-events`, keyed by aggregate ID (user/wallet
ID) — not one topic per event type. This keeps per-aggregate ordering (same key →
same partition) and lets independent consumer groups (`notification-service`,
`analytics-service`) each replay the *full* stream at their own pace and ignore event
types they don't recognize. This is cheaper to operate than provisioning a topic per
consumer and is the standard Kafka fan-out pattern.

Delivery is **at-least-once**, not exactly-once — `pkg/eventbus.Consumer` commits a
message's offset only after the handler succeeds (manual `FetchMessage` +
`CommitMessages`, not the simpler auto-committing `ReadMessage`). Consumers are
therefore required to be idempotent:
- notification-service: unique index on `notifications.source_event_id` +
  `ON CONFLICT DO NOTHING`.
- analytics-service: a `processed_events(event_id)` table checked-and-inserted in the
  *same transaction* as the counter increment (`RecordEvent` in
  `internal/analytics/repository/analytics_repo.go`) — counters aren't naturally
  idempotent the way a unique-key insert is, so redelivery protection has to be
  explicit.

Topics are provisioned explicitly (`docker-compose.yml`'s `kafka-init` one-shot job,
`kafka-topics.sh --create`), with broker-side auto-topic-creation deliberately
**disabled**. This was also caught by testing: with auto-create on, the very first
`user.registered` publish raced the topic's implicit creation and failed with
"Unknown Topic Or Partition." Real Kafka deployments generally disable auto-create
anyway — it turns a topic-name typo into a silently-created phantom topic instead of
a loud error, and provisioning topics as an explicit step (here, a one-shot Job;
in a bigger org, Terraform/IaC) is the standard practice.

## 8. Resilience: every inter-service call goes through the same stack

`pkg/resilience.DialService` / `DiscoverAndDial` is the single code path every
gateway→service and service→service gRPC client goes through:

- **Retry with jittered exponential backoff**, but only for the error classes that
  actually mean "try again might work" (`Unavailable`, `DeadlineExceeded`,
  `ResourceExhausted`) — never for `InvalidArgument`, `NotFound`, etc., where
  retrying just repeats the same mistake.
- **Circuit breaker** (`sony/gobreaker`, one instance per downstream): after 5
  consecutive failures (or ≥50% failure rate over 10+ samples), the breaker opens and
  fails fast for 10s instead of letting every request pile up a full timeout against
  an already-dead dependency, then allows a few probe requests through
  (half-open) before fully closing again.
- **OpenTelemetry propagation** (`otelgrpc` stats handler) so a trace started at the
  gateway continues through every downstream hop, visible in Jaeger.

A real bug surfaced this exact stack's importance during testing: the gRPC client
keepalive (`Time: 10s, PermitWithoutStream: true`) sends idle pings so a
long-lived-but-idle connection (e.g. gateway→analytics-service, called rarely) stays
warm. The *server* side (`pkg/bootstrap.New`) didn't originally configure a matching
`KeepaliveEnforcementPolicy`, so grpc-go's server-side default (no unrequested pings
more often than every 5 minutes) treated the client's 10s pings as abuse and sent
`GOAWAY: ENHANCE_YOUR_CALM / too_many_pings`, silently breaking the connection for any
service that wasn't called constantly. The fix is one `grpc.KeepaliveEnforcementPolicy`
option matching the client's interval — a real, well-documented grpc-go gotcha, and a
good example of why an integration test that actually exercises every service (not
just the ones you happen to call often while developing) matters.

## 9. Observability

- **Logs**: structured JSON via zap on every service, correlated by a generated
  `request_id` (`pkg/telemetry.RequestIDMiddleware`) echoed in the `X-Request-ID`
  response header and in every error body (`pkg/apperr`).
- **Metrics**: hand-wired RED metrics (Rate, Errors, Duration) — `pkg/telemetry`
  exposes `/metrics` in Prometheus exposition format on every service, scraped per
  `deploy/observability/prometheus.yml`. A provisioned Grafana dashboard
  (`deploy/observability/grafana/dashboards/gateway-mesh-overview.json`) shows
  request rate, error rate, p50/p95/p99 latency, and per-service `up`.
- **Traces**: OpenTelemetry SDK → OTLP gRPC → Jaeger (`pkg/telemetry.InitTracer`),
  covering the gateway's Gin middleware (`otelgin`) and every gRPC hop
  (`otelgrpc`).
- **Alerts**: `deploy/observability/alert_rules.yml` defines SLO-shaped Prometheus
  alerting rules (error budget, p99 latency, service down, per-service gRPC error
  rate). No Alertmanager is wired up (there's no real notification channel — Slack,
  PagerDuty — to route to in a demo), so the rules are inspectable in the Prometheus
  UI but don't page anyone; that's the one deliberate gap between this and a real
  on-call setup.

## 10. Standardized error model

`pkg/apperr` maps every gRPC status code returned by a downstream call to a stable
external JSON shape (`{"error": {"code", "message", "request_id"}}`) and an HTTP
status. Codes without an explicit, deliberate mapping (including `Internal` and
`Unknown`) fall through to a generic `"INTERNAL"` response with a generic message —
this is enforced by test (`pkg/apperr/apperr_test.go`
`TestWrite_InternalNeverLeaksMessage`), because a raw downstream error message can
contain things like a DB connection string. The mapped codes' underlying `st.Message()`
*is* passed through (e.g. "insufficient funds", "email already registered") because
those are safe, deliberately client-facing messages, set explicitly in each service's
handler layer — the line between "safe to expose" and "not" is drawn at the
`grpcToHTTP` table, not left to accident.

## 11. Deliberate simplifications and their upgrade paths

Every simplification below is a real trade-off made under time/scope constraints, not
an oversight — each has a documented "if this needed to be bigger" path:

| Simplification | Why | Upgrade path |
|---|---|---|
| Vendored Go dependencies (`vendor/`) | This build environment's Go module proxy resolution was unreliable (see `docs/GOLANG_GUIDE.md` §"Toolchain networking"); vendoring makes `docker build` hermetic regardless of registry availability — a real practice in regulated/air-gapped shops | Drop `-mod=vendor`, rely on `go.sum` + a reliable proxy |
| No Alertmanager / paging | No real notification channel to route to in a demo | Wire `alert_rules.yml` into an Alertmanager + a receiver (Slack webhook, PagerDuty) |
| Notification list isn't per-user filtered at the gateway | `proto/notification/notification.proto`'s `ListNotifications` doesn't carry a `user_id` field | Add the field, regenerate, filter in the repository query — same pattern already used for `billing.ListInvoices` |
| No mTLS between services | Internal network is trusted within the docker-compose/k8s cluster boundary for this scope | Consul Connect or a service mesh (Istio/Linkerd) sidecar-injects mTLS without application code changes |
| Consul kept as the discovery mechanism in Kubernetes manifests, not replaced by k8s-native DNS | Changing discovery would mean changing every service's client code; out of scope for infra-only k8s work | Migrate `pkg/registry`/`pkg/resilience.DiscoverAndDial` to resolve k8s DNS Service names instead, drop Consul |
| Single-broker Kafka (KRaft, replication factor 1) | A laptop/CI-scale demo doesn't need multi-broker durability guarantees | 3+ brokers, replication factor 3, `min.insync.replicas` tuned for the durability target |
| Rate limiting is IP-based, not per-user/per-tenant | Simpler to reason about at the edge before auth runs | Key the Redis token bucket by `user_id` post-auth for authenticated routes, keep IP-based for the public auth endpoints |

See `docs/OPERATIONS.md` for the capacity-planning math behind "how would this scale
to millions of requests," and `docs/SYSTEM_DESIGN.md` for how every pattern above
maps to a system design interview answer.
