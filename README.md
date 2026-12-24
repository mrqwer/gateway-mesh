# gateway-mesh

A fintech-shaped microservices platform in Go: an API gateway in front of twelve
domain services (auth, user, wallet, billing, notification, analytics, risk, audit, payments, fx, recon, cards)
plus a card-processor simulator,
talking over gRPC, coordinated through Consul, decoupled through Kafka, with
Postgres-per-service storage and a full observability stack.

Every service is implemented and running, not stubbed. The whole thing has
been verified end-to-end: `scripts/smoke_test.sh` exercises register → login
→ wallet deposit/withdraw/transfer (with idempotency and authorization
checks) → invoice creation and payment (a cross-service saga) → async
notification and analytics fan-out via Kafka, all against a real
`docker compose up` stack.

Language: English (this file) · Russian: `README.ru.md`

## Start here

```bash
docker compose up -d --build
bash scripts/smoke_test.sh
curl -s http://localhost:8080/health
```

Then read, in this order:

1. **[docs/ARCHITECTURE.md](docs/ARCHITECTURE.md)** — the system as a whole:
   topology, service boundaries, the money-movement correctness rules, the
   event-driven design, resilience stack, and every deliberate
   simplification with its upgrade path.
2. **[docs/CODEBASE_GUIDE.md](docs/CODEBASE_GUIDE.md)** — where things live,
   the `handler -> service -> repository` layering, how to add a new gRPC
   method / domain event / service.
3. **[docs/API.md](docs/API.md)** — the full HTTP surface, endpoint by
   endpoint, with request/response examples and the error model.
4. **[docs/OPERATIONS.md](docs/OPERATIONS.md)** — running it, observing it
   (logs/metrics/traces/alerts), an incident-response playbook, and
   real capacity-planning math for scaling this toward genuinely high load.
5. **[docs/GOLANG_GUIDE.md](docs/GOLANG_GUIDE.md)** — the Go language
   mechanics this codebase leans on (goroutines, context, interfaces,
   generics, embedding, error wrapping), each explained against real code
   in this repo, not generic tutorial content.
6. **[docs/SYSTEM_DESIGN.md](docs/SYSTEM_DESIGN.md)** — every pattern here
   mapped to the design problem it solves, with the trade-offs made
   explicit.

## Service inventory

| Service | Role | Transport | Owns |
|---|---|---|---|
| `gateway` | HTTP edge: JWT auth, distributed rate limiting, routing, error normalization | HTTP in / gRPC out | nothing (stateless) |
| `auth` | Login / register / refresh, issues JWTs | gRPC | nothing — delegates to `user` |
| `user` | Identity + credentials | gRPC | `user_db` |
| `wallet` | Ledger: deposit / withdraw / transfer, concurrency-safe | gRPC | `wallet_db` |
| `billing` | Invoices; orchestrates payment against `wallet` | gRPC | `billing_db` |
| `notification` | Kafka consumer → notification log | gRPC (read) + Kafka | `notification_db` |
| `analytics` | Kafka consumer → daily aggregate metrics | gRPC (read) + Kafka | `analytics_db` |
| `risk` | Fraud checks on every outgoing payment: amount, velocity and daily limits, blocklist | gRPC | `risk_db` + Redis counters |
| `audit` | Kafka consumer → append-only, hash-chained log of every event, with tamper verification | gRPC (admin) + Kafka | `audit_db` |
| `payments` | Card top-ups and payouts via an external PSP: signed webhooks, sagas with compensation (failed payouts refunded), reconciliation | gRPC + HTTP webhook | `payments_db` |
| `fx` | Currency conversion between a user's wallets: rates, quotes with TTL, single execution | gRPC | `fx_db` |
| `cards` | Debit card issuing: network authorizations as holds, clearing/reversal, late captures, freeze, MCC blocks | gRPC + HTTP (network) | `cards_db` |
| `recon` | Cross-service reconciliation: payments, payouts, fx and card captures vs the wallet ledger; balances, holds and double-entry books; alerting | gRPC (admin) | reads replicas |
| `psp-sim` | Stand-in card processor: async outcomes, HMAC-signed, retried and duplicated webhooks | HTTP | memory |

Infrastructure: Postgres (one instance, one database per service), Kafka
(KRaft, single broker), Consul (service discovery), Redis (distributed rate
limiting), Prometheus + Grafana (metrics), Jaeger (tracing).

## What's actually implemented

- **Money movement**: double-entry-style ledger, `SELECT ... FOR UPDATE`
  row locking, deadlock-safe fixed lock ordering on transfers, idempotency
  keys enforced by a unique index (Stripe-style, safe client retries).
- **Cross-service consistency**: billing → wallet payment is a saga
  (debit-then-commit, safely retriable), not a distributed transaction.
- **Event-driven side effects**: one Kafka topic, keyed by aggregate ID,
  fanned out to independent notification and analytics consumer groups,
  both idempotent under Kafka's at-least-once redelivery.
- **Resilience**: every inter-service gRPC call goes through retry
  (jittered backoff, transient-codes-only) + circuit breaker + OpenTelemetry
  propagation (`pkg/resilience`).
- **Distributed rate limiting**: Redis-backed token bucket at the gateway
  (correct across multiple gateway replicas — an in-memory limiter isn't).
- **Observability**: RED metrics + Prometheus + a provisioned Grafana
  dashboard, OpenTelemetry traces → Jaeger, structured logs correlated by
  request ID, SLO-shaped Prometheus alert rules.
- **Standardized error model**: every error response is
  `{"error": {"code", "message", "request_id"}}`; internal errors never leak
  raw messages past the edge (enforced by test).
- **12-factor config**: one env-var-based loader (`pkg/svcconfig`) used by
  every service.
- **Contract-first**: every service defined by a `.proto` first
  (`make proto` regenerates stubs).
- **Tested**: unit tests for pure logic (retry classification, JWT
  middleware, error mapping, amount validation), an end-to-end smoke test
  for everything that needs a real database/Kafka, and a k6 load test
  (`loadtest/gateway_load_test.js`) modeling both steady-state SLOs and a
  deliberate overload spike.
- **CI**: GitHub Actions (`.github/workflows/ci.yml`) — lint, vet, race-
  detector tests, a Docker build matrix across all seven services, and a
  Trivy vulnerability scan.
- **Deployable**: a single parameterized `Dockerfile.service` for all seven
  services, `docker-compose.yml` for local/dev, `deploy/k8s/` (Kustomize)
  for a cluster with HPAs, PodDisruptionBudgets, and resource limits.

See `docs/ARCHITECTURE.md` §11 for what's deliberately out of scope (no
mTLS/service mesh yet, no Alertmanager paging) and
why, each with a named upgrade path.

## Highload & chaos lab

```bash
make docker-up-highload                     # N replicas per service, LB, PgBouncer; per-IP limit lifted
make load-test-highload TARGET_RPS=3000     # open-model capacity test (k6)
make chaos                                  # kill replicas / Kafka / Redis / Postgres under traffic
```

Measured results, the bottlenecks each step uncovered and how they were
fixed: `docs/OPERATIONS.md` §5a.

## Local development

Prerequisites: Go 1.25+, Docker + Docker Compose.

```bash
make build          # go build every service into bin/
make test           # unit tests, -race
make test-e2e       # scripts/smoke_test.sh against a running stack
make load-test      # k6 load test against a running stack
make proto          # regenerate *.pb.go after editing a .proto (needs `make tools` once)
make docker-up      # docker compose up -d --build
make docker-down    # docker compose down -v
```

Dependencies are vendored (`vendor/`) so builds don't depend on module
proxy availability — see `docs/ARCHITECTURE.md` §11 for why, and
`docs/GOLANG_GUIDE.md` §11 for the debugging story behind that choice.
