# Codebase Guide

Where things live, why they're organized this way, and how to extend the system
without breaking its invariants.

## 1. Directory map

```
cmd/<service>/main.go       - process entrypoint ONLY: wire dependencies, call
                               bootstrap.New/Start/WaitForShutdown, nothing else
internal/<service>/
  repository/                - the only code that touches this service's DB
  service/                   - business rules; depends on repository, never on
                                the transport layer above it
  handler/                   - gRPC transport adapter; maps domain errors to
                                grpc/codes, maps domain types to proto types
internal/gateway/
  gateway.go                 - router assembly (setupRouter), middleware chain
  handlers/                  - one file per domain (wallet_handler.go, ...),
                                HTTP <-> gRPC translation, ownership checks
  middleware/                - JWT auth, CORS, recovery, request logging
proto/<service>/*.proto      - the wire contract; edit this FIRST, then
                               `make proto` regenerates *.pb.go / *_grpc.pb.go
migrations/<service>/        - SQL migrations, go:embed'd into that service's
                               binary (see embed.go in each directory)
pkg/                          - shared kernel, used by every service (see §3)
deploy/                       - docker-compose support files, k8s manifests,
                                 Prometheus/Grafana config
scripts/smoke_test.sh         - the end-to-end test; run it after any change
                                 that touches more than one service
loadtest/                     - k6 load test
docs/                         - you are here
```

## 2. The layering rule, and why it's enforced structurally

`handler -> service -> repository`, inward only. A handler never runs a SQL query;
a repository never knows about gRPC or HTTP. This isn't just convention — check
`internal/wallet/`: `repository` has zero imports from `service` or `handler`,
`service` imports `repository` but nothing above it. If you're tempted to have a
handler call the repository directly "just this once," that's the layering telling
you the operation belongs in the service layer.

Cross-service access is **contracts only**: nothing outside `internal/wallet/`
imports `internal/wallet/repository`. If billing-service needs wallet data, it calls
wallet-service over gRPC (`cmd/billing/main.go` dials it via
`resilience.DiscoverAndDial`), full stop — never a direct DB connection to
`wallet_db`, even though technically nothing stops one Postgres client from
connecting to another service's database. Maintaining this by discipline (not a
network-level firewall) is the current state; a stricter setup would put each
service's database behind its own network policy so a misconfigured connection
string can't even attempt it.

## 3. The shared kernel (`pkg/`)

Every one of these exists because the same problem showed up in 3+ services and
copy-pasting it 5 times would have drifted. Read them once, use them everywhere:

| Package | What it solves | Used by |
|---|---|---|
| `pkg/svcconfig` | one env-var config loader, 12-factor, replaces 3 divergent loaders the repo used to have | all 7 services |
| `pkg/bootstrap` | the boot sequence: config → logger → tracer → metrics → (optional) DB+migrate → gRPC server with the standard interceptor chain → Consul registration → health/metrics HTTP → graceful shutdown | all 6 backend services (not gateway — gateway has no gRPC server of its own) |
| `pkg/db` | pgxpool connection + golang-migrate wiring | any service with `UsesDB: true` |
| `pkg/registry` | thin Consul client (register/discover/deregister) | bootstrap, gateway |
| `pkg/resilience` | gRPC client dial with retry + circuit breaker + otel, plus Consul-discovery-with-retry | every inter-service caller |
| `pkg/eventbus` + `pkg/events` | Kafka producer/consumer wrapper + the domain event envelope | user/wallet/billing (publish), notification/analytics (consume) |
| `pkg/telemetry` | zap logger construction, Prometheus RED metrics (HTTP + gRPC), OTel tracer setup, request-ID middleware | all services |
| `pkg/apperr` | gRPC status → stable external JSON error shape | gateway handlers |
| `pkg/ratelimit` | Redis-backed distributed token bucket | gateway only |

If you're adding an 8th service, your `cmd/foo/main.go` should look almost exactly
like `cmd/notification/main.go` (if it needs Kafka) or `cmd/user/main.go` (if it
just needs a DB) — copy the closest match, not `cmd/gateway/main.go` (structurally
different, HTTP not gRPC) or `cmd/auth/main.go` (no DB of its own).

## 4. Adding a new gRPC method to an existing service

1. Edit `proto/<service>/<service>.proto` — add the RPC and its messages.
2. `make proto` (needs `protoc-gen-go` / `protoc-gen-go-grpc` on `PATH` — `make tools`
   installs them). This regenerates `<service>.pb.go` and `<service>_grpc.pb.go` in
   place.
3. Implement it in `internal/<service>/repository` (if it touches data),
   `internal/<service>/service` (business rule), `internal/<service>/handler` (wire
   it into the `<Service>Server` interface — the compiler will tell you it's missing
   if you forget, since the generated `Unimplemented<Service>Server` embed only
   covers methods you haven't overridden).
4. If the gateway should expose it over HTTP: add a handler function in
   `internal/gateway/handlers/<domain>_handler.go` and a route in
   `internal/gateway/gateway.go`'s `setupRouter`.
5. Run `go build ./...`, `go test ./...`, then `scripts/smoke_test.sh` against a
   running stack.

## 5. Adding a new domain event

1. Add the type constant and payload struct to `pkg/events/event.go`.
2. Publish it from whichever service owns that aggregate — call
   `publisher.Publish(ctx, events.TypeYourEvent, aggregateID, traceID, payload)`
   after the state-changing DB write commits, not before (never publish an event for
   a change that might still roll back).
3. Any consumer that cares adds a `case events.TypeYourEvent:` branch to its
   `HandleEvent` switch (see `internal/notification/service/service.go` or
   `internal/analytics/service/service.go`) and decode-and-act. Unrecognized types
   are ignored by design — you don't need to touch every existing consumer.
4. If the consumer's action needs to be idempotent under redelivery (it always
   does — delivery is at-least-once, see `docs/ARCHITECTURE.md` §7), make sure the
   write is either a naturally-idempotent upsert/unique-insert, or check-then-write
   inside one transaction like `analytics.RecordEvent` does.

## 6. Adding a brand-new service

1. `proto/<name>/<name>.proto` + `make proto`.
2. `migrations/<name>/0001_init.up.sql` + `.down.sql` + `embed.go` (copy an
   existing one, change the package doc comment).
3. `internal/<name>/{repository,service,handler}` following §2.
4. `cmd/<name>/main.go` following §3.
5. Add its default ports to `pkg/svcconfig/config.go`'s `defaultPorts` map (pick the
   next unused `5005X` / `800X` pair).
6. Add it to `docker-compose.yml` (build block + environment + depends_on) and
   `deploy/observability/prometheus.yml` (a new scrape job).
7. Add it to `Makefile`'s `SERVICES`/`PROTO_SERVICES` lists.
8. If the gateway should expose it: wire a client in
   `internal/gateway/handlers/clients.go` and routes as in §4.

## 7. Testing philosophy in this repo

- **Unit tests** (`go test ./...`) cover pure logic that doesn't need a database:
  amount validation (`internal/wallet/service/service_test.go`), the gRPC retry
  interceptor's code-classification (`pkg/resilience/grpcclient_test.go`), JWT
  middleware (`internal/gateway/middleware/jwt_auth_test.go`), and the error-mapping
  table including the "never leak internal details" invariant
  (`pkg/apperr/apperr_test.go`).
- **The SQL-heavy logic (ledger correctness, idempotency, deadlock-safe locking) is
  deliberately NOT unit-tested against a mocked repository.** A mock would test that
  the mock behaves as programmed, not that the actual SQL is correct — and the SQL
  correctness is the entire point of that code. It's exercised end-to-end against a
  real Postgres by `scripts/smoke_test.sh` instead (idempotent replay, over-withdraw
  rejection, cross-wallet transfer, cross-service invoice payment are all asserted
  there). If you add real ledger logic, extend that script, or add a Postgres-backed
  integration test using `testcontainers-go` (already in `go.sum` transitively via
  golang-migrate's test deps, not yet wired up as an actual test suite — a good next
  step if this repo grows).
- Run `scripts/smoke_test.sh` against a running `docker compose up` stack after any
  change that touches more than one service, or anything DB/Kafka related — it
  caught three real integration bugs during development (shared-database migration
  collision, Kafka auto-create race, gRPC keepalive mismatch) that no unit test could
  have.

## 8. Where the "learning" documents live

- `docs/ARCHITECTURE.md` — the system as a whole, why it's shaped this way, and
  every deliberate simplification with its upgrade path.
- `docs/API.md` — the HTTP surface, endpoint by endpoint.
- `docs/OPERATIONS.md` — running it, observing it, scaling it, on-call basics.
- `docs/GOLANG_GUIDE.md` — the Go language mechanics this codebase leans on,
  explained with real file/line references, not generic tutorial content.
- `docs/SYSTEM_DESIGN.md` — how every pattern here maps onto a system design
  interview answer, with the trade-offs made explicit.
