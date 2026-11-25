# Operations Runbook

## 1. Running it locally

```bash
docker compose up -d --build
bash scripts/smoke_test.sh          # verifies every endpoint end-to-end
```

- Gateway: http://localhost:8080
- Consul UI: http://localhost:8500
- Jaeger UI: http://localhost:16686
- Prometheus: http://localhost:19090 (remapped from 9090 to dodge shared-host port
  collisions during development — change back to `9090:9090` in `docker-compose.yml`
  if that port is free on your machine)
- Grafana: http://localhost:3000 (anonymous access enabled for local dev; admin/admin)
- Postgres: `localhost:15432` (also remapped — see `docker-compose.yml` comments)

Tear down: `docker compose down -v` (the `-v` also drops the Postgres volume — omit
it to keep data across restarts).

**If a host port is already taken** (this happens often on shared machines): edit
the `ports:` mapping for that service in `docker-compose.yml` — only the left side
(host port) needs to change, every service reaches every other service by its
compose service name on the internal Docker network regardless of host port
remapping.

## 2. Startup ordering

`docker-compose.yml` encodes the real dependency graph via `depends_on` with health
conditions:

```
consul, postgres, redis, kafka (all healthy)
  -> kafka-init (creates the domain-events topic, must exit 0)
  -> user, wallet, billing, notification, analytics (need postgres + kafka-init)
       -> auth (needs user, since it validates credentials through it)
            -> gateway (needs all six domain services to have at least started;
                        it discovers them through Consul with its own retry loop,
                        so "started" not "healthy" is sufficient here)
```

If a service is stuck in a restart loop, check dependency order first —
`docker compose logs <service>` and look for "waiting for dependency to register"
(expected during startup, should resolve within ~40s) versus a hard failure.

## 3. Observability in practice

### Logs
Structured JSON, one line per event, correlated by `request_id`:
```bash
docker compose logs -f gateway-service | grep <request_id>
docker compose logs | grep <request_id>   # follow it across every service it touched
```
Every error response includes its `request_id` — that's the first thing to grep for
when a user reports a problem.

### Metrics & dashboards
Prometheus scrapes every service's `/metrics` every 5s
(`deploy/observability/prometheus.yml`). The provisioned Grafana dashboard
("Gateway Mesh - RED Overview") shows request rate, error rate, and p50/p95/p99
latency for both HTTP (gateway) and gRPC (every service) out of the box — no manual
setup needed after `docker compose up`.

### Traces
Every request gets a trace starting at the gateway's Gin middleware and continuing
through every gRPC hop it makes (`otelgrpc` propagates the trace context
automatically). Find a slow or failed request in Jaeger by service name + time range,
or paste a `request_id` from the logs — the two are correlated because both are
attached to the same request context.

### Alerts
`deploy/observability/alert_rules.yml` defines four SLO-shaped rules (service down,
HTTP 5xx rate > 5%, HTTP p99 > 1s, gRPC error rate > 10% per service). View firing
alerts at Prometheus → Alerts. No Alertmanager is wired up in this repo (no real
paging destination in a demo) — see `docs/ARCHITECTURE.md` §11 for the wiring path.

## 4. Incident response playbook

**Symptom: gateway returning 503 / `UPSTREAM_UNAVAILABLE` for one specific route**
1. Which downstream? The error message names it. Check that service's `/health` and
   logs directly.
2. Check Consul (http://localhost:8500) — is the service registered and passing its
   health check? If not, that's the root cause; check why the service process isn't
   listening (crash loop, still starting, DB connection failure at boot).
3. If the service IS healthy in Consul but the gateway still can't reach it: the
   circuit breaker for that dependency may be open (5 consecutive failures trips it,
   10s cooldown before it starts probing again — see `pkg/resilience`). This
   self-heals; if it's flapping continuously, the dependency is genuinely unstable,
   not just momentarily slow.

**Symptom: elevated p99 latency on one endpoint**
1. Grafana dashboard → which service's gRPC p99 is elevated? Jump to Jaeger, filter
   by that service, sort by duration, open the slowest trace — the span breakdown
   shows exactly which downstream call (or DB query) is the actual bottleneck.
2. Common culprits in this codebase specifically: a `SELECT ... FOR UPDATE` on a
   wallet row that's contended (many concurrent operations on the *same* wallet —
   expected under adversarial load, unusual under normal traffic where different
   users touch different wallets and Postgres's row-level locking doesn't serialize
   unrelated wallets at all), or a Kafka consumer lag building up (check
   `notification-service`/`analytics-service` — a growing gap between "event
   published" and "notification/metric appears" means the consumer is falling
   behind, not stuck: it can't stop retrying without an unrecoverable error, so a
   stuck consumer instead shows as elevated *end-to-end* latency for that async
   effect while the gRPC path itself stays fast).

**Symptom: 429 rate-limited responses under normal-looking traffic**
1. `pkg/ratelimit` is per-client-IP. If many real users share one IP (corporate
   NAT, a mobile carrier's CGNAT), they share one bucket — this is the classic
   trade-off of IP-based limiting. See `docs/ARCHITECTURE.md` §11 for the
   per-user-post-auth upgrade path.
2. Check `RATE_LIMIT_RPS` / `RATE_LIMIT_BURST` env vars are set as intended for the
   environment — a lower value is appropriate for a public demo than for internal
   load testing.

**Symptom: a migration failed on deploy**
Every service runs its own migrations on boot (`pkg/bootstrap`, idempotent —
already-applied versions are skipped). A failed migration crashes that service's
process immediately (it never starts serving with a schema it doesn't trust) —
check that service's logs for the SQL error, fix the migration file, redeploy. Since
each service has its own database (`docs/ARCHITECTURE.md` §6), a broken migration
in one service never blocks the others from starting.

## 5. Capacity planning: from "it works on my laptop" to "millions of requests"

This is a genuinely useful exercise to work through, not just a claim to make.
Numbers below are back-of-envelope, the kind you'd sketch on a whiteboard in a system
design interview — see `docs/SYSTEM_DESIGN.md` for how to present this reasoning.

**Step 1 — define the target.** "Millions of requests" needs a time unit.
"1 million requests/day" ≈ 12 req/s average, ≈ 60-120 req/s at a realistic 5-10x
peak/average ratio (traffic isn't flat — see the "spike" scenario in
`loadtest/gateway_load_test.js`, which is deliberately about *bursts*, not sustained
average). "1 million requests/minute" is a completely different, much harder
problem (~17,000 req/s sustained) — always nail down which one you mean before
sizing anything.

**Step 2 — find the actual bottleneck, don't guess.** The k6 run in
`loadtest/gateway_load_test.js` measured this system, on one machine, running every
service as a single replica, sustaining low thousands of req/s on cheap operations
(profile fetch, deposit) with p95 latency in the tens of milliseconds — see
`loadtest/gateway_load_test.js`'s comment block and the recorded thresholds for the
exact numbers from the last run.

Measured on this repo's own docker-compose stack (single replica of every service,
one laptop-class machine, all 7 app containers + Postgres + Kafka + Redis + Consul
competing for the same CPU): **679,433 HTTP requests, 664,772 full user-journey
iterations (login → profile → wallet → deposit → occasional invoice pay), zero
interrupted iterations, in 4m09s** — a sustained ~2,700 req/s average across both the
steady-state and spike phases combined. During the steady-state phase specifically
(20 concurrent sessions, the number the SLOs are judged against): login p95 ≈ 59ms,
deposit p95 ≈ 17ms, pay-invoice p95 ≈ 33ms — all comfortably inside the thresholds
declared in the script (p95 < 300/400/500ms respectively). During the deliberate
150-VU spike, 98.5% of requests came back `429 RATE_LIMITED` — the token bucket
correctly rejecting load far past its configured budget instead of letting it
degrade every other service's connection pools. Re-run it yourself with
`make load-test` after `docker compose up -d`; these numbers will move with your
hardware, but the *shape* (steady-state comfortably under SLO, spike rejected
cleanly rather than cascading) is the thing to reproduce and reason about, not the
literal req/s figure.

The wallet ledger's `SELECT ... FOR UPDATE` is the
one operation in this codebase that's *architecturally* serializing (per wallet, not
globally) — two deposits to two different wallets never contend, but ten concurrent
operations on the *same* wallet do, by design (that's the correctness mechanism, not
a bug). For a target where a small number of "hot" wallets receive disproportionate
traffic (a payroll account, a popular merchant), that specific row's throughput is
the ceiling no amount of horizontal scaling removes — sharding that hot wallet's
writes further (e.g. per-sub-ledger reconciliation) is the real answer, not "add more
gateway pods."

**Step 3 — scale the stateless tier horizontally.** `gateway`, `auth`,
`notification`, `analytics` (read side) keep no in-process state (rate limiting lives
in Redis, not memory — see the `pkg/ratelimit` design note in
`docs/ARCHITECTURE.md` §11 about exactly this) — this is *why* the rate limiter had
to move off in-memory storage. `deploy/k8s`'s HorizontalPodAutoscalers scale gateway
and wallet more aggressively (min 2 / max 10) than the lighter-traffic services
(min 1 / max 5) precisely because gateway and wallet sit on the hot path of every
money-moving request.

**Step 4 — scale the stateful tier deliberately, not automatically.** Postgres and
Kafka don't autoscale the way stateless pods do:
- **Postgres**: read replicas for read-heavy paths (e.g. `ListInvoices`,
  `ListTransactions` could read from a replica; writes always go to the primary).
  Connection pooling is already sized conservatively per instance
  (`pkg/db.Connect`: 20 max / 2 min per pod) specifically so N horizontally-scaled
  pods don't each open unboundedly many connections and exhaust Postgres's own
  `max_connections` — at real scale this graduates to an external pooler
  (PgBouncer) in front of Postgres.
  - **Sharding is the honest next step, not a footnote.** Read replicas fix read
    throughput but every write for a given wallet still serializes through one
    primary. At "millions of transactions/day" against one hot shard, the standard
    move is sharding wallets across N physical Postgres instances by a hash of
    `user_id` (or `wallet_id`) — each shard is a fully independent
    database-per-service instance, so this is a natural extension of the
    database-per-service boundary already in place, not a redesign. The trade-off
    to know cold for an interview: cross-shard transactions (a transfer between two
    wallets on different shards) lose the single-Postgres-transaction guarantee this
    repo currently relies on (`docs/ARCHITECTURE.md` §5, rule 3's lock ordering)
    and need the same saga pattern billing→wallet already uses for
    cross-*service* consistency, just applied across shards instead of services.
- **Kafka**: this repo runs one broker with replication factor 1 (a laptop-scale
  choice, `docker-compose.yml`'s `kafka` service). Real durability at scale means 3+
  brokers, replication factor 3, `min.insync.replicas=2`, and more partitions on
  `domain-events` than the 3 provisioned here (`kafka-init` in `docker-compose.yml`)
  so more consumer instances can parallelize within a consumer group — partition
  count is the ceiling on a group's parallelism, a classic Kafka scaling gotcha.

**Step 5 — protect the system from itself under overload.** This is what the
resilience stack (`docs/ARCHITECTURE.md` §8) is actually *for*: at genuine
millions-of-requests scale, some dependency somewhere WILL degrade, and the question
is whether that cascades. The circuit breakers exist so a slow wallet-service doesn't
turn into every billing-service goroutine blocked waiting on it, which would turn
into the gateway running out of its own connection pool, which would turn into
*every* route failing, not just the money-related ones. The k6 spike scenario
exists specifically to observe this in practice rather than trust it in theory.

## 6. Scaling checklist (practical, not exhaustive)

- [ ] Move Postgres/Kafka/Redis/Consul off single-instance docker-compose containers
      onto managed or properly-clustered equivalents before any real traffic.
- [ ] Point `deploy/k8s` HPAs' target CPU utilization and min/max replicas at
      numbers backed by an actual load test against the target environment, not the
      defaults checked in here.
- [ ] Increase `domain-events`' partition count before scaling notification/analytics
      consumer replicas past the current partition count (3) — extra consumers in a
      group beyond the partition count sit idle.
- [ ] Move `RATE_LIMIT_RPS`/`RATE_LIMIT_BURST` from IP-keyed to user-keyed for
      authenticated routes if CGNAT/corporate-proxy false positives become a real
      problem (see §4 above).
- [ ] Wire `deploy/observability/alert_rules.yml` into a real Alertmanager +
      on-call rotation before this is anyone's actual production system.
