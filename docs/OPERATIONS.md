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

**Symptom: top-ups stuck in `pending` / `captured`, or in `review`**
`pending` older than `PAYMENTS_RECONCILE_AFTER_SECONDS` means no webhook
arrived; the reconciler asks the PSP every 5 s (check payments-service logs
for "reconcile", and that the PSP is reachable). After 5 minutes with no
charge at the PSP the payment is failed (`psp_no_charge`). `captured` means
the card was charged but the wallet credit failed (wallet-service down):
the reconciler retries the idempotent deposit until it lands. `review` =
the PSP charged a different amount: refund or credit manually, never by
editing the row's status alone.

**Symptom: payouts stuck in `debited` or `reversing`**
`debited`: the wallet was charged and the PSP has not confirmed; the
reconciler asks the PSP and re-sends payouts it never received (idempotent
by payout id). `reversing`: the PSP failed the payout and the refund to the
wallet has not landed (wallet-service down); the reconciler retries it.
Neither needs manual action unless it persists; never refund by hand while
a payout is `reversing` (the automatic refund would double it - it is
idempotent only against itself).

**Alert: `ReconciliationDiscrepancy`**
`GET /api/v1/admin/recon` lists the ids. Read each as "the owner says X
moved, the ledger says Y":
- `topups`: completed payment without its `payment:<id>` deposit (credit
  the user via the reconciler path, never by hand-editing balances) or a
  deposit with no completed payment (find who wrote it: `idempotency_key`,
  audit log by wallet id).
- `payouts`: net of `payout:<id>` debit minus `payout-reversal:<id>`
  refund differs from the payout's final status.
- `fx`: an executed quote whose `fx:<id>` exchange row is missing or of
  another amount. Real example from the lab (finding 12): a quote "executed"
  against a client's 1-cent withdraw; voided the quote's execution fields
  since no money had moved for it.
- `balances`: a wallet's balance differs from its ledger sum - nothing in
  the code path does that; treat as tampering, check the audit log.
In-flight records (captured payments, pending/debited/reversing payouts,
claimed quotes) are skipped, so a discrepancy that persists 10 min is real.

**Symptom: `GET /api/v1/admin/audit/verify` returns `ok: false`**
Treat as a security incident, not a bug: a stored event changed after it was
written. Records from `broken_at_seq` on cannot be trusted; earlier ones can.
Do not "fix" the row (the table is append-only by trigger; editing it needs a
superuser disabling that trigger, which is itself the finding). Compare with
the source of truth (wallet ledger, `domain-events` if still retained) and
with the last `head_hash` recorded outside the database.

**Symptom: events in `domain-events.dlq`**
A consumer met an event it can never process (malformed envelope or payload)
and parked it there instead of blocking its partition. Each message carries
`dlq-error`, `dlq-consumer-group` and `dlq-source` (topic/partition/offset)
headers:
`kafka-console-consumer.sh --bootstrap-server kafka:9092 --topic domain-events.dlq --from-beginning --property print.headers=true`.
Fix the producer or the consumer, then re-publish the payload to
`domain-events`; consumers dedupe by event ID, so a replay is safe. Transient
failures (database down) never go to the DLQ: the consumer retries in place
and the incident shows as consumer lag.

**Symptom: 429 rate-limited responses under normal-looking traffic**
1. Authenticated routes are limited per user, so one user's 429s are that
   user's own traffic (a retry loop in a client?). `/auth/*` and `/admin/*`
   are per IP: many logins from one corporate NAT/CGNAT share a bucket there.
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
Numbers below are back-of-envelope, the kind you'd sketch on a whiteboard — see
`docs/SYSTEM_DESIGN.md` for the trade-offs behind them.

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
    database-per-service boundary already in place, not a redesign. The key trade-off: cross-shard transactions (a transfer between two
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

## 5a. Measured: highload & chaos lab (2026-12)

Everything below was measured on one 16-core / 15 GB laptop running the whole
stack *and* the load generator. Absolute numbers are this machine's; the method
and the order in which bottlenecks appeared are the transferable part.

### How to run an experiment

```bash
make docker-up-highload                       # per-IP limit lifted: k6 sends from one IP
make load-test-highload TARGET_RPS=3000 DURATION=2m USERS=1000
WALLET_REPLICAS=6 make docker-up-highload     # change one variable, re-run, compare
make chaos                                    # faults under live traffic + invariants
```

`loadtest/highload.js` is an **open model** (`ramping-arrival-rate`): k6 starts
TARGET_RPS requests per second whether or not responses come back. A closed
model ("N VUs in a loop", `gateway_load_test.js`) slows its own load down when
the system slows, hiding saturation (coordinated omission). Read a run as:
`http_req_failed` = correctness, p95/p99 = latency SLO, `dropped_iterations` > 0
= the system (or the load generator) could not keep up with TARGET_RPS.
Results land in `loadtest/results/` (git-ignored).

While a run is going, the things worth watching: Grafana (`:3000`),
`outbox_pending_events` in Prometheus, PgBouncer `SHOW POOLS`/`SHOW STATS`
(`docker compose exec -e PGPASSWORD=password pgbouncer psql -h 127.0.0.1 -U postgres pgbouncer`)
and Postgres wait events:
`select wait_event_type, wait_event, count(*) from pg_stat_activity where state='active' group by 1,2;`

### What each step found

| Step | Run | Result | Bottleneck found → fix |
|---|---|---|---|
| 0 | baseline, 1 replica each, 20 VUs closed model | deposit p95 24 ms, 0 errors | spike phase 95% `429` from one IP: limiter, not capacity, was measured |
| 1 | — (code review before scaling) | — | `DiscoverAndDial` resolved **one** Consul address at startup: replicas added zero capacity, a dead replica was never routed around; replicas shared one Consul ID, so one replica's shutdown deregistered all → Consul resolver + `round_robin`, per-replica IDs/IPs |
| 2 | chaos, Kafka down | events lost, requests blocked on Kafka | dual write (commit, then publish) → **transactional outbox** (`pkg/outbox`) in wallet/user/billing |
| 3 | chaos, Redis down | throughput fell from ~3k to 437 req/20 s, timeouts | "fail-open" limiter still waited go-redis's 5 s dial/3 retries per request → 50 ms budget + circuit breaker |
| 4 | 1000 rps | **0 errors, p95 12 ms, p99 52 ms** | — |
| 5 | 3000 rps | 4.6% errors | Postgres `too many clients` (13 replicas × pool 20 > 100), and nginx turned ~1.8k gateway 503s into ~13k errors on *every* route (`proxy_next_upstream http_503` counts toward `max_fails`, so both gateways were marked down) → **PgBouncer** (transaction mode), LB retries only on connection errors |
| 6 | 3000 rps | 0 errors, p95 1.0 s | queueing on wallet_db: pool of 25 shared server connections; Postgres waits were `LWLock:WALWrite` / `IO:WALSync` |
| 7 | 3000 rps + `commit_delay` | p50 deposit 16 → 200 ms | **hypothesis rejected**, reverted. `pg_test_fsync`: this disk does ~72 fdatasync/s (13.8 ms each) |
| 8 | 3000 rps, `wal_sync_method=open_datasync` (202/s measured), pool 80 | **0 errors, p95 238 ms, p99 618 ms**; ~1.5% iterations dropped | remaining ceiling = fsync latency of a consumer disk + k6 sharing the CPU |
| 9 | analytics_db refused connections for 15 s while deposits kept flowing | **150 of 150 events lost** to analytics | the consumer "skipped without committing" failed events, but kafka-go's reader had already moved past them, so the next successful commit skipped them for good → retry in place with backoff, `Permanent` errors to `domain-events.dlq`; re-run: 0 lost, now a chaos fault |
| 10 | audit-service stopped under 400 rps, restarted with a 10.8k-event backlog | money-path deposit p95 7 ms during catch-up, same as without audit; catch-up ~350 events/s | hypothesis "per-event fsync of the audit chain starves wallet writes on the shared disk" **rejected**. One chaos run showed probe throughput falling ~3x during the analytics-DB fault (100% success); not reproduced in isolation, open |
| 11 | code review while adding fx | `Transfer` from a USD to a KZT wallet moved cents 1:1 ($100 arrived as 100 KZT) | transfers require equal currencies; conversion only through fx quotes |
| 12 | attack: withdraw with `Idempotency-Key: fx:<quote id>`, then execute the quote | quote marked executed, **no conversion happened** (wallet replayed the 1-cent withdraw as "done") | client keys namespaced (`client:`), a replayed key must match the operation type and amount; recon later flagged the damaged quote by id |
| 13 | code review | billing passed the client's key to the wallet debit: a retried payment without `Idempotency-Key` could charge twice | billing derives `invoice:<id>` itself |
| 14 | 80 concurrent deposits, 4 per Idempotency-Key | money correct, but **59 of 80 callers got 500** for a request that succeeded | both requests missed the key before locking; the second hit the unique index → wallet rows locked before the key lookup: 80/80 `200`, one ledger row per key |
| 15 | code review after fx | analytics summed USD cents and KZT tiyn into one `wallet_tx_deposit` | wallet events carry the currency; money metrics are `<name>:<CUR>` |
| 16 | stack restarted after a week offline | nothing started: Consul refused ("offline for more than server_rejoin_age_max 168h") | Consul keeps no state (tmpfs); registrations are ephemeral anyway |
| 17 | 20 concurrent withdraws, 10 fail with insufficient funds | **every** user on that gateway got `503` for 10 s | the breaker counted business errors ("no") as dependency failures → only infrastructure codes count |
| 18 | `docker compose pause wallet-service` | `500` after 8 s | retry returned a bare context error → mapped to `504` (outcome unknown, retry with the same key) |
| 19 | audit-service stopped while 600 RPS of traffic ran, then restarted | catch-up at ~368 events/s: one advisory-locked, fsync'd transaction per event | `RunBatch` + `HandleBatch`: up to 500 events per transaction, one lock and one fsync. 22,875-event backlog drained in ~3 s (>7,000 events/s), chain verifies |
| 20 | Kafka as 3 brokers (RF 3, min.insync 2, acks=all), the partition-0 leader killed under 300 rps (`make chaos-kafka`) | first two runs passed without the broker ever dying: `docker compose kill kafka-2` without the override file names no service, and the error went to /dev/null | the test now asserts the fault happened (container down, leadership moved). Real result: leader 2 -> 3, ISR 3 -> 2, 0 of 9,888 events lost, 100% of client requests OK; same with the bootstrap broker killed. A chaos test that does not check its fault proves nothing |

Chaos (`make chaos`, final config): SIGKILL of a wallet or user replica, graceful
stop of a gateway, Redis down, Kafka down 30 s — **100% of probe requests
succeeded** in each; Postgres restart (single instance, no HA) ~99% with
self-recovery. Invariants held every run: every wallet balance equals its ledger
sum, and ledger rows written during the run == events processed by analytics
(none lost through outbox → Kafka → consumer).

### Where the next 10x comes from

- **Disk**: commits are fsync-bound. Server NVMe with power-loss protection or a
  cloud volume does fsync in 0.05–1 ms vs 14 ms here; that alone is the largest
  single multiplier available. `synchronous_commit=off` would also be faster and
  is deliberately **not** used: it can lose payments already confirmed to clients.
- **Separate the load generator** from the system under test (k6 on another
  host, or distributed k6) before reading any number above ~3k rps.
- **Postgres HA + read replica**: balance reads (45% of the mix) share the write
  pool today; routing them to a replica takes them off the fsync queue.
- **Wallet shards**: the code shards (`internal/wallet/shard`; the stand runs 2).
  Growing N needs the range move described in `docs/ARCHITECTURE.md` §5a, which
  is not automated yet.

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
