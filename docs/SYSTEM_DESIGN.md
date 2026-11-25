# System Design: How This Project Maps to Interview Topics

Every pattern in this repo is here because it answers a real system design
interview question, not because it's impressive-looking. This document is the
translation layer: pattern in the code → the interview topic it demonstrates →
how to talk about the trade-off out loud.

## How to use this document

In an interview, the strongest answer to "design a payment system" isn't reciting
buzzwords — it's picking the right trade-off *for the stated constraints* and being
able to defend it against the obvious alternative. Each section below gives you
both sides.

## 1. Monolith vs. microservices — and why this isn't a monolith

**The naive question**: "why not just build this as one service with one
database?" **The honest answer**: for the actual scope here (six bounded
contexts, one team), a monolith would genuinely be *simpler and faster to build* —
microservices are a scaling-the-organization pattern as much as a scaling-the-system
one (Conway's Law: service boundaries should track team boundaries). The reason
this repo *is* split up is that the point is to practice and demonstrate the
patterns that only exist once you're distributed: service discovery, inter-service
resilience, eventual consistency, saga orchestration. In a real interview, say this
explicitly — proposing microservices for a two-person startup's MVP is a smell, not
a strength, and interviewers notice when a candidate defaults to
"microservices, obviously" without being asked to justify it.

**What earns the split here**: each service (`docs/ARCHITECTURE.md` §3) has a
distinct data-consistency requirement (wallet needs strict transactional
correctness; analytics tolerates eventual consistency and even data loss on a bad
day) and a distinct scaling profile (wallet is on every money-moving request's hot
path; analytics is read-rarely). Different consistency/scaling needs per bounded
context is the actual justification for a service boundary — not "it's a different
noun."

## 2. CAP theorem, applied concretely instead of recited

CAP says you can't have Consistency, Availability, and Partition tolerance all at
once when an actual partition happens — a network split is not optional to plan for
in a distributed system, so the real choice is C vs. A during a partition.

This repo makes *different* choices in different places, which is the point — CAP
isn't a single answer for "the system," it's a per-subsystem decision:

- **Wallet balance reads/writes**: consistency-favoring. A `SELECT ... FOR UPDATE`
  inside a single Postgres instance is strongly consistent by construction (one
  primary, no partition to reason about *within* that instance) — the trade-off is
  made one level up, in whether wallet-service itself is reachable at all (if
  wallet-service's single Postgres primary is down, wallet-service correctly refuses
  writes rather than accepting them somewhere inconsistent — see §5's sharding note
  for what changes once wallet data spans multiple primaries).
- **Kafka event consumption (notification, analytics)**: availability-favoring. If a
  consumer is down, events queue in Kafka rather than blocking the publisher —
  wallet-service publishing `wallet.transaction_completed` doesn't wait for
  notification-service to be up, and a temporarily-stale analytics dashboard is an
  acceptable cost for that.
- **The overall billing→wallet payment saga**: this is the interesting one — it's
  neither purely C nor purely A, it's a *deliberately relaxed consistency window*
  (§4 below) with an explicit mechanism (idempotency keys) for correctness once
  consistency is restored, rather than blocking availability until a distributed
  transaction coordinator confirms both sides.

**Interview framing**: "which one do you pick" is the wrong question to let stand —
answer with "it depends which piece of the system, here's the boundary and why,"
the way this repo actually does it.

## 3. Idempotency keys — the Stripe pattern, and why it's not optional here

Every money-moving mutation (`deposit`, `withdraw`, `transfer`, `pay invoice`)
accepts a client-supplied idempotency key (`docs/API.md`, implemented in
`internal/wallet/repository/wallet_repo.go`'s `findExistingTx` +
a unique index on `(wallet_id, idempotency_key)`). This is the same pattern
Stripe's API popularized: a client that times out waiting for a response has no way
to know whether the mutation actually happened server-side — retrying blindly risks
a double-charge, and *not* retrying risks a silently-failed payment the user thinks
went through. The idempotency key breaks the ambiguity: the client generates one key
per logical attempt (not per HTTP retry) and sends it on every retry of that
*same* logical attempt; the server treats a replayed key as "already handled,
here's the original result" rather than "new request."

**The interview trap**: "why not just make the operation naturally idempotent
instead (e.g., `SET balance = X` instead of `balance += X`)?" — because "set the
balance to X" doesn't compose: two concurrent deposits from different sources both
computing "current + my amount" client-side and issuing a `SET` would silently lose
one of them. Idempotency keys let the *operation* stay naturally non-idempotent
(`balance += amount`, which is what you actually want for concurrent safety — see
§7) while making *retries of a specific attempt* safe, which is a different and more
useful property than making the whole class of operation idempotent.

## 4. Saga pattern vs. two-phase commit — why billing→wallet isn't a distributed transaction

`docs/ARCHITECTURE.md` §4 walks the actual code path. The interview-ready version:

**Two-phase commit (2PC)** would let billing-service and wallet-service agree
atomically — but it needs a transaction coordinator both services trust, blocks
both participants' resources for the duration of the protocol (a prepared-but-
uncommitted transaction holds its locks), and doesn't survive a coordinator crash
gracefully (participants can be left blocked indefinitely, "in doubt"). It also
requires both resources to support the XA protocol or equivalent, which most
managed databases and virtually no external HTTP/gRPC APIs do — meaning 2PC across
service boundaries is rare in practice specifically because of this.

**The saga pattern (what this repo does)**: break the distributed transaction into a
sequence of local transactions, each with a compensating action if a later step
fails. Here specifically: debit the wallet first (the side effect that matters),
then mark the invoice paid second. If step two never happens, the system is
*temporarily* inconsistent (money moved, invoice still shows unpaid) but
*recoverable*: the idempotency key means a retry safely converges to the correct
final state without a coordinator, without holding locks across service
boundaries the whole time, and without either service being blocked waiting on the
other's commit.

**The honest cost to name out loud**: sagas trade a coordinator's atomicity guarantee
for a *temporary* inconsistency window plus the engineering discipline to make every
step's retry idempotent and to define what "compensate" means for every failure
mode. This repo's saga is unusually simple (a linear two-step happy path with one
compensating idea: "leave the invoice open, safe to retry") — a saga with three or
more services and real compensating actions (e.g. reversing a debit if a *later*
step fails, not just leaving something open) is significantly harder to reason
about, and is exactly the kind of complexity that makes "just use 2PC" tempting
again for systems that can actually afford it (fewer participants, all under your
control, latency budget allows blocking).

## 5. Database-per-service, and the sharding question it leads to

`docs/ARCHITECTURE.md` §6 covers the actual bug this surfaced (shared migration
bookkeeping across services). The deeper interview topic: database-per-service
solves *service* isolation, but doesn't by itself solve *scale* — one wallet_db
instance is still one primary, and every wallet write still serializes through it.

The natural next question an interviewer asks: **"how would you scale wallet_db past
one instance's write throughput?"** The honest answer, worked through in
`docs/OPERATIONS.md` §5: shard by a hash of `user_id`/`wallet_id` across N Postgres
instances. This is a natural extension of a boundary already in place (each shard
IS a full database-per-service instance, same schema, same migrations) rather than a
redesign — but it reopens the exact consistency question §4 already answered once:
a transfer between two wallets on *different shards* can no longer use one Postgres
transaction's row locking (`docs/ARCHITECTURE.md` §5's fixed lock-ordering rule),
and needs the same saga treatment billing→wallet already uses, just one level
lower. Recognizing that "shard the hot store" and "distributed transaction problem"
are the same problem wearing two names is exactly the kind of connection a strong
system design answer draws explicitly.

## 6. Event-driven architecture: Kafka fan-out vs. synchronous calls

`docs/ARCHITECTURE.md` §7. The design question: should notification-service and
analytics-service be called synchronously (billing-service calls both directly, like
it calls wallet-service) or asynchronously (publish an event, let them consume
independently)?

**Why async here**: neither notification nor analytics is on the *critical path* of
"did the payment succeed" — a user doesn't need their notification sent before the
API call returns, and a slow/down analytics pipeline should never be able to fail a
payment. Coupling them synchronously would mean billing-service's request latency
and availability are now hostage to two services that have nothing to do with
whether the payment itself succeeded. This is the standard argument for
**decoupling the write path from side effects** via an event bus.

**The trade-off named honestly**: async means eventual consistency for those side
effects (a notification might arrive a few hundred milliseconds after the API
response, not atomically with it) and at-least-once delivery semantics that push the
idempotency burden onto every consumer (§3 of `docs/ARCHITECTURE.md` — this is why
`processed_events` exists in analytics-service specifically, not because it's
extra-careful, but because counters genuinely aren't idempotent the way a unique
insert is).

**One topic, many consumer groups, not one topic per consumer**: covered in
`docs/ARCHITECTURE.md` §7 — the interview-relevant reason to know is partition
count becomes the ceiling on parallelism *per consumer group independently*, so
under-provisioning partitions is a scaling mistake that doesn't show up until you
try to add a third consumer replica and it sits idle.

## 7. Concurrency control: pessimistic locking, and why not optimistic here

`SELECT ... FOR UPDATE` (`docs/ARCHITECTURE.md` §5) is **pessimistic** concurrency
control: acquire the lock before deciding, block competitors until you're done. The
alternative, **optimistic** concurrency control (read a version number, write with a
`WHERE version = $read_version` guard, retry on conflict), avoids holding a lock at
all — usually the better choice under *low* contention, since it never blocks.

**Why pessimistic wins for a wallet balance specifically**: financial correctness
needs the *check* (sufficient funds) and the *mutation* to be atomic, and a
wallet under real load is exactly the "high contention on a specific hot row"
case optimistic locking handles worst — a burst of concurrent operations on one
wallet would otherwise retry-storm against each other under an optimistic scheme,
each retry re-reading a version that's already stale again by the time it re-checks.
A short-held row lock that serializes them cleanly is the better fit here. This is a
genuinely good interview distinction to draw with a concrete example instead of
reciting "pessimistic is for high contention, optimistic is for low contention" as
disconnected trivia.

## 8. Resilience patterns: timeout, retry, circuit breaker — as a stack, not independently

`docs/ARCHITECTURE.md` §8. The interview-common mistake is treating these as three
separate, interchangeable techniques. They're actually layered, and each solves a
failure mode the others don't:

- **Timeout** bounds how long you wait for any single attempt — without it, a slow
  (not dead) dependency ties up your resources indefinitely.
- **Retry with backoff+jitter** handles *transient* failures (a momentary blip,
  a load balancer routing to a pod mid-restart) — but retrying a fundamentally
  broken or overloaded dependency just adds more load to something already
  struggling, which is why this repo's retry interceptor (`pkg/resilience`) only
  retries specific gRPC codes (`Unavailable`, `DeadlineExceeded`,
  `ResourceExhausted`), never `InvalidArgument` or `NotFound`.
- **Circuit breaker** handles the case retry alone makes *worse*: a dependency
  that's been failing consistently, not transiently. Without it, every caller keeps
  retrying (each retry itself taking a full timeout to fail) against something
  that's already down, multiplying load on a system that needs to recover, not
  receive more traffic. The breaker's "fail fast while open" behavior protects both
  the caller (no more wasted timeouts) and the struggling dependency (traffic drops
  instead of compounding).

Say this as a pipeline in an interview: timeout bounds one attempt, retry handles
transient failure of an attempt, circuit breaker handles sustained failure of the
*dependency* — each is necessary, none of them substitutes for the others.

## 9. Rate limiting: token bucket, and why it moved to Redis

`docs/ARCHITECTURE.md` §11, `docs/GOLANG_GUIDE.md` §8. Token bucket vs. the other
common algorithm, **fixed window counter** (count requests per fixed time window,
reset at the boundary): fixed window has a well-known edge-burst problem — a client
can send its full quota right at the end of one window and its full quota again
right at the start of the next, doubling the intended rate across the boundary.
Token bucket (or sliding window log/counter) avoids this by tracking a continuously
refilling budget instead of a hard reset. This repo's implementation
(`pkg/ratelimit/token_bucket.lua`) is a straightforward token bucket: capacity,
refill rate, and elapsed-time-based refill computed atomically in a Redis Lua script
so the check-and-decrement can't race across concurrent requests hitting different
gateway replicas simultaneously — see §8 of the Go guide for why "atomic within one
process" (a mutex) isn't sufficient once the limiter's state needs to be shared
across replicas.

## 10. Observability: the three pillars, and why alerts are defined but not wired to page anyone

`docs/ARCHITECTURE.md` §9. Logs, metrics, traces solve different questions:
metrics answer "is something wrong right now, in aggregate" (fast, cheap,
dashboard-friendly); traces answer "where exactly, in this *one* request, did it go
wrong" (the granular follow-up once metrics say *something's* wrong); logs answer
"what exactly happened, in detail, for this specific event" (the last-resort
grep when metrics+traces narrowed it down but you need the raw context). This repo
has all three correlated by one `request_id` threaded through every layer
specifically so the "metrics said p99 spiked → traces show which service → logs show
the exact error" workflow actually works end to end, not just in theory.

SLO-shaped alert rules exist (`deploy/observability/alert_rules.yml`) without
Alertmanager wired to page anyone — worth naming directly in an interview if asked
"is this production-ready": defining *what* should page (error budget burn, latency
SLO breach, service down) is a design decision independent of *how* it reaches a
human, and this repo demonstrates the former honestly without faking the latter
(there's no real on-call rotation to page in a demo, and pretending otherwise would
be worse than saying so).

## 11. A worked capacity-planning answer (the kind an interviewer actually wants to see)

See `docs/OPERATIONS.md` §5 for the full walkthrough with this project's own
numbers. The shape of a good answer, generalized:
1. Convert "millions of requests" into a concrete rate (per second), accounting for
   peak-to-average ratio — never leave this ambiguous.
2. Identify the actual bottleneck by *measuring*, not guessing (here: a load test,
   not a spreadsheet) — and be specific about *which* resource is the ceiling (a
   specific hot database row, not "the database" vaguely).
3. Scale the stateless tier horizontally, and say out loud what has to be true for
   that to work (no in-process state — this is why the rate limiter had to move to
   Redis before "just add more gateway pods" was even a valid move).
4. Scale the stateful tier deliberately: read replicas for read-heavy paths,
   sharding for write-heavy hot spots, and name the consistency trade-off sharding
   reopens (§5 above).
5. Protect the system from cascading failure under the overload you're now capable
   of generating (§8's resilience stack) — capacity without failure isolation just
   means you can generate a bigger outage faster.
