# Go, at the Core and Deep Level — Via This Codebase

This isn't a generic Go tutorial. Every section below points at real code in this
repo and explains the language mechanic it's using and *why that mechanic and not
another one*. Read it with the referenced file open.

## 1. Goroutines and channels: not "async/await," a different model entirely

Go doesn't have a `Promise`/`Future` type or `async`/`await` keywords. A goroutine is
a function call prefixed with `go` that returns immediately, running concurrently
on a small (2KB initial, growable) stack scheduled by Go's own M:N runtime scheduler
onto OS threads — you can have hundreds of thousands of them cheaply, which is why
"one goroutine per connection" is idiomatic Go where "one thread per connection"
would exhaust an OS.

`pkg/bootstrap/bootstrap.go`'s `Start()`:
```go
go func() {
    s.Logger.Info("grpc server starting", ...)
    if err := s.GRPCServer.Serve(lis); err != nil { ... }
}()
go func() {
    s.Logger.Info("health/metrics server starting", ...)
    if err := s.healthServer.ListenAndServe(); err != nil { ... }
}()
```
Two blocking calls (`Serve`, `ListenAndServe` never return under normal operation)
launched concurrently, each in its own goroutine, so `Start()` itself returns
immediately after kicking both off — the caller (`main()`) then calls
`WaitForShutdown()`, which blocks on a signal channel instead. This is the standard
Go server pattern: **the main goroutine's job is to wait for shutdown, not to do the
serving itself.**

Channels are how goroutines communicate *without shared mutable state and a mutex*
— "don't communicate by sharing memory; share memory by communicating" is the
language's own guidance. `WaitForShutdown`:
```go
ch := make(chan os.Signal, 1)
signal.Notify(ch, syscall.SIGINT, syscall.SIGTERM)
<-ch
```
`signal.Notify` arranges for the OS signal to be delivered as a value on `ch`
instead of interrupting execution unpredictably (the traditional signal-handler
model); `<-ch` blocks the goroutine until a value arrives. No mutex, no polling —
the channel receive *is* the wait.

## 2. `context.Context`: cancellation and deadlines as a first-class value, not ambient state

Every function in this codebase that does I/O takes a `context.Context` as its
first parameter. This is Go's mechanism for propagating "this operation is no
longer wanted" (caller went away, timeout hit) *down* a call chain that might cross
goroutines, network calls, even services.

`internal/gateway/handlers/handlers.go`:
```go
const requestTimeout = 8 * time.Second
func withTimeout(c *gin.Context) (context.Context, context.CancelFunc) {
    return context.WithTimeout(c.Request.Context(), requestTimeout)
}
```
Every gateway handler derives its own bounded context from the *incoming* HTTP
request's context (`c.Request.Context()`), which itself gets cancelled if the
client disconnects. That cancellation propagates through every gRPC call made with
that context, all the way to the SQL query running inside a downstream service's
repository — a client that gives up doesn't leave orphaned work running on your
behalf. `pkg/resilience/grpcclient.go`'s retry interceptor respects this: it only
applies its *own* `defaultCallTimeout` when the incoming context has no deadline
already, never overriding a caller's tighter budget.

**Why `context.Context` and not, say, a `timeout time.Duration` parameter on every
function**: cancellation needs to propagate through code that doesn't know about
timeouts at all (a database driver blocked in a syscall, a gRPC stream's internal
read loop) — a single well-known interface every I/O-capable stdlib and third-party
function accepts is what makes that possible without every layer manually plumbing
a deadline through.

## 3. Interfaces: structural typing, and where this repo uses them (and doesn't)

Go interfaces are satisfied implicitly — no `implements` keyword. Anything with the
right method set satisfies the interface, including types the interface's author
never knew about. This repo uses that deliberately in exactly the places where it
buys real flexibility, and avoids it where it wouldn't:

`internal/wallet/service/service.go`:
```go
type Publisher interface {
    Publish(ctx context.Context, eventType, aggregateID, traceID string, data any) error
}
```
`WalletService` depends on this *interface*, not on `*eventbus.Publisher` directly
— even though today there's exactly one implementation. Why bother? Because the
service package now has zero import-time dependency on `segmentio/kafka-go`; you
could write a fake for a unit test without pulling in a Kafka client, and swapping
the event bus implementation later (say, to a different broker) never touches this
file. Compare this to `WalletService.repo *repository.WalletRepository` — a
*concrete* type, deliberately not an interface, because the ledger's SQL correctness
is the actual thing under test (see `docs/CODEBASE_GUIDE.md` §7) — an interface
there would only ever gain a fake implementation nobody should trust for this kind
of logic. **The lesson: introduce an interface where you actually want substitutable
behavior, not automatically on every dependency** — an interface with one real
implementation and no test double is usually unnecessary ceremony.

## 4. Struct embedding: how the generated gRPC server types work

`internal/wallet/handler/handler.go`:
```go
type WalletHandler struct {
    walletpb.UnimplementedWalletServiceServer
    svc    *service.WalletService
    logger *zap.Logger
}
```
`UnimplementedWalletServiceServer` is embedded (no field name — an "anonymous
field"), which means `WalletHandler` automatically has every method
`UnimplementedWalletServiceServer` has (each returning "not implemented"), promoted
up as if `WalletHandler` defined them itself. When you implement `Deposit` directly
on `*WalletHandler`, Go's method resolution picks your concrete method over the
embedded type's promoted one (most specific wins) — so `WalletHandler` satisfies the
full `WalletServiceServer` interface immediately, and forgetting to implement a new
RPC after a proto change degrades to a clean "unimplemented" gRPC error instead of a
compile failure. This is also *forward-compatible*: protoc-gen-go-grpc can add new
methods to the interface in a future proto version, and existing handlers that embed
`Unimplemented...Server` keep compiling.

## 5. Generics: `gobreaker.CircuitBreaker[T any]`

`pkg/resilience/breaker.go`:
```go
func NewBreaker(name string) *gobreaker.CircuitBreaker[any] {
```
Generics (Go 1.18+) let `gobreaker.CircuitBreaker[T]`'s `Execute(func() (T, error))
(T, error)` be reusable for any return type without `interface{}`-and-a-type-assertion
gymnastics at every call site. This repo instantiates it at `T = any` specifically
because a single breaker wraps *every* RPC method on a connection (`Deposit`,
`GetWallet`, ...), each returning a different concrete response type — there's no
single concrete `T` that fits, so `any` is the correct instantiation here, not a
sign generics weren't worth using. Where you *do* see the benefit: `gobreaker`'s own
package can express `Execute`'s type safety once, generically, instead of the
pre-generics version of this library needing every caller to type-assert the
`interface{}` result themselves.

## 6. Error handling: `errors.Is`, `%w` wrapping, and sentinel errors

This repo never uses panics for expected error conditions (only for genuinely
unexpected bugs, caught by `pkg/bootstrap`'s `recoveryInterceptor` so one bad request
can't crash the whole process — see §7). Instead, every layer defines **sentinel
errors** and wraps them going up:

`internal/wallet/repository/wallet_repo.go`:
```go
var ErrInsufficientFunds = errors.New("insufficient funds")
...
if newBalance < 0 {
    return 0, ErrInsufficientFunds
}
```
`internal/wallet/handler/handler.go`:
```go
case errors.Is(err, repository.ErrInsufficientFunds):
    return status.Error(codes.FailedPrecondition, "insufficient funds")
```
`errors.Is` (not `==`) matters because the error crossing this boundary is often
*wrapped* — `internal/billing/service/service.go` does
`fmt.Errorf("%w: invoice status is %q", repository.ErrNotOpen, inv.Status)`, which
produces a *new* error whose message includes the invoice status, while `%w`
(instead of `%v`) makes it still satisfy `errors.Is(wrapped, repository.ErrNotOpen)`
— `errors.Is` walks the `Unwrap()` chain rather than doing pointer/value equality, so
you can add context to an error without losing the ability to programmatically check
"was this fundamentally an ErrNotOpen." `pkg/billing/handler`'s `mapError` default
branch goes one step further with `status.FromError(err)`, which recovers a gRPC
status code even through that same wrapping chain (grpc-go's `status.FromError` also
walks `Unwrap()` since a relatively recent grpc-go version) — that's how a wallet
error that already arrived as a proper gRPC status through the billing→wallet call
gets propagated with its *original* code (e.g. `FailedPrecondition` for insufficient
funds) instead of collapsing to a generic Internal error at the billing layer.

## 7. `defer`, `panic`, `recover`: cleanup and the one legitimate use of panic-catching

`defer` schedules a call to run when the enclosing function returns, LIFO order,
regardless of how it returns (normal return, or panic). It's Go's answer to
`finally` and RAII-style destructors, applied explicitly instead of automatically:

`internal/wallet/repository/wallet_repo.go`'s `Deposit`:
```go
dbtx, err := r.pool.Begin(ctx)
...
defer func() { _ = dbtx.Rollback(ctx) }()
...
if err := dbtx.Commit(ctx); err != nil { return Transaction{}, ... }
return record, nil
```
The deferred `Rollback` runs on *every* exit path — including the early returns on
error further down. Calling `Rollback` after a successful `Commit` is a documented
no-op in `pgx` (the transaction is already closed), so this single `defer` correctly
handles "commit succeeded," "commit failed," and "returned early on some earlier
error" without three separate cleanup blocks.

`recover()` only does anything inside a deferred function, and only catches a panic
in the *same goroutine*. `pkg/bootstrap/bootstrap.go`'s `recoveryInterceptor`:
```go
defer func() {
    if r := recover(); r != nil {
        logger.Error("panic in grpc handler", ...)
        err = grpcInternalError
    }
}()
return handler(ctx, req)
```
This is the *one* place in the codebase that intentionally catches a panic, and it's
at the outermost boundary of request handling — turning "one malformed request panics
a handler" into "that one request gets a 500, every other in-flight request on the
same server is unaffected" instead of taking down the whole process. This is not a
general-purpose error-handling mechanism (ordinary errors use `error` return values
everywhere else, per §6) — panic/recover here specifically guards against genuinely
unexpected bugs (a nil dereference, an out-of-bounds slice access) at a process
resilience boundary.

## 8. `sync.RWMutex` and why the original in-memory rate limiter got replaced

An earlier version of the gateway's rate limiter (`internal/gateway/middleware/`,
now deleted) held per-IP state in a `map[string]*rate.Limiter` guarded by a
`sync.RWMutex` — `RLock` for the common case (looking up an existing limiter),
`Lock` only when inserting a new IP's limiter, so concurrent requests for
*different* already-known IPs don't serialize on the mutex at all, only concurrent
*first-time* IPs briefly do. That's correct Go concurrency hygiene, but it has a
structural limit no amount of correct locking fixes: the state lives in **one
process's memory**. Run two gateway replicas and each has its own map — the same
client gets double the intended quota, split unpredictably by which replica handles
each request. The fix (`pkg/ratelimit`, Redis-backed) isn't "better locking," it's
moving the shared state to somewhere actually shared across replicas — see
`docs/ARCHITECTURE.md` §"horizontal scaling" reasoning. This is a genuinely common
Go concurrency lesson: a mutex makes a single process's concurrent access to memory
safe; it says nothing about coordinating multiple processes, which needs a different
tool entirely (here, Redis + a Lua script for atomicity — see
`pkg/ratelimit/token_bucket.lua`).

## 9. Connection pooling internals: `pgxpool`

`pkg/db/db.go`:
```go
cfg.MaxConns = 20
cfg.MinConns = 2
cfg.MaxConnLifetime = 30 * time.Minute
cfg.MaxConnIdleTime = 5 * time.Minute
cfg.HealthCheckPeriod = 30 * time.Second
```
A `pgxpool.Pool` is not "one shared connection" — it's a bounded set of real
Postgres connections, each backed by its own goroutine-safe wire-protocol state, and
`Query`/`Exec`/`Begin` block (respecting `ctx`) until one is available if all are
checked out. `MaxConns` is a deliberate ceiling: with N replicas of a service each
running this pool, total connections to Postgres is bounded by `N * MaxConns`, which
is exactly the number you need to keep under Postgres's own `max_connections`
(default 100) as you scale horizontally — see `docs/OPERATIONS.md` §5's capacity
planning section for why this graduates to an external pooler (PgBouncer) at real
scale rather than just raising `MaxConns` per pod indefinitely.

## 10. Table-driven tests, the idiomatic Go test shape

`pkg/apperr/apperr_test.go` and `pkg/resilience/grpcclient_test.go` both use the same
shape: a slice of `struct { name string; input ...; want ... }`, iterated with
`t.Run(tc.name, func(t *testing.T) {...})`. This gets you: independent pass/fail
reporting per case (one failing case doesn't hide the others), free parallelization
if you add `t.Parallel()` inside the loop, and adding a new case is a one-line
struct literal, not a new function. It's the default shape for any Go test with more
than one input/output pair worth checking — reach for it before writing three nearly
identical `TestFoo1`/`TestFoo2`/`TestFoo3` functions.

## 11. Toolchain networking (an environment lesson, not a Go language one, but worth knowing)

Building this project surfaced a real, instructive Go tooling gotcha: `go get`/`go
build` hung indefinitely in this specific sandboxed environment, even though `curl`
and `docker pull` worked fine. Root cause: `go`'s default DNS resolver is a
pure-Go implementation that reads `/etc/resolv.conf` and queries nameservers
directly over raw UDP/TCP — it does **not** go through the OS's `getaddrinfo`/NSS
resolution path the way `curl` (via glibc) does, and in this environment the
directly-configured nameserver (a Tailscale MagicDNS stub) was unreliable when
queried that way, while glibc's path (through `systemd-resolved`) handled the same
lookups fine. `GODEBUG=netdns=cgo` is the documented escape hatch to force Go onto
the OS resolver instead — it didn't work here because this particular toolchain
build didn't have cgo resolver support compiled in. The actual fix was a small local
HTTP CONNECT proxy (any tool using glibc's resolver, that Go's HTTP client can be
pointed at via `HTTPS_PROXY`) so Go's module fetches never had to resolve DNS
themselves at all. The broader lesson: when a Go tool hangs on network I/O and
`curl` to the same host works fine, suspect the resolver, not the network — `go env
GODEBUG` and `strace -e trace=network` are the right first diagnostic steps, in that
order.
