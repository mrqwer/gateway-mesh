# Kubernetes manifests

Kustomize-based, validated with `kustomize build` (see below) — this is real,
buildable YAML, not a sketch.

## Layout

```
base/                  every resource, sane defaults for a small cluster
  config/               local copies of deploy/observability/ and
                         deploy/postgres/ content (see kustomization.yaml's
                         comment for why they're copies, not references)
overlays/dev/           single replica everywhere, debug logging
overlays/prod/          the production topology (next section)
```

## Apply it

```bash
# build the app images first (kustomize doesn't build images):
for svc in gateway auth user wallet billing notification analytics risk audit payments fx recon cards; do
  docker build -f Dockerfile.service --build-arg SERVICE_NAME=$svc \
    -t gateway-mesh-${svc}-service:latest .
done

# then, against a real cluster or kind/minikube with those images loaded:
kubectl apply -k deploy/k8s/overlays/dev    # or overlays/prod
```

Preview the fully-rendered manifests without applying anything:
```bash
kubectl kustomize deploy/k8s/overlays/dev
```

**Before applying to anything but a local dev cluster**: replace every
`CHANGE_ME_*` value in `base/secret.yaml` with real secrets (ideally injected
by a secrets manager, not committed at all — see that file's comments), and
the placeholder host in `overlays/prod/kustomization.yaml`'s Ingress patch.

## Startup ordering

Kubernetes has no `docker-compose`-style `depends_on: service_completed_successfully`.
`kustomization.yaml` lists resources in a sensible order (infra, then
`kafka-init` the one-shot topic-creation Job, then the seven app
Deployments), and `kubectl apply -k` applies them in that order, but nothing
*blocks* an app Deployment's pods from starting before, say, `kafka-init`
finishes. This is fine here specifically because every app service degrades
gracefully instead of crashing when a dependency isn't ready yet:

- Postgres not ready yet → the service's migration step
  (`pkg/bootstrap.New`) retries the connection; if it's still not up after
  its own timeout, the pod crashes and Kubernetes restarts it (standard
  `CrashLoopBackOff` recovery — no manual intervention needed, just a short
  delay).
- Consul/a downstream service not registered yet → `pkg/resilience.DiscoverAndDial`
  retries with backoff for up to ~40s before giving up.
- Kafka topic not created yet → event publishing logs a warning and the
  triggering request still succeeds (publishing is deliberately
  best-effort — see `docs/ARCHITECTURE.md` §7); the next publish attempt
  after `kafka-init` completes succeeds normally, no pod restart needed.

So the practical guidance is: give the stack a minute after first apply
before expecting it to be fully warm, and don't be alarmed by a few restarts
or warning logs in that window — check `kubectl get pods -n gateway-mesh -w`
and `kubectl logs`, the same way you'd watch `docker compose up` settle.

## How HPAs tie into the load-testing story

`gateway-service` and `wallet-service` are sized more aggressively
(`minReplicas: 2, maxReplicas: 10`, base) than the rest
(`minReplicas: 1, maxReplicas: 5`) because they're the two services on
*every* money-moving request's critical path — see
`docs/OPERATIONS.md` §5 for the capacity-planning reasoning and the actual
numbers from `loadtest/gateway_load_test.js`'s last run. `notification-service`
and `analytics-service` are capped at `maxReplicas: 3` specifically to match
`domain-events`' partition count (`kafka-init-job.yaml`) — more consumer
replicas than partitions in one Kafka consumer group just sit idle, a classic
scaling gotcha worth knowing (see `docs/OPERATIONS.md` §6). If you raise the
partition count, raise these HPAs' `maxReplicas` to match.

## The prod overlay

| Concern | What prod runs | Why |
|---|---|---|
| Kafka | 3 KRaft brokers (each also a controller), RF 3, `min.insync.replicas` 2, 48 partitions, zone-spread, PDB `maxUnavailable: 1` | With `acks=all` producers, losing one broker or zone loses no acknowledged event and stays writable. The same setup is tested locally: `make docker-up-kafka-ha && make chaos-kafka` kills a broker under 300 rps (0 of ~9,900 events lost) |
| Postgres | CloudNativePG: 1 primary + 2 standbys across zones, synchronous replication to 1 standby, WAL on its own volume, WAL archive + daily base backup to S3 (30 days) | A COMMIT returns only once a standby has it: failover loses no confirmed payment (RPO 0), the operator promotes automatically. PITR undoes operator mistakes. `postgres` becomes an ExternalName for `postgres-ha-rw`, so apps and PgBouncer are unchanged |
| Wallet shards | 4: `wallet_db` on `postgres-ha` plus `postgres-wallet-1..3`, each its own CNPG cluster (same HA and backups) with a CNPG `Pooler` (PgBouncer, transaction mode); `WALLET_SHARD_MAP` gives each a quarter of the logical shards; recon reads their `-ro` standbys | Wallet writes are the platform's ceiling: four primaries, four WALs. Growing means splitting a range onto a new cluster (`docs/ARCHITECTURE.md` §5a) |
| Reporting reads | recon reads `postgres-ha-ro` (standbys only) | Reconciliation scans everything and must not load the primary. It waits for the standby to replay the owners' WAL position before reading the ledger (`internal/recon`), so replica lag cannot fake a discrepancy |
| Event consumers | KEDA `ScaledObject`s on consumer-group lag (notification, analytics up to 48 = partitions; audit up to 4) instead of CPU HPAs | A consumer stuck behind a slow database has low CPU and a growing backlog: lag is the signal. Audit appends to one hash chain, so it scales by batching, not pods |
| Money-path services | HPA min 3 (one per zone), gateway/wallet up to 40; every Deployment spread by zone then node; PriorityClass `money-path` above `async-workers` | A zone outage leaves capacity; under node pressure analytics is evicted before wallet |
| Network | Default-deny ingress, then one NetworkPolicy per workload listing exactly its callers (from the `dial()` calls in `cmd/*/main.go`); public traffic only via the ingress controller to gateway, PSP webhooks and card network. Default-deny egress: only DNS, the namespace, payments to public HTTPS (the PSP) and Postgres to object storage and the API server | PCI-DSS style segmentation: a compromised analytics pod cannot open a connection to wallet or Postgres, nor send data out of the cluster |

The cluster needs: the CloudNativePG operator (`cnpg-system`), KEDA (`keda`),
ingress-nginx (`ingress-nginx`), and a CNI that enforces NetworkPolicy
(Calico, Cilium). `make k8s-validate` checks both overlays, including the
CRDs, against their schemas; that is all a laptop can check: the prod
overlay has not run on a real multi-zone cluster.

## What's deliberately simplified here vs. a real production cluster

Every line below has a reason, not an oversight — cross-reference
`docs/ARCHITECTURE.md` §11 for the fuller reasoning behind most of these:

- **No service mesh / mTLS.** Consul is kept for discovery (matching the
  application code, which calls Consul's API directly — see
  `pkg/registry`/`pkg/resilience`), not replaced by k8s-native Service DNS
  or a mesh sidecar. Adding Istio/Linkerd here would sidecar-inject mTLS
  without application code changes, but is out of scope for infra-only
  manifests.
- **Secrets are placeholders** (`base/secret.yaml`) — real deployments
  generate/inject this from a secrets manager (Vault, AWS/GCP Secrets
  Manager) or a GitOps-friendly encrypted-at-rest tool (Sealed Secrets,
  External Secrets Operator, SOPS), never a plaintext committed file.
- **Base and dev run single-instance Postgres and Kafka** — prod replaces
  both (above) and shards wallets over four clusters. Moving a shard range
  to a new cluster is a manual procedure (`docs/ARCHITECTURE.md` §5a).
- **Egress to the PSP is "any public address on 443"** (prod). Plain
  NetworkPolicy cannot name a host; pin the PSP's published CIDRs or use an
  FQDN-aware egress gateway (Cilium `toFQDNs`, Istio egress gateway).
- **Ingress has no TLS wired up** — see `base/ingress.yaml`'s comment; a real
  deployment adds cert-manager + a `ClusterIssuer` and a `tls:` block.
- **Grafana's admin credential reuses the JWT secret** (`base/grafana.yaml`)
  purely to avoid a fourth placeholder secret in this demo set — give it its
  own `Secret` key in any real use.
