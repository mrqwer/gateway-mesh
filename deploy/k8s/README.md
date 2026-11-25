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
overlays/prod/          headroom on the two hot-path services, real ingress
                         host required
```

## Apply it

```bash
# build all 7 app images first (kustomize doesn't build images):
for svc in gateway auth user wallet billing notification analytics; do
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
- **Single-instance Postgres and single-broker Kafka** — no read replicas,
  no multi-broker replication. Matches `docker-compose.yml`'s scope
  deliberately; `docs/OPERATIONS.md` §5 covers what actually changes to
  scale each of these for real.
- **No NetworkPolicies** — every pod in the namespace can currently reach
  every other pod. A real cluster would restrict this (e.g., only
  `gateway-service` should be reachable from outside the mesh's own pods;
  only `billing-service` should be able to reach `wallet-service`'s gRPC
  port) — a natural next addition once this is running for real, deliberately
  left out here to keep the manifest set's first version focused and
  reviewable.
- **Ingress has no TLS wired up** — see `base/ingress.yaml`'s comment; a real
  deployment adds cert-manager + a `ClusterIssuer` and a `tls:` block.
- **Grafana's admin credential reuses the JWT secret** (`base/grafana.yaml`)
  purely to avoid a fourth placeholder secret in this demo set — give it its
  own `Secret` key in any real use.
