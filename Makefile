MODULE := github.com/mrqwer/gateway-mesh
SERVICES := gateway auth user wallet billing notification analytics risk audit payments psp-sim fx recon cards
PROTO_SERVICES := auth user wallet billing notification analytics risk audit payments fx recon cards

.PHONY: build $(addprefix run-,$(SERVICES)) proto test test-unit test-e2e lint \
	docker-up docker-up-highload docker-down docker-build docker-logs clean load-test load-test-highload chaos chaos-kafka docker-up-kafka-ha k8s-validate tools

# ---- Build ----
build:
	@echo "Building all services..."
	@mkdir -p bin
	@for svc in $(SERVICES); do \
		echo "  -> $$svc"; \
		CGO_ENABLED=0 go build -o bin/$$svc ./cmd/$$svc || exit 1; \
	done

# ---- Run (local, expects consul/postgres/redis/kafka reachable per .env) ----
$(addprefix run-,$(SERVICES)):
	go run ./cmd/$(subst run-,,$@)

# ---- Protobuf ----
# Regenerates *.pb.go / *_grpc.pb.go for every service contract in proto/.
# Requires protoc-gen-go and protoc-gen-go-grpc on PATH (see `make tools`).
proto:
	@for svc in $(PROTO_SERVICES); do \
		echo "  -> proto/$$svc"; \
		protoc -I proto -I proto/google \
			--go_out=. --go_opt=module=$(MODULE) \
			--go-grpc_out=. --go-grpc_opt=module=$(MODULE) \
			proto/$$svc/$$svc.proto || exit 1; \
	done

tools:
	go install google.golang.org/protobuf/cmd/protoc-gen-go@latest
	go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@latest

# ---- Test ----
test: test-unit

test-unit:
	GOCACHE=/tmp/go-cache go test ./... -race -count=1

test-e2e:
	bash scripts/smoke_test.sh

# ---- Load test (requires the compose stack running: make docker-up) ----
K6 := docker run --rm --user $(shell id -u):$(shell id -g) --network gateway-mesh_default -i -v $(CURDIR)/loadtest:/scripts grafana/k6:0.49.0

load-test:
	$(K6) run /scripts/gateway_load_test.js

# Capacity test (open model, see loadtest/highload.js). Start the stack with
# `make docker-up-highload` first: k6 sends everything from one IP, so the
# per-IP rate limiter would otherwise cap the whole run at RATE_LIMIT_RPS.
TARGET_RPS ?= 500
DURATION ?= 3m
USERS ?= 500
load-test-highload:
	@mkdir -p loadtest/results
	$(K6) run -e TARGET_RPS=$(TARGET_RPS) -e DURATION=$(DURATION) -e USERS=$(USERS) \
		--summary-export /scripts/results/highload-$(TARGET_RPS)rps.json /scripts/highload.js

# Kill replicas / dependencies while traffic is flowing and check the system
# keeps serving (run alongside load-test-highload in another terminal).
chaos:
	bash scripts/chaos_test.sh

# ---- Kubernetes manifests: render every overlay and schema-check it (no cluster needed) ----
KUSTOMIZE := docker run --rm -v $(CURDIR)/deploy/k8s:/k8s registry.k8s.io/kustomize/kustomize:v5.4.3
# CRDs (CloudNativePG, KEDA) are validated against the community schema
# catalog, not skipped.
KUBECONFORM := docker run --rm -i ghcr.io/yannh/kubeconform:v0.6.7 -summary -strict \
	-schema-location default \
	-schema-location 'https://raw.githubusercontent.com/datreeio/CRDs-catalog/main/{{.Group}}/{{.ResourceKind}}_{{.ResourceAPIVersion}}.json' -
k8s-validate:
	@for o in dev prod; do echo "  -> overlays/$$o"; $(KUSTOMIZE) build /k8s/overlays/$$o | $(KUBECONFORM) || exit 1; done

# ---- Lint ----
lint:
	golangci-lint run ./...

# ---- Docker Compose ----
docker-up:
	docker compose up -d --build

# Same stack with the per-IP limit lifted for single-source load generation.
# Scale any tier the same way, e.g. `WALLET_REPLICAS=6 make docker-up-highload`.
docker-up-highload:
	RATE_LIMIT_RPS=1000000 RATE_LIMIT_BURST=1000000 docker compose up -d --build

# Kafka as a 3-broker cluster (RF 3, min.insync.replicas 2).
docker-up-kafka-ha:
	RATE_LIMIT_RPS=1000000 RATE_LIMIT_BURST=1000000 docker compose -f docker-compose.yml -f docker-compose.kafka-ha.yml up -d --build

# Kill a Kafka broker under load: no acknowledged event may be lost.
chaos-kafka:
	bash scripts/kafka_chaos_test.sh

docker-down:
	docker compose down -v

docker-build:
	docker compose build

docker-logs:
	docker compose logs -f

# ---- Clean ----
clean:
	rm -rf bin/
