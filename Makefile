MODULE := github.com/mrqwer/gateway-mesh
SERVICES := gateway auth user wallet billing notification analytics
PROTO_SERVICES := auth user wallet billing notification analytics

.PHONY: build $(addprefix run-,$(SERVICES)) proto test test-unit test-e2e lint \
	docker-up docker-down docker-build docker-logs clean load-test tools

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
load-test:
	docker run --rm --network gateway-mesh_default -i \
		-v $(CURDIR)/loadtest:/scripts grafana/k6:0.49.0 run /scripts/gateway_load_test.js

# ---- Lint ----
lint:
	golangci-lint run ./...

# ---- Docker Compose ----
docker-up:
	docker compose up -d --build

docker-down:
	docker compose down -v

docker-build:
	docker compose build

docker-logs:
	docker compose logs -f

# ---- Clean ----
clean:
	rm -rf bin/
