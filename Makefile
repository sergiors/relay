.PHONY: test test-unit test-integration test-integration-race test-integration-nats \
	test-integration-nats-race test-integration-nats-restart test-integration-nats-cluster \
	test-e2e test-e2e-nats test-e2e-nats-cluster \
	test-e2e-race test-e2e-incontainer test-all \
	test-race fmt vet up down ci-local ci-local-unit ci-local-integration ci-local-e2e \
	benchmark-broker benchmark-storage benchmark-redis-settlement \
	benchmark-runtime \
	ci-local-benchmark-runtime \
	ci-local-python ci-local-node ci-local-full ci-local-nats ci-local-nats-test \
	ci-local-nats-e2e ci-local-nats-restart-test ci-local-nats-cluster-test \
	ci-local-nats-cluster-e2e ci-local-nats-down ci-local-nats-clean \
	ci-local-down ci-local-clean

GOCACHE ?= /tmp/go-build
GO := go
GOTEST ?= $(GO) test
GOMODCACHE ?= $(shell $(GO) env GOMODCACHE)
E2E_GO_IMAGE ?= golang:1.27
CI_LOCAL_PROJECT ?= relay-ci-$(notdir $(CURDIR))-$(shell printf '%s' '$(CURDIR)' | shasum -a 256 | cut -c1-8)

# White-box integration suites are package-local; update this list when adding
# one.
integration-packages := \
	./internal/cron \
	./internal/deployment \
	./internal/reconciler \
	./internal/runner \
	./internal/runtime \
	./internal/state \
	./internal/broker/redis \
	./internal/worker

E2E_RACE_FLAG ?=

test: test-unit

test-unit:
	GOCACHE=$(GOCACHE) $(GOTEST) ./...

test-integration:
	GOCACHE=$(GOCACHE) $(GOTEST) -timeout 20m -tags=integration ./tests/integration/... $(integration-packages)

test-e2e:
	GOCACHE=$(GOCACHE) $(GOTEST) -timeout 20m -tags=e2e ./tests/e2e/...
	$(MAKE) test-e2e-incontainer

test-e2e-incontainer:
	docker run --rm \
		-v /var/run/docker.sock:/var/run/docker.sock \
		-v "$(CURDIR):/src" \
		-v "$(GOCACHE):/go-cache" \
		-v "$(GOMODCACHE):/go/pkg/mod:ro" \
		-w /src -e GOCACHE=/go-cache \
		$(E2E_GO_IMAGE) $(GOTEST) $(E2E_RACE_FLAG) -timeout 20m \
		-tags=e2e,relayincontainer -count=1 \
		./internal/runtime

test-all: test-unit test-integration test-e2e

test-race:
	GOCACHE=$(GOCACHE) $(GOTEST) -race ./...

test-integration-race:
	GOCACHE=$(GOCACHE) $(GOTEST) -race -timeout 20m -tags=integration ./tests/integration/... $(integration-packages)

# Opt-in NATS transport suite. It requires explicit TEST_NATS_URI and
# TEST_DATABASE_URI values and is not part of test-integration.
test-integration-nats:
	@if [ -z "$$TEST_NATS_URI" ] || [ -z "$$TEST_DATABASE_URI" ]; then \
		echo "TEST_NATS_URI and TEST_DATABASE_URI must be set explicitly (start a server with make ci-local-nats)" >&2; \
		exit 2; \
	fi
	GOCACHE=$(GOCACHE) $(GOTEST) -timeout 10m -count=1 -tags='integration nats' ./tests/integration/nats

test-integration-nats-race:
	@if [ -z "$$TEST_NATS_URI" ] || [ -z "$$TEST_DATABASE_URI" ]; then \
		echo "TEST_NATS_URI and TEST_DATABASE_URI must be set explicitly (start a server with make ci-local-nats)" >&2; \
		exit 2; \
	fi
	GOCACHE=$(GOCACHE) $(GOTEST) -race -timeout 10m -count=1 -tags='integration nats' ./tests/integration/nats

# Opt-in JetStream server-restart suite. Each scenario provisions its OWN
# disposable nats container (file storage on a private named volume) through
# the Docker daemon at DOCKER_HOST, gracefully stops and starts only that
# container, and removes its own resources afterwards; an externally managed
# server such as the compose NATS service is never controlled and no shared
# volume is touched. The selector runs only the restart scenarios, so neither
# TEST_NATS_URI nor TEST_DATABASE_URI is needed; a missing Docker daemon fails
# the run instead of skipping.
test-integration-nats-restart:
	TEST_NATS_RESTART=1 GOCACHE=$(GOCACHE) $(GOTEST) -timeout 10m -count=1 -tags='integration nats' -run '^TestJetStreamServerRestart' ./tests/integration/nats

# Opt-in clustered JetStream suite. Each scenario provisions its OWN
# disposable three-server cluster (file storage, one volume per server)
# through the Docker daemon at DOCKER_HOST and controls only those
# servers: leader loss with quorum remaining and quorum loss/recovery
# are exercised against Relay's operational backend. Neither
# TEST_NATS_URI nor TEST_DATABASE_URI is needed; a missing Docker
# daemon fails the run instead of skipping.
test-integration-nats-cluster:
	TEST_NATS_CLUSTER=1 GOCACHE=$(GOCACHE) $(GOTEST) -timeout 10m -count=1 -tags='integration nats' -run '^TestClustered' ./tests/integration/nats

# Opt-in real-worker NATS E2E. It invokes the production worker entry point
# (BROKER=nats) against explicit NATS and PostgreSQL endpoints plus the Docker
# runtime. Because the worker uses Relay's fixed /apps and /run/relay paths, this
# suite runs as root inside the scoped CI container; use ci-local-nats-e2e.
test-e2e-nats:
	@if [ -z "$$TEST_NATS_URI" ] || [ -z "$$TEST_DATABASE_URI" ]; then \
		echo "TEST_NATS_URI and TEST_DATABASE_URI must be set explicitly; use make ci-local-nats-e2e" >&2; \
		exit 2; \
	fi
	GOCACHE=$(GOCACHE) $(GOTEST) -timeout 20m -count=1 -tags='e2e nats' ./tests/e2e/nats

# Opt-in real-worker clustered NATS E2E. Each scenario provisions its
# own disposable three-server cluster through Docker (no TEST_NATS_URI
# needed) and drives the production worker against it; TEST_DATABASE_URI
# remains required explicitly. Like test-e2e-nats it runs as root inside
# the scoped CI container; use ci-local-nats-cluster-e2e.
test-e2e-nats-cluster:
	@if [ -z "$$TEST_DATABASE_URI" ]; then \
		echo "TEST_DATABASE_URI must be set explicitly; use make ci-local-nats-cluster-e2e" >&2; \
		exit 2; \
	fi
	TEST_NATS_CLUSTER=1 GOCACHE=$(GOCACHE) $(GOTEST) -timeout 20m -count=1 -tags='e2e nats' -run '^TestWorkerNATSClustered' ./tests/e2e/nats

# Opt-in broker benchmark. It publishes identical unmatched events through
# the real Redis and NATS adapters and settles them through the shared
# processing/settlement path at buffer 16 for 10k and 100k events (one warmup
# plus three measured runs), reporting concise medians and correctness.
# Set BENCHMARK_DETAIL=1 for per-run evidence and Go profiles written under
# benchmarks/artifacts. Connectivity comes only from the three TEST_*
# variables below; the target is not part of any default test target.
benchmark-broker:
	@if [ -z "$$TEST_REDIS_URI" ] || [ -z "$$TEST_NATS_URI" ] || [ -z "$$TEST_DATABASE_URI" ]; then \
		echo "TEST_REDIS_URI, TEST_NATS_URI, and TEST_DATABASE_URI must be set explicitly" >&2; \
		exit 2; \
	fi
	GOCACHE=$(GOCACHE) $(GOTEST) -v -timeout 60m -count=1 -tags=benchmark -run '^TestBrokerBenchmark$$' ./benchmarks

# Opt-in invocation-state storage lifecycle benchmark. It drives real Redis
# terminal TTL expiry and production XTRIM ... ACKED trimming plus real NATS
# bounded CleanupInvocationState over the same test-owned resources across three
# cycles at 10k and 100k events, reporting keys, memory, stream/KV storage,
# retained deletion markers, and guard-state preservation. Connectivity comes
# only from TEST_REDIS_URI and TEST_NATS_URI; no database is required and the
# target is not part of any default test target.
benchmark-storage:
	@if [ -z "$$TEST_REDIS_URI" ] || [ -z "$$TEST_NATS_URI" ]; then \
		echo "TEST_REDIS_URI and TEST_NATS_URI must be set explicitly" >&2; \
		exit 2; \
	fi
	GOCACHE=$(GOCACHE) $(GOTEST) -v -timeout 90m -count=1 -tags=benchmark -run '^TestStorageLifecycleBenchmark$$' ./benchmarks

# Opt-in Redis settlement-boundary benchmark. It compares the transiently
# extracted pre-Phase-3.4.2 production ACK script, the Phase 3.4.1
# experimental full-HGETALL inspection composition, the current production
# ACK script with coverage arguments, client discovery, and maintained
# metadata across cardinalities 0..1000 and sequential, concurrent
# independent, and same-delivery workloads at 1000 calls per measured run.
# The baseline script is extracted from git into a project-local temporary
# file and removed via trap; it is never retained in the repository.
# Requires explicit TEST_REDIS_URI and a git checkout; no database or NATS.
benchmark-redis-settlement:
	@if [ -z "$$TEST_REDIS_URI" ]; then \
		echo "TEST_REDIS_URI must be set explicitly" >&2; \
		exit 2; \
	fi
	@set -e; \
	baseline='benchmarks/.ack_and_retain_terminal_02ce31a.lua'; \
	trap 'rm -f "$$baseline"' EXIT; \
	trap 'exit 1' HUP INT TERM; \
	git show '02ce31a^:internal/broker/redis/lua/ack_and_retain_terminal.lua' > "$$baseline"; \
	GOCACHE=$(GOCACHE) $(GOTEST) -v -timeout 45m -count=1 -tags=benchmark -run '^TestRedisSettlementBenchmark$$' ./benchmarks

# Opt-in direct coordinated settlement benchmark: production Redis ACK Lua
# under the PostgreSQL deployment shared lock, plus standalone and refusal
# comparisons. Requires explicit TEST_REDIS_URI and TEST_DATABASE_URI.
benchmark-coordinated-settlement:
	@if [ -z "$$TEST_REDIS_URI" ] || [ -z "$$TEST_DATABASE_URI" ]; then \
		echo "TEST_REDIS_URI and TEST_DATABASE_URI must be set explicitly" >&2; \
		exit 2; \
	fi
	GOCACHE=$(GOCACHE) $(GOTEST) -v -timeout 45m -count=1 -tags=benchmark -run '^TestCoordinatedSettlementBenchmark$$' ./benchmarks

# Opt-in real-worker runtime benchmark. It builds the Relay binary once,
# provisions real Node 24 and Python 3.14 app containers, and runs identical
# scenarios against Redis Streams and NATS JetStream. It requires root with
# Relay's fixed /apps and /run/relay paths plus Docker and explicit TEST_*
# endpoints; use ci-local-benchmark-runtime in the scoped CI runner.
benchmark-runtime:
	@if [ -z "$$TEST_REDIS_URI" ] || [ -z "$$TEST_NATS_URI" ] || [ -z "$$TEST_DATABASE_URI" ]; then \
		echo "TEST_REDIS_URI, TEST_NATS_URI, and TEST_DATABASE_URI must be set explicitly" >&2; \
		exit 2; \
	fi
	GOCACHE=$(GOCACHE) $(GOTEST) -v -timeout 120m -count=1 -tags=benchmark -run '^TestRuntimeBenchmark$$' ./benchmarks

test-e2e-race:
	GOCACHE=$(GOCACHE) $(GOTEST) -race -timeout 20m -tags=e2e ./tests/e2e/...
	$(MAKE) test-e2e-incontainer E2E_RACE_FLAG=-race

fmt:
	$(GO) fmt ./...

vet:
	GOCACHE=$(GOCACHE) $(GO) vet ./...

up:
	docker compose up -d --build

down:
	docker compose down

ci-local:
	docker compose -p "$(CI_LOCAL_PROJECT)" -f compose.ci.yaml up -d --wait postgres redis
	docker compose -p "$(CI_LOCAL_PROJECT)" -f compose.ci.yaml run --build --rm --no-deps ci all

ci-local-unit:
	docker compose -p "$(CI_LOCAL_PROJECT)" -f compose.ci.yaml run --build --rm --no-deps ci unit

ci-local-integration:
	docker compose -p "$(CI_LOCAL_PROJECT)" -f compose.ci.yaml up -d --wait postgres redis
	docker compose -p "$(CI_LOCAL_PROJECT)" -f compose.ci.yaml run --build --rm --no-deps ci integration

ci-local-e2e:
	docker compose -p "$(CI_LOCAL_PROJECT)" -f compose.ci.yaml up -d --wait postgres
	docker compose -p "$(CI_LOCAL_PROJECT)" -f compose.ci.yaml run --build --rm --no-deps ci e2e

# Runs the opt-in real-worker runtime benchmark inside the scoped CI container
# against its nested Docker daemon, starting Redis, NATS, and PostgreSQL.
ci-local-benchmark-runtime: ci-local-nats
	docker compose -p "$(CI_LOCAL_PROJECT)" -f compose.ci.yaml up -d --wait postgres redis
	docker compose -p "$(CI_LOCAL_PROJECT)" -f compose.ci.yaml run --build --rm --no-deps ci benchmark-runtime

ci-local-python:
	docker compose -p "$(CI_LOCAL_PROJECT)" -f compose.ci.yaml run --build --rm --no-deps ci python

ci-local-node:
	docker compose -p "$(CI_LOCAL_PROJECT)" -f compose.ci.yaml run --build --rm --no-deps ci node

ci-local-full:
	docker compose -p "$(CI_LOCAL_PROJECT)" -f compose.ci.yaml up -d --wait postgres redis
	docker compose -p "$(CI_LOCAL_PROJECT)" -f compose.ci.yaml run --build --rm --no-deps ci full

ci-local-nats:
	docker compose -p "$(CI_LOCAL_PROJECT)" -f compose.ci.yaml --profile nats up -d --wait nats

ci-local-nats-test: ci-local-nats
	docker compose -p "$(CI_LOCAL_PROJECT)" -f compose.ci.yaml up -d --wait postgres
	docker compose -p "$(CI_LOCAL_PROJECT)" -f compose.ci.yaml run --build --rm --no-deps ci nats-test

ci-local-nats-e2e: ci-local-nats
	docker compose -p "$(CI_LOCAL_PROJECT)" -f compose.ci.yaml up -d --wait postgres
	docker compose -p "$(CI_LOCAL_PROJECT)" -f compose.ci.yaml run --build --rm --no-deps ci e2e-nats

# Runs the restart suite inside the scoped CI container against its NESTED
# dockerd: the disposable server is created and restarted there, so no compose
# NATS or PostgreSQL service is started and the outer daemon's resources are
# never touched.
ci-local-nats-restart-test:
	docker compose -p "$(CI_LOCAL_PROJECT)" -f compose.ci.yaml run --build --rm --no-deps ci nats-restart-test

# Runs the clustered integration suite inside the scoped CI container
# against its NESTED dockerd: the disposable cluster is created and
# controlled there, so no compose NATS or PostgreSQL service is started.
ci-local-nats-cluster-test:
	docker compose -p "$(CI_LOCAL_PROJECT)" -f compose.ci.yaml run --build --rm --no-deps ci nats-cluster-test

# Runs the real-worker clustered E2E inside the scoped CI container:
# the disposable cluster is created through the nested dockerd while
# PostgreSQL comes from the compose service.
ci-local-nats-cluster-e2e:
	docker compose -p "$(CI_LOCAL_PROJECT)" -f compose.ci.yaml up -d --wait postgres
	docker compose -p "$(CI_LOCAL_PROJECT)" -f compose.ci.yaml run --build --rm --no-deps ci e2e-nats-cluster

ci-local-nats-down:
	docker compose -p "$(CI_LOCAL_PROJECT)" -f compose.ci.yaml --profile nats stop nats

ci-local-nats-clean:
	docker compose -p "$(CI_LOCAL_PROJECT)" -f compose.ci.yaml --profile nats rm -sf nats
	@if docker volume inspect "$(CI_LOCAL_PROJECT)_nats-data" >/dev/null 2>&1; then \
		docker volume rm "$(CI_LOCAL_PROJECT)_nats-data"; \
	fi

ci-local-down:
	docker compose -p "$(CI_LOCAL_PROJECT)" -f compose.ci.yaml --profile nats down

ci-local-clean:
	docker compose -p "$(CI_LOCAL_PROJECT)" -f compose.ci.yaml --profile nats down --volumes
