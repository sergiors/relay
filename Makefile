.PHONY: test test-unit test-integration test-integration-race test-integration-nats \
	test-integration-nats-race test-integration-nats-restart test-integration-nats-cluster \
	test-e2e test-e2e-nats test-e2e-nats-cluster test-e2e-redis \
	test-e2e-race test-e2e-incontainer test-all \
	test-race fmt vet up down ci-local ci-local-unit ci-local-integration ci-local-e2e \
	benchmark-broker benchmark-storage benchmark-redis-settlement \
	benchmark-coordinated-settlement benchmark-runtime \
	ci-local-benchmark-runtime \
	ci-local-python ci-local-node ci-local-full ci-local-nats ci-local-nats-test \
	ci-local-nats-e2e ci-local-nats-restart-test ci-local-nats-cluster-test \
	ci-local-nats-cluster-e2e ci-local-nats-down ci-local-nats-clean \
	ci-local-e2e-redis \
	ci-local-down ci-local-clean

GOCACHE ?= /tmp/go-build
GO := go
GOTEST ?= $(GO) test
GOMODCACHE ?= $(shell $(GO) env GOMODCACHE)
E2E_GO_IMAGE ?= golang:1.27
CI_LOCAL_PROJECT ?= relay-ci-$(notdir $(CURDIR))-$(shell printf '%s' '$(CURDIR)' | shasum -a 256 | cut -c1-8)
# Avoid the nested DIND pool and isolate Compose projects with derived subnets.
CI_LOCAL_SUBNET ?= $(shell printf '%s' '$(CI_LOCAL_PROJECT)' | shasum -a 256 | \
	awk '{ \
		hash = tolower(substr($$1, 1, 4)); digits = "0123456789abcdef"; \
		first = index(digits, substr(hash, 1, 1)) - 1; \
		second = index(digits, substr(hash, 2, 1)) - 1; \
		third = index(digits, substr(hash, 3, 1)) - 1; \
		fourth = index(digits, substr(hash, 4, 1)) - 1; \
		printf "10.%d.%d.0/24", first * 16 + second, third * 16 + fourth \
	}')
export CI_LOCAL_SUBNET
# Optional Go test selector forwarded to the runtime benchmark's -run flag.
# Use a nested pattern such as
# '^TestRuntimeBenchmark$/^cross-app-io-5-python$/^redis_isolated$'.
BENCHMARK_RUNTIME_PATTERN ?= ^TestRuntimeBenchmark$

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
		./internal/runtime ./internal/runner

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

# Opt-in real-worker Redis E2E. It invokes the production worker entry point
# (BROKER=redis) against explicit Redis and PostgreSQL endpoints plus the
# Docker runtime, pinning event-only recovery from a missing active app image.
# Because the worker uses Relay's fixed /apps and /run/relay paths, this suite
# runs as root inside the scoped CI container; use ci-local-e2e-redis.
test-e2e-redis:
	@if [ -z "$$TEST_REDIS_URI" ] || [ -z "$$TEST_DATABASE_URI" ]; then \
		echo "TEST_REDIS_URI and TEST_DATABASE_URI must be set explicitly; use make ci-local-e2e-redis" >&2; \
		exit 2; \
	fi
	GOCACHE=$(GOCACHE) $(GOTEST) -timeout 20m -count=1 -tags='e2e redis' ./tests/e2e/redis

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

# Opt-in Redis settlement-boundary benchmark. It drives the current embedded
# production ACK script with coverage arguments across cardinalities 0..1000
# and sequential, concurrent independent, and same-delivery workloads at 1000
# calls per measured run (one warm-up plus three measured runs per cell,
# seeding outside the timed region), and verifies the current delivery-state
# settlement contract. Requires explicit TEST_REDIS_URI; it reads the
# production Lua from the source tree and needs no database, NATS, or Git
# history.
benchmark-redis-settlement:
	@if [ -z "$$TEST_REDIS_URI" ]; then \
		echo "TEST_REDIS_URI must be set explicitly" >&2; \
		exit 2; \
	fi
	GOCACHE=$(GOCACHE) $(GOTEST) -v -timeout 45m -count=1 -tags=benchmark -run '^TestRedisSettlementBenchmark$$' ./benchmarks

# Opt-in direct coordinated settlement benchmark: the current embedded
# production Redis ACK Lua under the PostgreSQL deployment shared lock, plus
# standalone, generation-match, completed-removal, and stale-marker refusal
# scenarios. It is single-run per cell (no warm-up/measured-run median).
# Requires explicit TEST_REDIS_URI and TEST_DATABASE_URI; it needs no Git
# history.
benchmark-coordinated-settlement:
	@if [ -z "$$TEST_REDIS_URI" ] || [ -z "$$TEST_DATABASE_URI" ]; then \
		echo "TEST_REDIS_URI and TEST_DATABASE_URI must be set explicitly" >&2; \
		exit 2; \
	fi
	GOCACHE=$(GOCACHE) $(GOTEST) -v -timeout 45m -count=1 -tags=benchmark -run '^TestCoordinatedSettlementBenchmark$$' ./benchmarks

# Opt-in real-worker runtime benchmark. It builds the Relay binary once,
# provisions real Node 24 and Python 3.14 app containers, and runs identical
# isolated-event latency and multi-event throughput scenarios against Redis
# Streams and NATS JetStream. The bounded matrix covers same-app and cross-app
# invocation identities plus minimal, I/O, CPU, mixed, uneven, and
# simulated-sleep workloads; execution overlap is observed from handler timing.
# It requires root with writable fixed /apps and /run/relay paths (each worker
# child creates a private mount namespace and tmpfs over /run/relay for
# control-socket isolation), Docker, and explicit TEST_* endpoints; use
# ci-local-benchmark-runtime in the scoped CI runner, which runs as root.
# BENCHMARK_RUNTIME_PATTERN selects a focused -run subtest pattern and
# defaults to the whole runtime benchmark. The machine-readable results.json and
# human-readable summary.md are written under
# benchmarks/artifacts/runtime/<run-id>/ by default, or under
# $BENCHMARK_OUTPUT_DIR/<run-id>/ when that directory override is set
# (relative paths resolve from the module root). Failed runs retain an
# incomplete results.json/summary.md.
benchmark-runtime:
	@if [ -z "$$TEST_REDIS_URI" ] || [ -z "$$TEST_NATS_URI" ] || [ -z "$$TEST_DATABASE_URI" ]; then \
		echo "TEST_REDIS_URI, TEST_NATS_URI, and TEST_DATABASE_URI must be set explicitly" >&2; \
		exit 2; \
	fi
	GOCACHE=$(GOCACHE) $(GOTEST) -v -timeout 120m -count=1 -tags=benchmark -run '$(value BENCHMARK_RUNTIME_PATTERN)' ./benchmarks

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

# Runs the opt-in real-worker runtime benchmark as root inside the scoped CI
# container against its nested Docker daemon, starting Redis, NATS, and
# PostgreSQL. Default artifacts land under the project mount
# (benchmarks/artifacts/runtime/
# <run-id>/), so no extra host mount is required. BENCHMARK_RUNTIME_PATTERN and
# the optional BENCHMARK_OUTPUT_DIR directory override are forwarded unchanged;
# relative paths resolve from the module root (/src in the container).
ci-local-benchmark-runtime: ci-local-nats
	docker compose -p "$(CI_LOCAL_PROJECT)" -f compose.ci.yaml up -d --wait postgres redis
	BENCHMARK_RUNTIME_PATTERN='$(value BENCHMARK_RUNTIME_PATTERN)' \
	docker compose -p "$(CI_LOCAL_PROJECT)" -f compose.ci.yaml run --build --rm --no-deps \
		-e BENCHMARK_RUNTIME_PATTERN \
		-e "BENCHMARK_OUTPUT_DIR=$${BENCHMARK_OUTPUT_DIR:-}" \
		ci benchmark-runtime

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

# Dedicated focused Compose target for the real-worker Redis E2E: brings up
# only PostgreSQL and Redis for their TEST_* endpoints, then runs the e2e-redis
# mode inside the scoped CI container as root against its nested dockerd.
ci-local-e2e-redis:
	docker compose -p "$(CI_LOCAL_PROJECT)" -f compose.ci.yaml up -d --wait postgres redis
	docker compose -p "$(CI_LOCAL_PROJECT)" -f compose.ci.yaml run --build --rm --no-deps ci e2e-redis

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
