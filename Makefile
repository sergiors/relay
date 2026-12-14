.PHONY: test test-unit test-integration test-integration-nats \
	test-integration-nats-race test-integration-nats-restart test-integration-race test-e2e \
	test-e2e-race test-e2e-incontainer test-all test-race fmt vet up down ci-local \
	ci-local-unit ci-local-integration ci-local-e2e ci-local-python \
	ci-local-node ci-local-full ci-local-nats ci-local-nats-test \
	ci-local-nats-down ci-local-nats-clean ci-local-down ci-local-clean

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

# Opt-in JetStream capability suite for an explicitly configured host. Use
# make ci-local-nats-test to run it against the Compose-local NATS service.
test-integration-nats:
	@if [ -z "$${TEST_NATS_URI:-}" ]; then \
		echo "TEST_NATS_URI must be set explicitly; use make ci-local-nats-test or:" >&2; \
		echo "  TEST_NATS_URI=nats://host:4222 make test-integration-nats" >&2; \
		exit 1; \
	fi
	GOCACHE=$(GOCACHE) $(GOTEST) -timeout 10m -count=1 \
		-tags=integration,nats ./tests/integration/nats

# Opt-in race variant for an explicitly configured host.
test-integration-nats-race:
	@if [ -z "$${TEST_NATS_URI:-}" ]; then \
		echo "TEST_NATS_URI must be set explicitly; use make ci-local-nats-test or:" >&2; \
		echo "  TEST_NATS_URI=nats://host:4222 make test-integration-nats-race" >&2; \
		exit 1; \
	fi
	GOCACHE=$(GOCACHE) $(GOTEST) -race -timeout 10m -count=1 \
		-tags=integration,nats ./tests/integration/nats

# Opt-in real container restart persistence experiment. It uses Docker to
# create a unique file-backed NATS container and volume from the pinned Compose
# image, stops and starts that same container without removing the volume, and
# cleans up only those resources. TEST_NATS_URI remains mandatory.
test-integration-nats-restart:
	@if [ -z "$${TEST_NATS_URI:-}" ]; then \
		echo "TEST_NATS_URI must be set explicitly; use:" >&2; \
		echo "  TEST_NATS_URI=nats://host:4222 make test-integration-nats-restart" >&2; \
		exit 1; \
	fi
	@docker info >/dev/null 2>&1 || { \
		echo "Docker must be reachable for the NATS restart experiment" >&2; \
		exit 1; \
	}
	TEST_NATS_RESTART=1 GOCACHE=$(GOCACHE) $(GOTEST) -timeout 10m -count=1 \
		-tags=integration,nats ./tests/integration/nats \
		-run '^TestServerRestartPersistsFileBackedJetStreamState$$'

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

ci-local-python:
	docker compose -p "$(CI_LOCAL_PROJECT)" -f compose.ci.yaml run --build --rm --no-deps ci python

ci-local-node:
	docker compose -p "$(CI_LOCAL_PROJECT)" -f compose.ci.yaml run --build --rm --no-deps ci node

ci-local-full:
	docker compose -p "$(CI_LOCAL_PROJECT)" -f compose.ci.yaml up -d --wait postgres redis
	docker compose -p "$(CI_LOCAL_PROJECT)" -f compose.ci.yaml run --build --rm --no-deps ci full

ci-local-nats:
	docker compose -p "$(CI_LOCAL_PROJECT)" -f compose.ci.yaml --profile nats up -d --wait nats

ci-local-nats-test:
	docker compose -p "$(CI_LOCAL_PROJECT)" -f compose.ci.yaml --profile nats up -d --wait nats
	docker compose -p "$(CI_LOCAL_PROJECT)" -f compose.ci.yaml --profile nats run --build --rm --no-deps ci nats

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
