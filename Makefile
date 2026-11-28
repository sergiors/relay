.PHONY: test test-unit test-integration test-integration-race \
	test-e2e test-e2e-race test-all test-race fmt vet up down ci-local \
	ci-local-unit ci-local-integration ci-local-e2e ci-local-python \
	ci-local-node ci-local-full ci-local-down ci-local-clean

GOCACHE ?= /tmp/go-build
GO := go
GOTEST ?= $(GO) test
GOMODCACHE ?= $(shell $(GO) env GOMODCACHE)
E2E_GO_IMAGE ?= golang:1.27

# Package-local tagged exceptions keep conventional filenames beside their
# package: _integration_test.go, _e2e_test.go, and _incontainer_e2e_test.go for
# the nested control-network topology case. They are discovered from go list
# file metadata by filename suffix — never a maintained package list — while
# the physical tests/ trees run directly below. Under plain -tags=e2e the
# in-container file is excluded by its e2e && relayincontainer constraint, and
# only the dedicated in-container suffix selects packages for the nested run,
# so ordinary E2E files never enter it.
integration-exceptions = $$(GOCACHE=$(GOCACHE) $(GO) list -tags=integration -f '{{.ImportPath}} {{join .TestGoFiles " "}} {{join .XTestGoFiles " "}}' ./internal/... | grep '_integration_test\.go' | cut -d' ' -f1 | sort -u)
e2e-exceptions = $$(GOCACHE=$(GOCACHE) $(GO) list -tags=e2e -f '{{.ImportPath}} {{join .TestGoFiles " "}} {{join .XTestGoFiles " "}}' ./internal/... | grep '_e2e_test\.go' | cut -d' ' -f1 | sort -u)
incontainer-e2e-exceptions = $$(GOCACHE=$(GOCACHE) $(GO) list -tags=e2e,relayincontainer -f '{{.ImportPath}} {{join .TestGoFiles " "}} {{join .XTestGoFiles " "}}' ./internal/... | grep '_incontainer_e2e_test\.go' | cut -d' ' -f1 | sort -u)

test: test-unit

test-unit:
	GOCACHE=$(GOCACHE) $(GOTEST) ./...

test-integration:
	GOCACHE=$(GOCACHE) $(GOTEST) -timeout 20m -tags=integration ./tests/integration/... $(integration-exceptions)

test-e2e:
	GOCACHE=$(GOCACHE) $(GOTEST) -timeout 20m -tags=e2e ./tests/e2e/... $(e2e-exceptions)
	docker run --rm \
		-v /var/run/docker.sock:/var/run/docker.sock \
		-v "$(CURDIR):/src" \
		-v "$(GOCACHE):/go-cache" \
		-v "$(GOMODCACHE):/go/pkg/mod:ro" \
		-w /src -e GOCACHE=/go-cache \
		$(E2E_GO_IMAGE) $(GOTEST) -timeout 20m \
		-tags=e2e,relayincontainer -count=1 \
		$(incontainer-e2e-exceptions)

test-all: test-unit test-integration test-e2e

test-race:
	GOCACHE=$(GOCACHE) $(GOTEST) -race ./...

test-integration-race:
	GOCACHE=$(GOCACHE) $(GOTEST) -race -timeout 20m -tags=integration ./tests/integration/... $(integration-exceptions)

test-e2e-race:
	GOCACHE=$(GOCACHE) $(GOTEST) -race -timeout 20m -tags=e2e ./tests/e2e/... $(e2e-exceptions)
	docker run --rm \
		-v /var/run/docker.sock:/var/run/docker.sock \
		-v "$(CURDIR):/src" \
		-v "$(GOCACHE):/go-cache" \
		-v "$(GOMODCACHE):/go/pkg/mod:ro" \
		-w /src -e GOCACHE=/go-cache \
		$(E2E_GO_IMAGE) $(GOTEST) -race -timeout 20m \
		-tags=e2e,relayincontainer -count=1 \
		$(incontainer-e2e-exceptions)

fmt:
	$(GO) fmt ./...

vet:
	GOCACHE=$(GOCACHE) $(GO) vet ./...

up:
	docker compose up -d --build

down:
	docker compose down

ci-local:
	docker compose -p relay-ci-local -f compose.ci.yaml up -d --wait postgres redis
	docker compose -p relay-ci-local -f compose.ci.yaml run --build --rm --no-deps ci all

ci-local-unit:
	docker compose -p relay-ci-local -f compose.ci.yaml run --build --rm --no-deps ci unit

ci-local-integration:
	docker compose -p relay-ci-local -f compose.ci.yaml up -d --wait postgres redis
	docker compose -p relay-ci-local -f compose.ci.yaml run --build --rm --no-deps ci integration

ci-local-e2e:
	docker compose -p relay-ci-local -f compose.ci.yaml up -d --wait postgres
	docker compose -p relay-ci-local -f compose.ci.yaml run --build --rm --no-deps ci e2e

ci-local-python:
	docker compose -p relay-ci-local -f compose.ci.yaml run --build --rm --no-deps ci python

ci-local-node:
	docker compose -p relay-ci-local -f compose.ci.yaml run --build --rm --no-deps ci node

ci-local-full:
	docker compose -p relay-ci-local -f compose.ci.yaml up -d --wait postgres redis
	docker compose -p relay-ci-local -f compose.ci.yaml run --build --rm --no-deps ci full

ci-local-down:
	docker compose -p relay-ci-local -f compose.ci.yaml down

ci-local-clean:
	docker compose -p relay-ci-local -f compose.ci.yaml down --volumes
