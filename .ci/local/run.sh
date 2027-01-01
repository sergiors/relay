#!/bin/sh
set -eu

docker_started=0
docker_pid=

diagnose_docker() {
    printf '%s\n' 'Nested Docker diagnostics (test command failed):'
    printf '%s\n' '--- docker info ---'
    timeout 5 docker info 2>&1 | head -n 40 || true
    printf '%s\n' '--- docker system df ---'
    timeout 5 docker system df --verbose 2>&1 | head -n 80 || true
    printf '%s\n' '--- BuildKit cache usage ---'
    timeout 5 docker buildx du 2>&1 | head -n 60 || true
    printf '%s\n' '--- relevant containers ---'
    timeout 5 docker ps -a --no-trunc 2>&1 | head -n 60 || true
    printf '%s\n' '--- relevant images ---'
    timeout 5 docker images --no-trunc 2>&1 | head -n 60 || true
    printf '%s\n' '--- dockerd log (last 80 lines) ---'
    tail -n 80 /var/log/dockerd.log 2>&1 || true
}

shutdown_docker() {
    [ "$docker_started" -eq 1 ] || return 0

    kill "$docker_pid" 2>/dev/null || true
    attempt=0
    while kill -0 "$docker_pid" 2>/dev/null; do
        process_stat=$(cat "/proc/$docker_pid/stat" 2>/dev/null || true)
        process_state=${process_stat##*) }
        process_state=${process_state%% *}
        [ "$process_state" = Z ] && break
        attempt=$((attempt + 1))
        if [ "$attempt" -ge 10 ]; then
            kill -KILL "$docker_pid" 2>/dev/null || true
            break
        fi
        sleep 1
    done
    wait "$docker_pid" 2>/dev/null || true
    docker_started=0
}

on_exit() {
    exit_status=$?
    trap - 0
    if [ "$exit_status" -ne 0 ] && [ "$docker_started" -eq 1 ]; then
        diagnose_docker || true
    fi
    shutdown_docker || true
    exit "$exit_status"
}

trap 'on_exit' 0

start_docker() {
    if [ "$docker_started" -eq 1 ]; then
        return
    fi

    /usr/local/bin/dockerd-entrypoint.sh dockerd > /var/log/dockerd.log 2>&1 &
    docker_pid=$!
    docker_started=1

    attempt=0
    until docker info >/dev/null 2>&1; do
        attempt=$((attempt + 1))

        if [ "$attempt" -ge 60 ]; then
            cat /var/log/dockerd.log
            exit 1
        fi

        sleep 1
    done
}

ensure_go_cache_ownership() {
    ci_uid=$(id -u ci)
    # The uv cache volume must be writable by the test user too: the root-run
    # python target (uv sync) can leave root-owned entries in it, and a
    # managed-install fallback running as ci then fails to initialize the
    # cache. Repair it exactly like the Go caches.
    mkdir -p /home/ci/.cache/go-build /go/pkg/mod /home/ci/.cache/uv
    if [ "$(stat -c %u /home/ci/.cache/go-build)" != "$ci_uid" ] ||
        [ "$(stat -c %u /go/pkg/mod)" != "$ci_uid" ] ||
        [ "$(stat -c %u /home/ci/.cache/uv)" != "$ci_uid" ]; then
        chown -R ci:docker /home/ci/.cache/go-build /go/pkg/mod /home/ci/.cache/uv
    fi
}

run_unit() {
    ensure_go_cache_ownership
    su-exec ci env GOCACHE=/home/ci/.cache/go-build go vet ./...
    su-exec ci make GOCACHE=/home/ci/.cache/go-build test-race
}

run_integration() {
    start_docker
    ensure_go_cache_ownership
    docker pull redis:8-alpine
    su-exec ci env GOCACHE=/home/ci/.cache/go-build go vet -tags=integration ./...
    su-exec ci make GOCACHE=/home/ci/.cache/go-build test-integration
}

run_e2e() {
    start_docker
    ensure_go_cache_ownership
    su-exec ci env GOCACHE=/home/ci/.cache/go-build go vet -tags=e2e ./...
    su-exec ci make GOCACHE=/home/ci/.cache/go-build test-e2e
}

run_nats_test() {
    ensure_go_cache_ownership
    su-exec ci env GOCACHE=/home/ci/.cache/go-build \
        go vet -tags='integration nats' ./internal/broker/nats ./tests/integration/nats
    su-exec ci make GOCACHE=/home/ci/.cache/go-build test-integration-nats
}

# The server-restart suite controls only a disposable JetStream container it
# provisions itself through this container's NESTED dockerd (DOCKER_HOST), so
# it starts dockerd like the other Docker-backed suites but needs no compose
# NATS, no PostgreSQL, and no TEST_NATS_URI: an externally managed server on
# the outer daemon is neither required nor touched by this suite.
run_nats_restart_test() {
    start_docker
    ensure_go_cache_ownership
    su-exec ci env GOCACHE=/home/ci/.cache/go-build \
        go vet -tags='integration nats' ./tests/integration/nats
    su-exec ci make GOCACHE=/home/ci/.cache/go-build test-integration-nats-restart
}

# The clustered suite likewise controls only a disposable three-server
# cluster it provisions itself through the nested dockerd, so it starts
# dockerd but needs no compose NATS, no PostgreSQL, and no TEST_NATS_URI.
run_nats_cluster_test() {
    start_docker
    ensure_go_cache_ownership
    su-exec ci env GOCACHE=/home/ci/.cache/go-build \
        go vet -tags='integration nats' ./tests/integration/nats
    su-exec ci make GOCACHE=/home/ci/.cache/go-build test-integration-nats-cluster
}

# The real-worker NATS E2E uses Relay's fixed /apps and /run/relay paths, so it
# runs as root inside this disposable CI container. The worker itself still uses
# the DinD daemon through DOCKER_HOST, exactly like the normal E2E suites.
run_e2e_nats() {
    start_docker
    ensure_go_cache_ownership
    export HOME=/root
    export GOCACHE=/tmp/relay-e2e-gocache
    go vet -tags='e2e nats' ./tests/e2e/nats
    mkdir -p /apps /run/relay
    go test -timeout 20m -count=1 -tags='e2e nats' ./tests/e2e/nats
}

# The clustered real-worker E2E follows run_e2e_nats but selects only
# the clustered scenarios, which provision their own three-server
# cluster through the nested dockerd instead of using TEST_NATS_URI.
run_e2e_nats_cluster() {
    start_docker
    ensure_go_cache_ownership
    export HOME=/root
    export GOCACHE=/tmp/relay-e2e-gocache
    go vet -tags='e2e nats' ./tests/e2e/nats
    mkdir -p /apps /run/relay
    TEST_NATS_CLUSTER=1 go test -timeout 20m -count=1 -tags='e2e nats' -run '^TestWorkerNATSClustered' ./tests/e2e/nats
}

# The real-worker Redis E2E follows run_e2e_nats: it invokes the production
# worker (BROKER=redis) as root so it can use Relay's fixed /apps and /run/relay
# paths, drives the nested dockerd through DOCKER_HOST exactly like the other
# Docker-backed suites, and relies on Compose for the explicit TEST_REDIS_URI
# and TEST_DATABASE_URI endpoints.
run_e2e_redis() {
    start_docker
    ensure_go_cache_ownership
    export HOME=/root
    export GOCACHE=/tmp/relay-e2e-gocache
    go vet -tags='e2e redis' ./tests/e2e/redis
    mkdir -p /apps /run/relay
    go test -timeout 20m -count=1 -tags='e2e redis' ./tests/e2e/redis
}

# The real-worker runtime benchmark uses Relay's fixed /apps and /run/relay
# paths and the nested dockerd (DOCKER_HOST), exactly like the real-worker NATS
# E2E. Child workers create private tmpfs mounts, so benchmark setup must run as
# root. Compose supplies the Redis, NATS, and PostgreSQL TEST_* URIs.
run_benchmark_runtime() {
    start_docker
    ensure_go_cache_ownership
    GOCACHE=/tmp/relay-benchmark-gocache go vet -tags=benchmark ./benchmarks
    GOCACHE=/tmp/relay-benchmark-gocache make benchmark-runtime
}

run_python() {
    (
        trap - 0
        cd packages/python
        uv sync --locked --extra tracing
        uv run --extra tracing mypy
        uv build
        uv run --extra tracing pytest
    )
}

run_node() {
    (
        trap - 0
        export npm_config_store_dir=/home/ci/.local/share/pnpm/store
        cd packages/node
        pnpm install --frozen-lockfile
        pnpm test
        pnpm pack --dry-run
    )
}

case "${1:-all}" in
    unit)
        run_unit
        ;;
    integration)
        run_integration
        ;;
    e2e)
        run_e2e
        ;;
    nats-test)
        run_nats_test
        ;;
    nats-restart-test)
        run_nats_restart_test
        ;;
    nats-cluster-test)
        run_nats_cluster_test
        ;;
    e2e-nats)
        run_e2e_nats
        ;;
    e2e-nats-cluster)
        run_e2e_nats_cluster
        ;;
    e2e-redis)
        run_e2e_redis
        ;;
    benchmark-runtime)
        run_benchmark_runtime
        ;;
    python)
        run_python
        ;;
    node)
        run_node
        ;;
    all)
        run_unit
        run_integration
        run_e2e
        run_python
        run_node
        ;;
    full)
        run_unit
        run_integration
        run_e2e
        su-exec ci make GOCACHE=/home/ci/.cache/go-build test-integration-race
        su-exec ci make GOCACHE=/home/ci/.cache/go-build test-e2e-race
        run_python
        run_node
        ;;
    *)
        echo "Usage: run-ci [unit|integration|e2e|nats-test|nats-restart-test|nats-cluster-test|e2e-nats|e2e-nats-cluster|e2e-redis|benchmark-runtime|python|node|all|full]"
        exit 2
        ;;
esac
