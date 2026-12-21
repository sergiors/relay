# Self-hosted deployment

Relay runs as a worker connected to Redis, PostgreSQL, and a Docker Engine. It
loads applications from `/apps` and runs their handlers in isolated containers.
This guide covers the repository's production Compose deployment. See
[configuration](configuration.md) for the full settings reference.

## Prerequisites

- Docker Engine and Docker Compose.
- Production Redis and PostgreSQL services reachable by Relay. They are not
  provisioned by `compose.prod.yaml`.
- The production Compose file's required environment and supporting files (see
  [Configuration](#configuration)).
- Any network named in `NETWORKS` must exist before startup; Relay does not
  create workload networks. See [Configuration](configuration.md) for networking
  behavior.

## Configuration

The production Compose file is not self-contained as checked in: its `.env`
file and mounted observability configuration files are absent from this
workspace. Supply and review them before deployment. `docker compose config
--quiet` validates Compose configuration and required environment interpolation;
it does not check that bind-mount source files exist. With short bind-mount
syntax, `up` may create missing host paths as empty files or directories, so
check the sources explicitly before starting.

Create `.env` beside `compose.prod.yaml`. Compose requires `RELAY_IMAGE`,
`BROKER`, `NODE_ID`, `SERVICE_BIND_ADDR`, `ACME_EMAIL`, `TEMPO_VERSION`,
`OTEL_VERSION`, `ALLOY_VERSION`, `GRAFANA_VERSION`, `GRAFANA_DOMAIN`,
`GRAFANA_ADMIN_USER`, and `GRAFANA_ADMIN_PASSWORD`. `SERVICE_ADVERTISE_ADDR`
is optional and defaults to `SERVICE_BIND_ADDR` when empty. The same file must
set `BROKER` to `redis` or `nats` and configure that broker's settings together
with `DATABASE_URI`: Redis requires `REDIS_URI`, `REDIS_STREAM`, and
`REDIS_GROUP`, while NATS requires `NATS_URI`, `NATS_STREAM`, `NATS_SUBJECT`,
`NATS_CONSUMER`, and `NATS_KV_BUCKET`.
There is no default broker. Choose values appropriate to your
deployment; do not use development credentials or an untested Relay image.

`NODE_ID` must be unique among concurrent nodes, stable across restarts,
and at most 128 characters using only ASCII letters, digits, `.`, `_`, and `-`.

`SERVICE_BIND_ADDR` is the per-node host IP Docker actually binds published
service ports on. It must exist on that host and be usable/reachable from
Traefik. For a single-host deployment, the Compose edge bridge gateway
(`172.30.0.1`) is a valid example; for multiple hosts, use each node's unique
LAN, VPN, or other routable address. `SERVICE_ADVERTISE_ADDR` defaults to the
bind address and only changes the backend address returned by discovery. If it
differs from the bind address, traffic to `advertisedIP:hostPort` must reach the
bound interface/port through operator-managed forwarding or NAT. Do not use the
same bind or advertised address on multiple hosts unless that traffic really
reaches the intended node.

The production Compose file mounts the host Docker socket read-only into Relay,
sets `NETWORKS=relay` for optional app connectivity, publishes routed service
ports with `SERVICE_BIND_ADDR`/`SERVICE_ADVERTISE_ADDR`, and enables the
discovery API with `DISCOVERY_ADDR`. Traefik reads that API with its HTTP
provider; Relay generates no Traefik labels. The Relay worker/container may
join an operator-managed private network (the Compose `edge` network, named
`traefik`, in this example) so Traefik can reach the discovery API. Relay no
longer adds routed SERVICE containers to a special proxy network; their
reachability is through published host ports, and operator `NETWORKS` still
apply. The discovery listener is not published on a host port; it is only
reachable from the networks Relay joins, and it has no authentication.
See [Configuration](configuration.md#service-routing) and
[Services](services.md#routing-provider).

If using a Docker socket proxy, allow Relay's required Docker network
management and container create, inspect, and removal operations. The read-only
socket mount does not restrict Docker API operations; a compromised Relay
process can use the daemon's full authority, often equivalent to host root.
Workload-container hardening is not protection against a compromised Relay
process. Consult [configuration](configuration.md) before
changing the networks.

### Infisical provider

To use Infisical for template secret references:

1. In Infisical, select the project, environment, and base secret path Relay
   should read. Create a Machine Identity, enable Universal Auth, and issue its
   client ID and client secret.
2. Grant that identity read-only access limited to the required project,
   environment, base path, and any folders templates reference. It does not
   need write access.
3. Provide the settings below to the Relay service. Keep the client secret in a
   protected deployment environment or secret manager; do not commit it in
   Compose files or `.env` files.

Relay uses Infisical Cloud by default. For self-hosted Infisical, set
`INFISICAL_SITE_URL` to its HTTPS origin; certificate verification remains
enabled. See [Configuration](configuration.md) for defaults and conditional
requirements.

Add this environment wiring to the Relay service in Compose:

```yaml
services:
  relay:
    environment:
      SECRETS_PROVIDER: infisical
      INFISICAL_SITE_URL: ${INFISICAL_SITE_URL:-https://app.infisical.com}
      INFISICAL_PROJECT_ID: ${INFISICAL_PROJECT_ID:?required}
      INFISICAL_ENVIRONMENT: ${INFISICAL_ENVIRONMENT:?required}
      INFISICAL_SECRET_PATH: ${INFISICAL_SECRET_PATH:-/}
      INFISICAL_CLIENT_ID: ${INFISICAL_CLIENT_ID:?required}
      INFISICAL_CLIENT_SECRET: ${INFISICAL_CLIENT_SECRET:?required}
```

Supply the interpolated values through the deployment environment or its secret
manager. Compose passes the client secret to the Relay process; protect access
to the process environment and rendered Compose configuration.

Templates keep the same provider-neutral syntax. Each reference is resolved
from the configured Infisical project, environment, and path. A reference may
name a secret in the base folder or in a nested folder: the final segment is
the secret key and any preceding segments extend `INFISICAL_SECRET_PATH`.

```yaml
runtime: nodejs24.x

secrets:
  DATABASE_URI: database-uri
  TYPESENSE_DSN: services/typesense-dsn
  API_TOKEN: services/external/api-token

events:
  - handler: handler.handler
    pattern:
      recordType: [INSERT]
```

Grant the Machine Identity read-only access to the configured base path and
every folder a template references. `relay secret ls` lists names from the
selected provider; with Infisical active, it lists names from the configured
Infisical scope only (not recursively) without displaying values.
`relay secret set` and `relay secret rm` manage flat local files under
`/var/lib/relay/secrets` only, and fail when Infisical is selected. Manage
Infisical secrets in Infisical.

From the repository root, verify all referenced observability sources are
present and review their contents:

```sh
test -f prometheus.yml && test -f loki.yaml && test -f tempo.yaml && \
  test -f otel-collector.yaml && test -f alloy/config.alloy && \
  test -d grafana/provisioning
```

These config files and directory must be supplied at the referenced paths.

## Start Relay

Only after the `.env`, observability sources, networks, and external services
are ready and the checks above pass, validate and start the stack:

```sh
docker compose -f compose.prod.yaml config --quiet
docker compose -f compose.prod.yaml up -d
```

## Verify

Check container status and Relay readiness:

```sh
docker compose -f compose.prod.yaml ps
docker compose -f compose.prod.yaml exec -T relay relay health
```

On success, `relay health` prints `healthy`. It exits with an error if no worker
is available or the worker is unhealthy. To inspect startup or runtime logs:

```sh
docker compose -f compose.prod.yaml logs -f relay
```

During startup, look for `Worker ready to consume` in the Relay logs.

## Connect Applications (Git workflow)

For Git setup and deployment steps, see
[Git-managed apps](operations.md#git-managed-apps). The production Compose file
does not expose a webhook endpoint.

For example, the `welcome-email-node` app uses the `nodejs24.x` runtime and
matches PostgreSQL CDC `INSERT` events for the `users` table, exposed as
`tableName`. Its handler reads `event.newImage` and logs a welcome-email message.
See [apps](apps.md), [events](events.md), and [services](services.md) for app
behavior and configuration.

## Manage Relay

Run CLI commands inside the Relay container. Choose an app from `relay app ls`;
replace `my-app` below with its actual name. The JSON passed to `app invoke`
must match that app's event pattern, or no handler may match. The sample JSON
below is specifically for `welcome-email-node`; use it only if that app is in
your Git-sourced applications, otherwise supply a matching event for your app.

```sh
docker compose -f compose.prod.yaml exec -T relay relay app ls
docker compose -f compose.prod.yaml exec -T relay relay app inspect my-app
docker compose -f compose.prod.yaml exec -T relay relay app invoke my-app - <<'EOF'
{"recordType":"INSERT","tableName":"users","newImage":{"email":"alice@example.com"}}
EOF
docker compose -f compose.prod.yaml exec -T relay relay stats
docker compose -f compose.prod.yaml exec -T relay relay dlq ls
```

`app ls` and `app inspect` read PostgreSQL state; `stats` reads persisted
statistics. `app invoke` runs a handler synchronously using the running worker
and does not publish to Redis. Event-driven handlers require events to be
published to the configured Redis stream. `health` and `app invoke` require a
live worker.

With the local provider active, set a secret with a hidden interactive prompt,
then confirm its name is listed (secret values are not shown):

```sh
docker compose -f compose.prod.yaml exec -it relay relay secret set API_KEY
docker compose -f compose.prod.yaml exec -T relay relay secret ls
```

`relay secret set` applies only to the local provider. With Infisical active,
`relay secret ls` lists names from Infisical, while `set` and `rm` fail; use
Infisical itself to manage those secrets. Only one provider is active at a time.

For a dead-letter entry, copy the full ID shown by `relay dlq ls` (64 lowercase
hexadecimal characters). Run
`docker compose -f compose.prod.yaml exec -T relay relay dlq inspect ID`
to inspect it, or
`docker compose -f compose.prod.yaml exec -T relay relay dlq replay ID`
to retry it. An unknown or malformed ID is rejected; `relay dlq inspect`, `relay
dlq replay`, and `relay dlq rm` require the exact full ID. Replay requires a
running worker and removes the entry only on success. See [CLI](cli.md) for the
complete command reference.

## Observability

The production Compose stack includes Prometheus for metrics, Loki and Alloy
for container logs, Tempo for traces, an OpenTelemetry collector, and Grafana
for viewing telemetry. The required configuration mounts are currently absent
from the repository, so these services cannot be assumed to validate, start,
or have working dashboards until those files are supplied and reviewed. Relay's
`relay stats` is also available through the CLI without Grafana.
Relay's metrics endpoint on port `9090` is not published on a host port; it is
reachable from networks joined by Relay (`runtime` and `edge`).
Grafana is routed through Traefik using the configured domain. Traefik still
loads file/dynamic configuration for externally managed services such as
Grafana; Relay's own services are discovered through the HTTP provider. Traefik's
HTTPS certificate uses HTTP-01, so the domain must resolve publicly to this
ingress and be reachable on ports 80 and 443.

## Updates and Persistence

Set `RELAY_IMAGE` to a tested release tag or digest, then update only the Relay
service:

```sh
docker compose -f compose.prod.yaml pull relay
docker compose -f compose.prod.yaml up -d --no-deps relay
docker compose -f compose.prod.yaml exec -T relay relay health
```

The `relay-data` volume contains Relay secrets, Git key/configuration, and
checkouts; `relay-apps` contains synchronized app files. Preserve both across
restarts and upgrades. Redis and PostgreSQL persistence is managed by their
respective services. Back up these stores according to your recovery
requirements; do not remove volumes as part of routine updates. See
[operations](operations.md) for lifecycle and recovery details.

## Troubleshooting

- If `compose ... config --quiet` fails, check the required `.env` values and
  Compose syntax. Check bind-mount sources separately with the presence checks
  in [Configuration](#configuration); `config --quiet` does not verify them.
- If the Relay container does not become healthy, check its logs and verify
  `NODE_ID`, Docker Engine access, and Redis/PostgreSQL connectivity.
- If the worker fails at startup, verify every network configured in
  `NETWORKS` exists and that Relay can access Docker Engine.
- If apps are missing or stale, check `relay git status` and run `relay git sync`
  after confirming the configured source and path.
- If application commands cannot read status, verify PostgreSQL availability;
  commands that execute work also need a live worker.

## Development Compose

`compose.yaml` is a standalone local quick-start that runs the published Relay
image, bind-mounts `./apps` at `/apps`, mounts the host Docker socket read-only,
and provisions local Redis, PostgreSQL, and Traefik. Relay publishes routed
service ports on the compose bridge gateway and Traefik reads its discovery API.
Place an app under `./apps` to run it. This development stack is not a substitute for the production
deployment described above, which uses externally managed dependencies and
production configuration.
