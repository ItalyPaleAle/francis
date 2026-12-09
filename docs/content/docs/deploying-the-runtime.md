---
title: "Deploying the runtime"
weight: 28
---

In the [remote topology](/docs/topologies#remote-topology), the **runtime** is a standalone control plane: it owns the data store and coordinates placement, state, and alarms for a fleet of stateless worker hosts. This page covers obtaining, configuring, and running the runtime.

If you're using the [local topology](/docs/topologies#local-topology), you don't need the runtime — skip this page.

## Getting the runtime

The recommended way to run the runtime is the published container image. Pre-compiled binaries are also available.

> **Use UDP for port forwarding**  
> The runtime's WebTransport server runs over HTTP/3 (QUIC), which is based on UDP. Whenever you publish the runtime's port (in `docker run`, Compose, a firewall rule, or a load balancer) make sure it's the UDP port, not TCP.

### Container image (Docker or Podman)

The runtime is published to the GitHub Container Registry as `ghcr.io/italypaleale/francis`. Images are multi-arch (`linux/amd64`, `linux/arm64`, and `linux/arm/v7`). The available tags are:

- A full version, e.g. `1.2.3`.
- Floating `1.2` and `1` tags that track the latest patch/minor.

Mount your configuration file into the container at a [well-known path](#config-file-location) so the runtime discovers it automatically. The example below mounts the config at `/etc/francis/config.yaml`, mounts a named volume for the SQLite data store, and publishes the UDP port:

```sh
docker run \
  --name francis-runtime \
  -p 7400:7400/udp \
  -v "$(pwd)/config.yaml:/etc/francis/config.yaml:ro" \
  -v francis-data:/data \
  ghcr.io/italypaleale/francis:0
```

Or, with [Podman](https://podman.io/):

```sh
podman run \
  --name francis-runtime \
  -p 7400:7400/udp \
  -v "$(pwd)/config.yaml:/etc/francis/config.yaml:ro" \
  -v francis-data:/data \
  ghcr.io/italypaleale/francis:0
```

> The image is built on a distroless base and runs as a **non-root** user (UID 65532). When using SQLite, persist the SQLite store on a volume, then point `provider.connectionString` at the mounted volume (for example `/data/data.db`). The data directory must be writable by that user.

The image ships with a `HEALTHCHECK` that probes the locally-running runtime, so `docker ps` and orchestrators report container health automatically.

### Docker Compose

To run the runtime under Docker Compose, drop this into a `docker-compose.yaml` next to your `config.yaml`:

```yaml
services:
  runtime:
    image: ghcr.io/italypaleale/francis:0
    ports:
      - "7400:7400/udp"
    volumes:
      - ./config.yaml:/etc/francis/config.yaml:ro
      - francis-data:/data
    restart: unless-stopped

volumes:
  francis-data:
```

Then start it in the background:

```sh
docker compose up -d
```

### Kubernetes (Helm)

A Helm chart that runs the runtime as a StatefulSet is published to the GitHub Container Registry as an OCI artifact, alongside the container image. Its version always matches the runtime version it deploys.

JWT bootstrap is enabled by default, so find your Kubernetes cluster's issuer and JWKS endpoint with `kubectl get --raw /.well-known/openid-configuration | jq '{issuer, jwks_uri}'` and provide them when you install:

```sh
helm install francis oci://ghcr.io/italypaleale/charts/francis \
  --version 0.3.0 \
  --namespace francis --create-namespace \
  --set-string 'runtimePSKs[0]=change-me-runtime-psk' \
  --set-string 'bootstrap.jwt.issuer=<your Kubernetes OIDC issuer>' \
  --set-string 'bootstrap.jwt.audience=francis-runtime' \
  --set-string 'bootstrap.jwt.jwksURL=<your Kubernetes OIDC JWKS URL>'
```

That deploys one replica backed by SQLite on a persistent volume. For a highly-available control plane, point the chart at PostgreSQL and scale up (up to four replicas):

```sh
helm install francis oci://ghcr.io/italypaleale/charts/francis \
  --version 0.3.0 \
  --namespace francis --create-namespace \
  --set replicaCount=3 \
  --set database.type=postgres \
  --set-string 'database.postgres.connectionString=postgres://user:password@postgres:5432/francis' \
  --set-string 'runtimePSKs[0]=change-me-runtime-psk' \
  --set-string 'bootstrap.jwt.issuer=<your Kubernetes OIDC issuer>' \
  --set-string 'bootstrap.jwt.audience=francis-runtime' \
  --set-string 'bootstrap.jwt.jwksURL=<your Kubernetes OIDC JWKS URL>'
```

SQLite is limited to a single replica, since one runtime owns the database file.

The chart creates a headless Service, so every replica gets a stable DNS name such as `francis-0.francis-headless.francis.svc.cluster.local:7400`. Pass all of them to `remote.WithRuntimeAddresses(…)` on your workers, and remember that the port is **UDP**.

The chart's source lives in [`charts/francis`](https://github.com/ItalyPaleAle/francis/tree/main/charts/francis), and its [README](https://github.com/ItalyPaleAle/francis/tree/main/charts/francis) documents the full list of options, including JWT bootstrap with projected service account tokens, OpenTelemetry export, and supplying the configuration from a Secret you manage yourself.

### Pre-compiled binaries

Pre-compiled binaries are attached to every release on the [releases page](https://github.com/ItalyPaleAle/francis/releases). Builds are published for Linux (`amd64`, `arm64`, `armv7`), macOS (`arm64`), and FreeBSD (`amd64`, `arm64`).

Download the archive for your platform, extract it, and run the `francis` binary inside:

```sh
# Replace VERSION and the platform suffix to match the release you want
VERSION=1.2.3
curl -LO https://github.com/ItalyPaleAle/francis/releases/download/v${VERSION}/francis-${VERSION}-linux-amd64.tar.gz
tar -xzf francis-${VERSION}-linux-amd64.tar.gz

# Point the runtime at your config file
./francis-${VERSION}-linux-amd64/francis -c ./config.yaml
```

## Configuration

The runtime is configured with a YAML file.

A minimal configuration:

```yaml
# Address and port the runtime's WebTransport server listens on (using UDP)
bind: "0.0.0.0:7400"

# The runtime PSKs derive the cluster CA
# Every runtime sharing these keys is the same certificate issuer
# Keep them secret
runtimePSKs:
  - "change-me-runtime-psk"

# How joining hosts authenticate themselves to the runtime
bootstrap:
  method: psk
  hostPSK: "change-me-host-bootstrap-psk"

# Where state and alarms are stored
# The backend is inferred from the connection string
provider:
  connectionString: "data.db"
  # Optional: warn about slow SQL statements
  # queryLog:
  #   slowThreshold: "250ms" # Warn-log queries slower than this
  #   includeParameters: false # Include parameter values in traces and SQL text logs
  # Optional: warn about slow provider operations on every backend (including memory)
  # operationLog:
  #   slowThreshold: "500ms"

log:
  level: info
```

### Config file location

The runtime looks for its configuration in this order:

1. The path passed with the `-c` flag, if set.
2. The path in the `FRANCIS_CONFIG` environment variable, if set.
3. The first `config.yaml`, `config.yml`, or `config.json` found in one of these directories:
   - `~/.francis`
   - `/etc/francis`

Subcommands (`print-ca`, `healthcheck`, `backup`, and `restore`) resolve the config the same way.  
The `dashboard` subcommand, which serves the [standalone dashboard](/docs/dashboard#standalone), reads no configuration.

### Configuration reference

| Key | Description |
|-----|-------------|
| `bind` | Address and port the runtime listens on. Default `:8443`. Other runtime replicas reach this one at the same address, except that a missing or unspecified host (such as `:8443` or `0.0.0.0:8443`) is replaced with this machine's IP. See [Running multiple runtime replicas](#running-multiple-runtime-replicas). |
| `runtimeId` | Optional identifier for this runtime, used in its server certificate, logs, and traces. The `FRANCIS_RUNTIME_ID` environment variable overrides it, so replicas sharing one config file can each get a distinct ID. When neither is set, the runtime picks a random ID on every start. |
| `advertiseAddress` | Optional address other runtime replicas dial to reach this one, replacing the one derived from `bind`. It's a host, such as `10.0.0.5` or `francis-0.example.com`, or a `host:port`. Without a port, the port of `bind` is used, since replicas talk to each other over the runtime's WebTransport server. Include a port only when other replicas reach this one on a different port, such as behind port mapping. The `FRANCIS_ADVERTISE_ADDRESS` environment variable overrides it. Set it when the derived address isn't one other replicas can reach. See [Running multiple runtime replicas](#running-multiple-runtime-replicas). |
| `runtimePSKs` | List of runtime pre-shared keys from which the cluster CA is derived. **Required.** |
| `bootstrap.method` | How hosts authenticate when joining: `psk` or `jwt`. **Required.** |
| `bootstrap.hostPSK` | The shared host bootstrap secret, for `method: psk`. Must be at least 32 bytes long. |
| `bootstrap.jwt.issuer` / `audience` / `jwksURL` / `staticJWKS` | JWT validation settings, for `method: jwt`. Tokens must include `exp` at most `1h` in the future. |
| `bootstrap.jwt.allowedSubjects` | Optional list of allowed `sub` values or `*` patterns (e.g. `"system:serviceaccount:my-namespace:*"`) for `method: jwt`. |
| `provider.connectionString` | Connection string for the data store. The backend is inferred from its scheme. `postgres://…` or `postgresql://…` selects the standard PostgreSQL provider, `memory` selects the non-durable in-memory provider, and anything else selects the standard SQLite provider. Prefix the same values with `standalone:` to use the single-runtime provider with in-memory reads and optional PostgreSQL or SQLite persistence. **Required.** |
| `provider.queryLog.enabled` | Log every SQL statement at Debug level with its duration when the provider opens the connection. Default `false`. |
| `provider.queryLog.includeParameters` | Include parameter values as `db.query.parameter.<name-or-position>` attributes in traces and in SQL logs that include query text. This may expose sensitive data. Default `false`. |
| `provider.queryLog.slowThreshold` | Log a Warn record for every SQL statement that reaches this duration (e.g. `"250ms"`). At Info level the warning omits SQL text and parameters. Warnings are disabled by default or when the value is zero. |
| `provider.operationLog.enabled` | Log every provider operation at Debug level with its duration (for every backend, including memory). Default `false`. |
| `provider.operationLog.slowThreshold` | Log successful slow operations at Warn and domain warnings or failures at their policy level when operation logging is otherwise disabled. Warnings are disabled by default or when the value is zero. |
| `workloadCertTTL` | Lifetime of the workload certificates issued to hosts. Default `1h`. |
| `healthCheckDeadline` | Maximum interval between host health pings. A host that has not checked in within the deadline is considered gone and its actors are placed elsewhere. Must be greater than `1s`, recommended not less than `20s`. Default `20s`. |
| `alarmsPollInterval` | How often the runtime polls for due alarms. Default `1500ms`. |
| `alarmsLeaseDuration` | How long an alarm lease is held while executing. Default `20s`. |
| `shutdownGracePeriod` | Grace period for a clean shutdown. Default `30s`. |
| `forceLegacyCrypto` | Keep this runtime on Ed25519 credentials, holding the cluster at feature level 0 while the runtime is running. Enable it during an upgrade while older nodes are offline or untracked, then unset it once all nodes are upgraded. The runtime refuses to start once the cluster has switched to ML-DSA-87. Will be deprecated in a future release. See [Post-quantum credentials](/docs/security#post-quantum-credentials) for when this is needed. Default `false`. |
| `log.level` | `debug`, `info`, `warn`, or `error`. |
| `log.json` | Log in structured JSON instead of text. Default `false`. |
| `management.enabled` | Serve the [management REST API](/docs/management-api) and its [dashboard](/docs/dashboard). Default `false`, in which case no TCP port is opened. |
| `management.bind` | TCP address and port the management API listens on. Default `127.0.0.1:7401`. Set it to an address such as `0.0.0.0:7401` to listen on all interfaces, for example to reach the API from outside a container. The runtime logs a warning at startup when this is not a loopback address and TLS is not configured. |
| `management.readOnlyTokens` | Bearer tokens that get every scope except those ending in `:manage`, so they can read everything but perform no actions. |
| `management.managementTokens` | Bearer tokens that get every scope, including actions. When the API is enabled, at least one token is required across the two lists. Every token must be at least 32 characters long, and no token may appear more than once across both lists. |
| `management.allowedOrigins` | Browser origins allowed to call the management API, such as a [standalone dashboard](/docs/dashboard#standalone) at `http://localhost:7402`, or `https://my.gofrancis.dev` for the [hosted dashboard](/docs/dashboard#hosted). Each is a scheme, host, and optional port, matched exactly, and `"*"` allows any origin. Default empty, in which case only the dashboard served by the runtime itself can call the API from a browser. |
| `management.disableUpdateChecks` | Disable daily checks for new Francis releases. Checks are anonymous and do not send telemetry information, however the server's access log may store your node's public IP address for a brief period. Default `false`. |
| `management.tls.certFile` / `keyFile` | Paths to a PEM certificate chain and private key, to serve the management API over HTTPS. Set both or neither. They're loaded at startup, so restart the runtime after renewing the certificate. |

Durations accept Go duration strings (e.g. `"1h"`, `"1500ms"`).

For exporting traces, metrics, and logs via OpenTelemetry, see [Observability](/docs/observability).

## Host bootstrap

When a worker first connects, it must prove it's allowed to join. The runtime supports two bootstrap methods:

### Pre-shared key (PSK)

The simplest method: the worker proves knowledge of a shared secret via a channel-bound challenge-response.

```yaml
bootstrap:
  method: psk
  hostPSK: "change-me-host-bootstrap-psk"
```

The worker must be configured with the matching key using `remote.WithHostBootstrapPSK([]byte(...))`.

### JWT

The worker presents a JWT that the runtime validates against a JWKS. This suits environments that already issue identity tokens (for example, Kubernetes projected service-account tokens).

```yaml
bootstrap:
  method: jwt
  jwt:
    issuer: "https://issuer.example.com"
    audience: "francis-runtime"
    jwksURL: "https://issuer.example.com/.well-known/jwks.json"
    allowedSubjects:
      - "system:serviceaccount:my-namespace:*"
```

The worker provides the token with `remote.WithHostBootstrapJWTFile("/path/to/token")` (re-read on each bootstrap, so rotated tokens are picked up) or `remote.WithHostBootstrapJWT(token)` for a static token.

After a successful bootstrap, the runtime issues the host a short-lived workload certificate, and all later connections — to the runtime and between peer hosts — use mTLS. See [Security](/docs/security) for the full model.

## Pinning the cluster CA

To close the trust gap on a host's very first connection, print the cluster CA and pin it on your workers:

```sh
francis print-ca
```

When running from a container, invoke the same subcommand inside it — for example with the config mounted at the well-known path as above:

```sh
docker run --rm \
  -v "$(pwd)/config.yaml:/etc/francis/config.yaml:ro" \
  ghcr.io/italypaleale/francis:0 \
  print-ca
```

Pass the PEM output to the worker via `remote.WithPinnedCA(caPEM)`. Pinning is strongly recommended — especially with JWT bootstrap, where a bearer token would otherwise be exposed to a meddler-in-the-middle on the first connection. Only use `remote.WithUnsafeNoPinnedCA()` for local testing.

The output contains two roots per runtime PSK, each preceded by a comment line with its algorithm and SHA-256 fingerprint (in the format `openssl x509 -fingerprint -sha256` prints): the post-quantum ML-DSA-87 root first, followed by the legacy Ed25519 root. New clusters use ML-DSA-87 immediately, so pin only the ML-DSA-87 roots. When upgrading an existing cluster, pin both until the migration completes, then remove the Ed25519 roots. Any worker that does not pin an ML-DSA-87 root holds the cluster on Ed25519. See [Post-quantum credentials](/docs/security#post-quantum-credentials).

The [dashboard](/docs/dashboard) shows the same roots on its **Runtimes** page, with their fingerprints and the bundle to pin. Don't use this when connecting to the management API over plain HTTP from another machine: use `print-ca` in that case, or connect over HTTPS.

## Connecting workers

A worker is an ordinary `host/remote` host. The key options are the runtime address(es), the bootstrap credential, and the pinned CA:

```go
h, err := remote.NewHost(
	remote.WithAddress("10.0.0.5:7571"),       // peer address other hosts reach this one at
	remote.WithRuntimeAddresses("10.0.0.1:7400", "10.0.0.2:7400"), // runtime replicas
	remote.WithHostBootstrapPSK([]byte(os.Getenv("FRANCIS_HOST_BOOTSTRAP_PSK"))),
	remote.WithPinnedCA(caPEM),
)
```

`WithRuntimeAddresses` accepts multiple runtime replicas. The host connects to one at a time and rolls over to another on failure.

## Running multiple runtime replicas

For availability, you can run multiple runtime replicas that share the same `runtimePSKs` (so they form one certificate issuer) and the same database. Workers list all of them in `WithRuntimeAddresses` and fail over automatically.

Multiple replicas require PostgreSQL, since a SQLite database can be owned by one runtime only.

Replicas also talk to each other, for operations related to the [management API](/docs/management-api), using the runtime's existing UDP port.

Each replica with the management API enabled registers the address other replicas use to reach it. Unless you set `advertiseAddress` (or the `FRANCIS_ADVERTISE_ADDRESS` environment variable), it's derived from `bind`:

- When `bind` has a specific host, such as `10.0.0.1:8443`, replicas dial that address as-is.
- When `bind` has no host or an unspecified one, such as the default `:8443`, the runtime picks the IP of the interface it would use for outbound traffic, falling back to its interface addresses.

If the derived address isn't reachable by the other replicas, set `advertiseAddress` (or the `FRANCIS_ADVERTISE_ADDRESS` environmental variable) to a host they can dial, such as a DNS name. The port of `bind` is used unless you add a different one.  
The [Helm chart](#kubernetes-helm) does this for you, using each pod's DNS name on the headless Service, which stays the same when the pod restarts.

For forwarding to work:

- Make sure replicas can reach each other on that address over UDP. If you use Kubernetes NetworkPolicies or firewall rules, allow traffic between the runtime pods on the runtime's UDP port.
- If you set `runtimeId`, give each replica a unique value (for example with `FRANCIS_RUNTIME_ID`). A replica cannot register an ID already held by another live replica and logs errors until that lease expires. If unset, each replica generates a random ID on startup.

## Upgrading and feature levels

Changes that require support from every node in the cluster, such as a new certificate algorithm, are rolled out using _feature levels_:

- Every runtime and host reports the highest feature level it currently supports. Nodes from releases before feature levels were introduced count as level 0.
- The cluster tracks the lowest level among live members as its _feature floor_. The floor only increases.
- In clusters that have had a level 0 member (such as clusters upgraded from an earlier release), the floor advances only after all live members have reported the new level for at least 1 minute. New clusters advance immediately.
- Once the floor reaches level `N`, features for that level are enabled cluster-wide and nodes below level `N` can no longer join.

The floor advances automatically once all live members report a higher level.  
Any node that is offline during an upgrade must be upgraded before rejoining.

The [dashboard](/docs/dashboard) and [management API](/docs/management-api) report each member's level and the current floor, and runtimes export the floor as the `francis.runtime.feature.floor` [metric](/docs/observability).

| Level | Feature |
| --- | --- |
| 0 | Baseline for releases without feature levels (Ed25519 credentials). |
| 1 | Trusts ML-DSA-87 roots. Once the floor reaches 1, members begin presenting ML-DSA-87 certificates. |
| 2 | Presents ML-DSA-87 certificates. Once the floor reaches 2, Ed25519 credentials are retired. |

See [Post-quantum credentials](/docs/security#post-quantum-credentials) for remote worker pinning requirements and when to hold the cluster at level 0 with `forceLegacyCrypto` during an upgrade.

Downgrading after the floor has increased is not supported. Older runtimes and local hosts refuse to start when the floor exceeds the levels they support, and database writes from releases that predate feature levels are rejected once the floor is above 0.

## Management API

The runtime can serve an optional REST API for inspecting the cluster and for administrative actions, such as draining a host or cancelling a workflow instance. It's disabled by default and listens on a separate TCP port:

```yaml
management:
  enabled: true
  bind: "0.0.0.0:7401"
  readOnlyTokens:
    - "<a random string of at least 32 characters>"
  managementTokens:
    - "<another random string of at least 32 characters>"
```

The API listens on `127.0.0.1:7401` by default, so it only accepts connections from the same machine. To reach it from outside the runtime's container, set `bind` to an address on all interfaces, such as `0.0.0.0:7401`, and with Docker, publish the TCP port (`-p 7401:7401/tcp`).  
In that case, either configure `management.tls` or put a TLS-terminating proxy in front of the API, since the runtime logs a warning when it serves plain HTTP on a non-loopback address.

The same listener serves a web [dashboard](/docs/dashboard) at `/`, so you can browse the cluster and run the actions from a browser by signing in with one of the tokens. You can also run the dashboard on its own with `francis dashboard`, or use the [hosted dashboard](/docs/dashboard#hosted) at `https://my.gofrancis.dev`, and connect it to any number of runtimes that list its origin in `management.allowedOrigins`.

See [Management API](/docs/management-api) for authentication, scopes, the dashboard, and the list of endpoints.

## Database

The runtime stores all state and alarms in its configured provider, selected by the `provider.connectionString` scheme:

- **PostgreSQL** is recommended for production. Use a standard connection string, e.g. `connectionString: postgres://user:pass@host:5432/dbname`.
- **SQLite** works well when a single runtime owns the database. Set `connectionString` to a file path, e.g. `data.db`.  
  Do **not** place the SQLite file on a networked filesystem like NFS/SMB.
- **In-memory** is non-durable and intended for testing only. Set `connectionString: memory`.
- **Standalone with persistence** keeps the working set in memory while persisting every change to PostgreSQL or SQLite. Use `standalone:postgres://…`, `standalone:postgresql://…`, or prefix a SQLite path or DSN with `standalone:`. This provider supports only one runtime replica.

`standalone:memory` and `standalone:memory://` are aliases for `memory`.

To export the data store to a portable file (for backups or to migrate between backends) see [Backup and restore](/docs/backup-and-restore).
