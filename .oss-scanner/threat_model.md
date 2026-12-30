# Threat model: Francis

## What this project does and where untrusted input enters

Francis (`github.com/italypaleale/francis`) is a distributed virtual actor framework and durable workflow engine for Go, paired with a standalone control-plane runtime binary (`cmd/runtime`, built as `francis`), an optional management REST API (`internal/management`), and a Svelte 5 management dashboard (`dashboard/`, served by `internal/dashboardserver`). Applications run in one of two topologies (`docs/content/docs/topologies.md`):

- **Local topology (`host/local`)**: each application process embeds a storage provider (`components/postgres`, `components/sqlite`, or `components/standalone`) and communicates directly with peer hosts over WebTransport/HTTP/3 (QUIC over UDP).
- **Remote topology (`cmd/runtime` + `host/remote`)**: stateless worker hosts connect over WebTransport/HTTP/3 to one or more `francis` runtime replicas that own the storage provider, manage actor placements, state, and alarm leases, and mint short-lived workload certificates.

Core security invariants (`docs/content/docs/security.md`, `docs/content/docs/management-api.md`):

- **Cluster CA**: every cluster derives its CA roots deterministically from `runtimePSKs` (index 0 is the primary signing key; additional keys allow rolling rotation). Each PSK derives a post-quantum **ML-DSA-87** root and, until the [migration to post-quantum cryptography](#migration-to-post-quantum-cryptography) is over, a legacy **Ed25519** root (`internal/cryptopolicy`, `internal/tls/ca`, `internal/tls/certholder`, `internal/hosttls`, `internal/legacycrypto`).
- **Host bootstrap (`internal/bootstrapauth`, `internal/channelbind`)**: in the remote topology, joining workers prove authorization before receiving a short-lived workload mTLS certificate (`workloadCertTTL`, default `1h`) via either `psk` (channel-bound HMAC-SHA256 challenge-response using `hostPSK`) or `jwt` (OIDC/JWKS token validation of `issuer`, `audience`, expiry, and optional `allowedSubjects`, bound to the TLS session by a signature under the host's workload key). Workers verify the runtime from the first connection using `remote.WithPinnedCA`.
- **mTLS everywhere after bootstrap**: all host-to-runtime, runtime-to-runtime peer forwarding (`internal/peer`), and host-to-host invocation traffic requires a valid mTLS certificate chain to the cluster CA, carrying MessagePack-encoded protocol frames (`protocol/`, `internal/wireconv`) over multiplexed WebTransport streams (`internal/wt`).
- **Optional management REST API (`internal/management`)**: disabled by default (`management.enabled: false`); when enabled, binds to `127.0.0.1:7401` by default and authenticates requests via `Authorization: Bearer <token>` (`readOnlyTokens` and `managementTokens`, each at least 32 characters) with per-route scope checks and `management.allowedOrigins` CORS enforcement. In the local topology, any host can serve the same API with `local.WithManagementAPI`.

Treat all of the following as attacker-controlled entry points:

1. **Unauthenticated UDP/QUIC network peers reaching WebTransport/HTTP/3 listeners**:
   - Runtime listener (config default `:8443` in `cmd/runtime/config.go`; container image exposes `7400/udp`) and peer host listeners (`host/local`, `host/remote`, `internal/peer`).
   - Pre-authentication QUIC/TLS handshakes (`unauthHandshakeLimiter` in `internal/runtime`), bootstrap registration streams (`psk` challenge-responses, `jwt` bearer tokens, channel-binding proofs), certificate verification, and protocol version negotiation.
2. **Compromised or rogue cluster host / peer over WebTransport**:
   - Malformed, oversized, or out-of-sequence MessagePack requests and responses in `protocol/` (`envelope.go`, `host_runtime.go`, `runtime_host.go`, `host_host.go`, `management.go`, `transport.go`) and `internal/wireconv`.
   - Identity spoofing across streams or sessions (`HostID`, `SessionID`, superseded session rejection, runtime replica ID / membership lease collisions), removing placements that belong to another host, and using a host certificate where a runtime certificate is required (`internal/tls/ca`, `internal/runtime`).
3. **HTTP clients and browsers reaching the management REST API and dashboard (`internal/management`, `internal/dashboardserver`, `dashboard/`)**:
   - Public routes when management is enabled: `GET /healthz`, `GET /api/v1/openapi.yaml`, and the dashboard's files and routes (`/`), including `/latest.json`.
   - Authenticated `/api/v1/*` routes: bearer token verification, separation between `readOnlyTokens` (every read scope, including `actors:state:read` and `workflows:data:read`) and `managementTokens` (those plus `actors:manage`, `hosts:manage`, and `workflows:manage`), audit logging, path-segment decoding (percent-encoded actor IDs and `|` in child workflow instance IDs), and cross-replica forwarding of management requests over `internal/peer`.
   - Browser security in `dashboard/` and `internal/dashboardserver`: CORS enforcement against `management.allowedOrigins`, meta-tag rewriting in `dashboard/index.html`, MessagePack state decoding in `dashboard/src/lib/msgpack.ts`, and DOM/HTML rendering of actor IDs, workflow inputs/outputs/errors, and host metadata.
4. **Outbound fetches, backups, and storage boundaries**:
   - JWKS HTTP fetches in `internal/bootstrapauth` and release update checks in `internal/updatecheck`.
   - Backup and restore streams (`cmd/runtime/backup.go`, `internal/backup`) and SQL query / parameter handling in `components/postgres`, `components/sqlite`, and `components/standalone`.

Trusted: operator configuration (`config.yaml`, `runtimePSKs`, `hostPSK`, `managementTokens`, `readOnlyTokens`, TLS keys), the configured PostgreSQL or SQLite database, the OIDC/JWKS identity provider configured for JWT bootstrap, and application-authored Go actor implementations registered via `RegisterActor`.

## Migration to post-quantum cryptography

Clusters created on earlier releases used Ed25519 credentials, and switch to ML-DSA-87 automatically as their members are upgraded. New clusters use only post-quantum credentials from the start. The support for Ed25519 is temporary: a future release will remove all non-post-quantum cryptography, and with it the support for feature levels below 2.

The switch is coordinated with feature levels (`featurelevels`, `internal/featurelevel`), which are not a security feature. They are a general mechanism to roll out any change that needs support from every member of the cluster, and future levels can be about something unrelated to cryptography, such as new stored procedures. Each member reports the highest level it supports, and the cluster records the lowest one among its live members as the feature floor, which only increases.

The levels defined so far are all for this migration, and `internal/cryptopolicy` decides what each floor allows:

- **Floor 0**: members present Ed25519 certificates. Members that are not ready hold the cluster here, such as those with `forceLegacyCrypto` set and remote hosts that do not pin an ML-DSA-87 root.
- **Floor 1**: members switch to ML-DSA-87 certificates, still accept Ed25519 ones, and require a hybrid post-quantum key exchange (`SecP384r1MLKEM1024` or `X25519MLKEM768`).
- **Floor 2**: members accept only ML-DSA-87 certificates and the `SecP384r1MLKEM1024` key exchange. They stop trusting the Ed25519 roots and close the sessions that use them.

Accepting Ed25519 while the floor is below 2 is expected, and so is a member at a lower level holding the floor back. A flaw in how feature levels are reported, stored, or raised is a vulnerability only if it has a security impact, such as making a cluster that reached floor 2 accept Ed25519 again. Otherwise, it is a regular bug.

## Components that matter most / least

Most important, in priority order:

1. **Cluster cryptography, mTLS, and bootstrap**: `internal/cryptopolicy`, `internal/tls/ca`, `internal/tls/certholder`, `internal/hosttls`, `internal/legacycrypto`, `internal/bootstrapauth`, `internal/channelbind`.
2. **Runtime server, host transports, peer forwarding, and wire protocol**: `internal/runtime`, `host/local`, `host/remote`, `internal/peer`, `internal/wt`, `protocol`, `internal/wireconv`.
3. **Management REST API, dashboard server, and SPA client**: `internal/management`, `internal/dashboardserver`, `dashboard/src/`.
4. **Storage providers, cluster coordination, actor core, and durable workflow engine**: `components/` (`postgres`, `sqlite`, `standalone`), `internal/featurelevel`, `featurelevels`, `internal/actorcore`, `builtin/workflow`, `internal/builtinkey`, `internal/builtinactor`, `internal/locker`.
5. **CLI subcommands, backup/restore, and exclusive access to the cluster**: `cmd/runtime` (`backup`, `restore`, `dashboard`, `healthcheck`, `print-ca`, `version`), `internal/backup`, and `clusteradmin`.

Lower priority, still in scope: `builtin/cronjob`, `builtin/ratelimit`, `builtin/signal`, `builtin/taskpool`, `actor`, `internal/netutils`, `internal/updatecheck`, `internal/utils`.

Out of scope:

- `examples/` and `docs/`
- `internal/mocks/` (generated test mocks)
- `internal/demo/` and `cmd/runtime/demo_demo.go` (compiled only under `-tags demo` for local UI demos)
- `tests/e2e/` (Kubernetes/Kind/Helm E2E test harness), `dashboard/e2e/`, and `*_test.go` / `*.test.ts` files
- First-connection MITM scenarios where the caller explicitly configures `remote.WithUnsafeNoPinnedCA()`

## How to exercise it

The scanner image has the full checkout at `/src`, the prebuilt runtime `/src/.bin/francis` on `PATH`, the built dashboard in `/src/dashboard/dist`, PostgreSQL, and every tool and dependency that the commands below need offline.

`GOWORK=off` is set in the image. Keep it set: `go.work` also includes the docs site and `tests/e2e`, whose dependencies are not in the image.

- **Go unit tests** (`-tags unit` is required):
  ```sh
  make test
  CGO_ENABLED=1 go test -race -tags unit ./internal/runtime/... ./internal/bootstrapauth/... ./internal/management/... ./protocol/...
  ```
- **In-process multi-host integration tests**, which run real `host/local`, `host/remote`, and `internal/runtime` clusters over loopback WebTransport (the full suite takes about 8 minutes, so run a subset while investigating):
  ```sh
  make test-integration
  go test -tags integration -count=1 -run 'TestIntegration/crosshost/remote/' ./tests/integration/...
  ```
- **PostgreSQL**: tests that need a server are skipped unless these variables are set, so start the one in the image first:
  ```sh
  service postgresql start
  export TEST_POSTGRES_CONNSTRING="postgres://actors:actors@localhost:5432/actors"
  export TEST_STANDALONE_POSTGRES_CONNSTRING="$TEST_POSTGRES_CONNSTRING"
  ```
- **Dashboard static checks and unit tests**:
  ```sh
  make dashboard-check
  ```
- **Rebuilding the runtime binary**, which embeds the dashboard, so build that first if you changed it:
  ```sh
  make dashboard
  CGO_ENABLED=0 go build -o /src/.bin/francis ./cmd/runtime
  ```

## How you rate severity

Evaluate every finding against the documented security model in `docs/content/docs/security.md` and `docs/content/docs/management-api.md`.

- **Critical**:
  - Remote code execution, SQL injection, or memory-safety/type-confusion bugs (including exploitable data races under `-race`) reachable from network or management inputs.
  - Bypass of cluster mTLS, CA derivation, or remote host bootstrap (`psk` challenge-response or `jwt` validation and TLS channel binding), allowing an unauthenticated attacker to obtain a workload certificate, join the cluster, invoke actors, or read/modify actor state.
  - Downgrade to Ed25519 credentials, or to a key exchange that is not post-quantum, after a cluster completed the post-quantum migration. This includes remote hosts that pin only ML-DSA-87 roots with `remote.WithPinnedCA`.
  - Authentication bypass on the management REST API allowing unauthenticated access to protected `/api/v1/*` endpoints when `management.enabled: true`.
- **High**:
  - Authorization or scope bypass on the management REST API (for example a `readOnlyTokens` token performing an action that requires a `:manage` scope), CORS allowlist bypass on `management.allowedOrigins`, or XSS in `dashboard/` from actor/workflow/host data that exposes management bearer tokens in the browser.
  - Host, session, or runtime impersonation by an authenticated worker: obtaining a certificate for another host ID or for a runtime, using a host certificate to reach the runtime-to-runtime endpoint, or acting on another host's session or registration.
  - Unauthenticated panic/crash of the runtime or peer listener, or pre-auth resource/connection exhaustion that bypasses `unauthHandshakeLimiter` and takes down a node with small requests.
- **Medium**:
  - Panics, deadlocks, or resource exhaustion triggerable only by an already-authenticated cluster host, a valid management token holder, or under non-default configuration.
  - Timing side-channels on secret comparisons (`hostPSK`, `managementTokens`, `readOnlyTokens`), audit-log bypass on sensitive management reads/actions, or malformed backup archive attacks (`francis restore`).
- **Low**:
  - Minor information disclosure beyond what `GET /healthz` and `GET /api/v1/openapi.yaml` intentionally expose, log injection, or defense-in-depth weaknesses without a demonstrable exploit.

When a finding sits between two severity levels, pick the lower one and explain what would elevate it.

## Anything to leave alone

- **`remote.WithUnsafeNoPinnedCA()`**: trusting the runtime certificate on first connection when `WithUnsafeNoPinnedCA()` is used is explicitly documented as unsafe and meant solely for local development (`docs/content/docs/security.md`).
- **Hosts that still pin an Ed25519 root after the post-quantum migration**: `docs/content/docs/security.md` ("After the switch") documents that operators must remove Ed25519 roots from `WithPinnedCA` once the migration is complete, and the runtime logs a warning if a host still pins one.
- **Plain-HTTP management API when `management.tls` is not configured**: the management API is off by default, binds to `127.0.0.1:7401` by default, and logs a warning at startup if bound to a non-loopback address without TLS (`docs/content/docs/management-api.md`).
- **What an authenticated host can do**: every host with a valid workload certificate is a trusted member of the cluster. It can invoke any actor, and read and write the state, alarms, and jobs of any actor, including built-in ones and those placed on other hosts: Francis has no authorization per host or per actor type. In the local topology, hosts also hold `runtimePSKs` and access the database directly, and they serve each other's management requests (`docs/content/docs/topologies.md`, `docs/content/docs/management-api.md`).
- **Read-only tokens reading actor state and workflow inputs/outputs**: `readOnlyTokens` receive every scope except those ending in `:manage`, so they can read all data by design (`docs/content/docs/management-api.md`).
- **Possession of `runtimePSKs`**: `runtimePSKs` derive the cluster CA by design; anyone holding a current runtime PSK is trusted as a cluster issuer (`docs/content/docs/security.md`).
- **Application actor bugs and demo mode**: panics or unsafe deserialization inside user-supplied `actor.Actor` implementations, `examples/`, or `-tags demo` (`internal/demo`) are out of scope unless caused by a flaw in Francis itself.
