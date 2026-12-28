# Threat model: Francis

## What this project does and where untrusted input enters

Francis (`github.com/italypaleale/francis`) is a distributed virtual actor framework and durable workflow engine for Go, paired with a standalone control-plane runtime binary (`cmd/runtime`, built as `francis`), an optional management REST API (`internal/management`), and a Svelte 5 management dashboard (`dashboard/`, served by `internal/dashboardserver`). Applications run in one of two topologies (`docs/content/docs/topologies.md`):
- **Local topology (`host/local`)**: each application process embeds a storage provider (`components/postgres`, `components/sqlite`, or `components/standalone`) and communicates directly with peer hosts over WebTransport/HTTP/3 (QUIC over UDP).
- **Remote topology (`cmd/runtime` + `host/remote`)**: stateless worker hosts connect over WebTransport/HTTP/3 to one or more `francis` runtime replicas that own the storage provider, manage actor placements, state, and alarm leases, and mint short-lived workload certificates.

Core security invariants (`docs/content/docs/security.md`, `docs/content/docs/management-api.md`):
- **Cluster CA and post-quantum credentials**: every cluster derives its CA roots deterministically from `runtimePSKs` (index 0 is the primary signing key; additional keys allow rolling rotation). Each PSK derives both a post-quantum **ML-DSA-87** root and a legacy **Ed25519** root (`internal/cryptopolicy`, `internal/tls/ca`, `internal/tls/certholder`, `internal/hosttls`, `internal/legacycrypto`).
- **Monotonic feature-level floor (`featurelevels/`, `internal/featurelevel`)**: live cluster members coordinate migration from Level 0 (`Ed25519`), to Level 1 (trusts `ML-DSA-87` and requires hybrid PQ key exchange `SecP384r1MLKEM1024` or `X25519MLKEM768`), to Level 2 (presents and accepts only `ML-DSA-87` certificates and `SecP384r1MLKEM1024` key exchange, dropping `Ed25519` roots and closing `Ed25519` sessions). The cluster floor only increases.
- **Host bootstrap (`internal/bootstrapauth`, `internal/channelbind`)**: in the remote topology, joining workers prove authorization before receiving a short-lived workload mTLS certificate (`workloadCertTTL`, default `1h`) via either `psk` (channel-bound HMAC-SHA256 challenge-response using `hostPSK`) or `jwt` (OIDC/JWKS token validation of `issuer`, `audience`, expiry, and optional `allowedSubjects`, bound to the TLS session by a signature under the host's workload key). Workers verify the runtime from the first connection using `remote.WithPinnedCA`.
- **mTLS everywhere after bootstrap**: all host-to-runtime, runtime-to-runtime peer forwarding (`internal/peer`), and host-to-host invocation traffic requires a valid mTLS certificate chain to the cluster CA, carrying MessagePack-encoded protocol frames (`protocol/`, `internal/wireconv`) over multiplexed WebTransport streams (`internal/wt`).
- **Optional management REST API (`internal/management`)**: disabled by default (`management.enabled: false`); when enabled, binds to `127.0.0.1:7401` by default and authenticates requests via `Authorization: Bearer <token>` (`readOnlyTokens` and `managementTokens`, each at least 32 characters) with per-route scope checks and `management.allowedOrigins` CORS enforcement.

Treat all of the following as attacker-controlled entry points:

1. **Unauthenticated UDP/QUIC network peers reaching WebTransport/HTTP/3 listeners**:
   - Runtime listener (config default `:8443` in `cmd/runtime/config.go`; container image exposes `7400/udp`) and peer host listeners (`host/local`, `host/remote`, `internal/peer`).
   - Pre-authentication QUIC/TLS handshakes (`unauthHandshakeLimiter` in `internal/runtime`), bootstrap registration streams (`psk` challenge-responses, `jwt` bearer tokens, channel-binding proofs), X.509/ML-DSA-87/Ed25519 certificate verification, and feature-level negotiation.
2. **Compromised or rogue cluster host / peer over WebTransport**:
   - Malformed, oversized, or out-of-sequence MessagePack requests and responses in `protocol/` (`envelope.go`, `host_runtime.go`, `runtime_host.go`, `host_host.go`, `management.go`, `transport.go`) and `internal/wireconv`.
   - Identity spoofing across streams or sessions (`HostID`, `SessionID`, superseded session rejection, runtime replica ID / membership lease collisions), unauthorized placement claims, alarm lease hijacking, or built-in actor key manipulation (`internal/builtinkey`, `internal/builtinactor`, `builtin/*`).
3. **HTTP clients and browsers reaching the management REST API and dashboard (`internal/management`, `internal/dashboardserver`, `dashboard/`, `clusteradmin`)**:
   - Public routes when management is enabled: `GET /healthz`, `GET /api/v1/openapi.yaml`, and static SPA routes (`/`).
   - Authenticated `/api/v1/*` routes: bearer token verification, separation between `readOnlyTokens` (read scopes only) and `managementTokens` (`actors:manage`, `hosts:manage`, `workflows:manage`), redaction of workflow inputs/outputs and workflow-owned actor states unless `workflows:data:read` (and `actors:state:read` for actor state) is granted, path-segment decoding (percent-encoded actor IDs and `|` in child workflow instance IDs), and cross-replica forwarding of management requests over `internal/peer`.
   - Browser security in `dashboard/` and `internal/dashboardserver`: CORS enforcement against `management.allowedOrigins`, meta-tag rewriting in `dashboard/index.html`, MessagePack state decoding in `dashboard/src/lib/msgpack.ts`, and DOM/HTML rendering of actor IDs, workflow inputs/outputs/errors, and host metadata.
4. **Outbound fetches, backups, and storage boundaries**:
   - JWKS HTTP fetches in `internal/bootstrapauth` and release update checks in `internal/updatecheck`.
   - Backup and restore streams (`cmd/runtime/backup.go`, `internal/backup`) and SQL query / parameter handling in `components/postgres`, `components/sqlite`, and `components/standalone`.

Trusted: operator configuration (`config.yaml`, `runtimePSKs`, `hostPSK`, `managementTokens`, `readOnlyTokens`, TLS keys), the configured PostgreSQL or SQLite database, the OIDC/JWKS identity provider configured for JWT bootstrap, and application-authored Go actor implementations registered via `RegisterActor`.

## Components that matter most / least

Most important, in priority order:

1. **Cluster cryptography, mTLS, bootstrap, and feature-floor state machine**: `internal/cryptopolicy`, `internal/tls/ca`, `internal/tls/certholder`, `internal/hosttls`, `internal/legacycrypto`, `internal/featurelevel`, `featurelevels`, `internal/bootstrapauth`, `internal/channelbind`.
2. **Runtime server, host transports, peer forwarding, and wire protocol**: `internal/runtime`, `host/local`, `host/remote`, `internal/peer`, `internal/wt`, `protocol`, `internal/wireconv`.
3. **Management REST API, dashboard server, and SPA client**: `internal/management`, `internal/dashboardserver`, `dashboard/src/`, `clusteradmin`.
4. **Storage providers, actor core, and durable workflow engine**: `components/` (`postgres`, `sqlite`, `standalone`), `internal/actorcore`, `builtin/workflow`, `internal/builtinkey`, `internal/builtinactor`, `internal/locker`.
5. **CLI subcommands and backup/restore**: `cmd/runtime` (`backup`, `restore`, `dashboard`, `healthcheck`, `print-ca`, `version`) and `internal/backup`.

Lower priority, still in scope: `builtin/cronjob`, `builtin/ratelimit`, `builtin/signal`, `builtin/taskpool`, `actor`, `internal/netutils`, `internal/updatecheck`, `internal/utils`.

Out of scope:
- `examples/` and `docs/`
- `internal/mocks/` (generated test mocks)
- `internal/demo/` and `cmd/runtime/demo_demo.go` (compiled only under `-tags demo` for local UI demos)
- `tests/e2e/` (Kubernetes/Kind/Helm E2E test harness), `dashboard/e2e/`, and `*_test.go` / `*.test.ts` files
- First-connection MITM scenarios where the caller explicitly configures `remote.WithUnsafeNoPinnedCA()`

## How to exercise it

The scanner image places the full checkout at `/src` with Go `1.27.5`, Node `24.24`, pinned `pnpm`, `golangci-lint`, prebuilt `/src/.bin/francis` on `PATH` (subcommands: `backup`, `restore`, `dashboard`, `healthcheck`, `print-ca`, `version`), the built dashboard in `/src/dashboard/dist`, warmed Go module and test caches, and offline Go environment variables (`GOWORK=off`, `GOPROXY=off`, `GOSUMDB=off`, `GOTOOLCHAIN=local`). Keep `/src/.oss-scanner/` out of any proposed patch.

**Important build note (`GOWORK=off`)**: `go.work` at the repository root includes `./docs` (Hugo site module, also excluded by the root `.dockerignore`) and `./tests/e2e` (Kubernetes Kind harness). Always keep `GOWORK=off` set (it is already exported in the container environment) when running `go build`, `go test`, or `golangci-lint` inside the image.

- **Go unit tests** (`-tags unit` is required):
  ```sh
  GOWORK=off go test -tags unit ./...
  GOWORK=off CGO_ENABLED=1 go test -race -tags unit ./internal/runtime/... ./internal/bootstrapauth/... ./internal/management/... ./protocol/...
  ```
- **In-process multi-host integration tests** (spins up real `host/local`, `host/remote`, and `internal/runtime` clusters over loopback WebTransport/QUIC against in-memory and SQLite providers offline; PostgreSQL variants automatically skip when `TEST_POSTGRES_CONNSTRING` is unset):
  ```sh
  GOWORK=off go test -tags integration -count=1 -timeout 15m ./tests/integration/...
  GOWORK=off go test -tags integration -count=1 -run 'TestIntegration/crosshost/remote/' ./tests/integration/...
  ```
- **Dashboard static checks and unit tests**:
  ```sh
  cd /src/dashboard && pnpm run check:ci && pnpm run svelte-check && pnpm run test
  ```
- **Go linter**:
  ```sh
  GOWORK=off make lint
  ```
- **Rebuilding the runtime binary**:
  If you modify `dashboard/src/`, run `cd /src/dashboard && pnpm run build` first (preserving `dashboard/dist/.gitkeep`), then rebuild with `GOWORK=off CGO_ENABLED=0 go build -o /src/.bin/francis ./cmd/runtime`.

## How you rate severity

Evaluate every finding against the documented security model in `docs/content/docs/security.md` and `docs/content/docs/management-api.md`.

- **Critical**:
  - Remote code execution, SQL injection, or memory-safety/type-confusion bugs (including exploitable data races under `-race`) reachable from network or management inputs.
  - Bypass of cluster mTLS, CA derivation, or remote host bootstrap (`psk` challenge-response or `jwt` validation and TLS channel binding), allowing an unauthenticated attacker to obtain a workload certificate, join the cluster, invoke actors, or read/modify actor state.
  - Downgrade of a cluster or properly pinned host (`remote.WithPinnedCA` without legacy Ed25519 pins at Level 2) from feature level 2 (`ML-DSA-87` + `SecP384r1MLKEM1024`) to `Ed25519` or classical-only key exchange.
  - Authentication bypass on the management REST API allowing unauthenticated access to protected `/api/v1/*` endpoints when `management.enabled: true`.
- **High**:
  - Authorization or scope bypass on the management REST API (for example a `readOnlyTokens` token performing `:manage` mutations, or reading actor state or unredacted workflow inputs/outputs without `actors:state:read` / `workflows:data:read`), CORS allowlist bypass on `management.allowedOrigins`, or XSS in `dashboard/` from actor/workflow/host data that exposes management bearer tokens in the browser.
  - Host or session impersonation (`HostID` / `SessionID` / replica membership spoofing) or cross-actor state/placement boundary violation by a worker outside its authorized identity.
  - Unauthenticated panic/crash of the runtime or peer listener, or pre-auth resource/connection exhaustion that bypasses `unauthHandshakeLimiter` and takes down a node with small requests.
- **Medium**:
  - Panics, deadlocks, or resource exhaustion triggerable only by an already-authenticated cluster host, a valid management token holder, or under non-default configuration.
  - Timing side-channels on secret comparisons (`hostPSK`, `managementTokens`, `readOnlyTokens`), audit-log bypass on sensitive management reads/actions, or malformed backup archive attacks (`francis restore`).
- **Low**:
  - Minor information disclosure beyond what `GET /healthz` and `GET /api/v1/openapi.yaml` intentionally expose, log injection, or defense-in-depth weaknesses without a demonstrable exploit.

When a finding sits between two severity levels, pick the lower one and explain what would elevate it.

## Anything to leave alone

- **`remote.WithUnsafeNoPinnedCA()`**: trusting the runtime certificate on first connection when `WithUnsafeNoPinnedCA()` is used is explicitly documented as unsafe and meant solely for local development (`docs/content/docs/security.md`).
- **Retaining Ed25519 roots in `WithPinnedCA` on restart after reaching feature level 2**: `docs/content/docs/security.md` ("After the switch") documents that operators must remove Ed25519 roots from `WithPinnedCA` once the cluster reaches Level 2, and the runtime logs a warning if a host still pins one.
- **Plain-HTTP management API when `management.tls` is not configured**: the management API is off by default, binds to `127.0.0.1:7401` by default, and logs a warning at startup if bound to a non-loopback address without TLS (`docs/content/docs/management-api.md`).
- **Possession of `runtimePSKs`**: `runtimePSKs` derive the cluster CA by design; anyone holding a current runtime PSK is trusted as a cluster issuer (`docs/content/docs/security.md`).
- **Application actor bugs and demo mode**: panics or unsafe deserialization inside user-supplied `actor.Actor` implementations, `examples/`, or `-tags demo` (`internal/demo`) are out of scope unless caused by a flaw in Francis itself.
