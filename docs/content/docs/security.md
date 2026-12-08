---
title: "Security model"
weight: 29
---

Francis secures all host-to-host and host-to-runtime communication with **mutual TLS (mTLS)**. Hosts authenticate each other using certificates derived from a shared **cluster key**, so only hosts that belong to your cluster can place actors, forward invocations, or talk to the runtime.

This page explains how trust is established and the knobs you control.

## The cluster CA and runtime PSKs

A Francis cluster has a **certificate authority (CA)** that all members trust. The CA is **derived** from one or more **runtime pre-shared keys (PSKs)** — there is no separate CA file to distribute.

- Every member configured with the same runtime PSK derives the same CA, and therefore trusts the same issuer.
- Each PSK derives two roots: a post-quantum **ML-DSA-87** root and a legacy **Ed25519** root used before the cluster migrates. See [Post-quantum credentials](#post-quantum-credentials).
- The first PSK is the **primary**, used to sign new certificates. Additional PSKs are trusted too, which enables **rolling key rotation**: let everyone trust a new key, promote it to primary, then remove the old one. See [Key rotation](#key-rotation).

In the **local** topology, you set the PSKs with `local.WithRuntimePSKs(...)`. Every local host self-issues its own workload certificate from the derived CA, so hosts sharing the PSKs authenticate each other with mTLS.

In the **remote** topology, the runtime holds the PSKs (`runtimePSKs` in its config) and acts as the issuer: it mints short-lived workload certificates for hosts that bootstrap successfully.

> Treat runtime PSKs as **highly sensitive cluster secrets**. Anyone holding a current PSK can mint a trusted certificate and join the cluster. Inject them from your secret store / environment rather than committing them.

## Host bootstrap (remote topology)

Before the runtime issues a worker a certificate, the worker must prove it's allowed to join. This is the **bootstrap** step, and it supports two methods:

- **Pre-shared key (PSK)** — the worker proves knowledge of a shared `hostPSK` via a channel-bound challenge-response.
- **JWT** — the worker presents a JWT that the runtime validates against a JWKS (issuer, audience, expiry, optional `allowedSubjects`, and signing keys). This fits environments that already issue workload identities, like Kubernetes projected service-account tokens.

After a successful bootstrap, the runtime issues a **short-lived workload certificate**, and every subsequent connection — to the runtime and between peer hosts — uses mTLS with that certificate. Short lifetimes (default one hour) bound how long a compromised or revoked host stays trusted. See [Deploying the runtime](/docs/deploying-the-runtime#host-bootstrap) for configuration.

## Closing the first-connection trust gap

On a worker's **very first** connection to the runtime, it hasn't yet received a certificate and needs a way to verify it's talking to the real runtime. **Pin the cluster CA** to close this gap:

```sh
# Print the cluster CA roots derived from the runtime PSKs (ML-DSA-87 first)
runtime print-ca
```

Pass the PEM to the worker with `remote.WithPinnedCA(caPEM)`. The worker then verifies the runtime from the first connection.

The output includes both the ML-DSA-87 and Ed25519 roots, each after a comment line with its algorithm and SHA-256 fingerprint, which PEM parsers ignore. When upgrading an existing cluster, pin both until the cluster has switched to post-quantum credentials, then keep only the ML-DSA-87 roots (see [After the switch](#after-the-switch)). Any worker that does not pin an ML-DSA-87 root holds the cluster on Ed25519.

The alternative, `remote.WithUnsafeNoPinnedCA()`, trusts the runtime's certificate on first use. This is **unsafe**: a meddler-in-the-middle on that first connection could impersonate the runtime — and with JWT bootstrap, capture the bearer token. Use it only for local development. Exactly one of `WithPinnedCA` or `WithUnsafeNoPinnedCA` must be set.

## Post-quantum credentials

Francis authenticates cluster members with **ML-DSA-87** certificates ([FIPS 204](https://csrc.nist.gov/pubs/fips/204/final)), the post-quantum signature algorithm specified by CNSA 2.0.  
Clusters created on earlier releases used **Ed25519** and migrate to ML-DSA-87 automatically once all live members trust it, without restarts or host ID changes.

Key exchange uses hybrid post-quantum ECDHE+ML-KEM groups. At level 0, Go's default curve preferences already negotiate `X25519MLKEM768` between Francis nodes. At level 1, nodes require a hybrid group (`SecP384r1MLKEM1024` or `X25519MLKEM768`) and reject classical-only peers. At level 2, they offer and accept only `SecP384r1MLKEM1024`.

### Feature levels

The migration is coordinated through [feature levels](/docs/deploying-the-runtime#upgrading-and-feature-levels): each runtime and host reports its level, and the cluster records the minimum across live members as its **feature floor**, which only increases.

| Level | Credentials |
| --- | --- |
| 0 | Presents and trusts Ed25519 only. Used by earlier releases, nodes with `forceLegacyCrypto` enabled, and remote hosts that do not pin an ML-DSA-87 root. |
| 1 | Trusts ML-DSA-87 roots while still presenting Ed25519. Upgraded runtimes, local hosts, and remote hosts that pin an ML-DSA-87 root start here while the floor is 0. |
| 2 | Presents ML-DSA-87 certificates. |

The [dashboard](/docs/dashboard) and [management API](/docs/management-api) report each member's level and the current floor. Runtimes also export `francis.runtime.feature.floor` and `francis.runtime.host.sessions` (tagged by key exchange group, certificate algorithm, and protocol version).

### How the switch happens

When the floor reaches **1**, every member trusts ML-DSA-87 and begins presenting it:

- Runtimes and local hosts reissue their certificates with ML-DSA-87.
- Remote hosts request a renewed ML-DSA-87 certificate over their existing session and reconnect with it, preserving their host ID without re-bootstrapping.
- Newly bootstrapping remote hosts enroll with ML-DSA-87 directly.

Once all live members present ML-DSA-87, the floor reaches **2** and Ed25519 is retired: members drop the Ed25519 roots from their trust pools, close any remaining Ed25519 sessions, and reject Ed25519 certificates. Only level 2 members can join from that point on.

A new cluster has no legacy members and reaches level 2 immediately; clusters that have had a level 0 member wait 1 minute at each step before raising the floor.

### Upgrading a cluster

1. **Generate the new pin.** Run `print-ca` and distribute the ML-DSA-87 root certificate along with the existing Ed25519 root.
2. **Roll out the upgrade.** Upgrade runtimes, local and remote hosts, and healthcheck probes, and include the ML-DSA-87 root in every remote host's pinned CA. Runtimes, local hosts, and `francis healthcheck` derive both roots from the PSKs automatically.
3. **Verify the migration.** The floor stays at 0 until all previous-release nodes, remote hosts without the ML-DSA-87 pin, and nodes with `forceLegacyCrypto` are gone. Once all live members remain at level 1 or higher for 1 minute, the floor advances to 1, members switch certificates, and 1 minute later the floor reaches 2.
4. **Remove legacy configuration.** Remove the Ed25519 roots from remote hosts' pinned CA bundles and unset `forceLegacyCrypto` if used.

Because the floor advances 1 minute after all live tracked members are ready, enable `forceLegacyCrypto` during the rollout whenever older nodes are offline for longer than a minute or untracked, then unset it once all of them are upgraded:

- **Multiple runtime replicas with `management.enabled: false` (the default):** Earlier releases only recorded runtime membership when the management API was enabled. Set `forceLegacyCrypto: true` on runtimes ([configuration](/docs/deploying-the-runtime#configuration-reference)) while rolling out the new runtime image so the floor stays at 0 until all previous-release replicas are replaced, then unset `forceLegacyCrypto` and roll the runtimes again.
- **Full-cluster restarts or offline legacy workers:** Set `forceLegacyCrypto` on runtimes, local hosts (`local.WithForceLegacyCrypto(true)`), or remote hosts (`remote.WithForceLegacyCrypto(true)`) until every node is back online, upgraded, and pins the ML-DSA-87 root.

Once the floor has reached 1, `forceLegacyCrypto` cannot roll it back: runtimes with it set refuse to start and hosts with it set are rejected. This option will be deprecated in a future release.

### After the switch

Remote hosts drop Ed25519 roots from memory when the cluster reaches level 2, but reload their pinned CA bundle on restart. If the pinned bundle still includes an Ed25519 root, an attacker able to forge Ed25519 signatures could downgrade a restarting host to Ed25519 — and with JWT bootstrap, capture its bearer token. **Remove Ed25519 roots from `WithPinnedCA` once the cluster is at level 2.** Runtimes log a warning when a host registers with an Ed25519 pin at level 2.

### Bootstrap tokens

[JWT bootstrap](#host-bootstrap-remote-topology) continues to validate tokens using your issuer's JWKS keys (such as RS256, ES256, or EdDSA), which Francis does not control. The channel-binding proof that ties the token to the host's TLS session is signed with the host's ML-DSA-87 workload key. PSK bootstrap uses symmetric HMAC-SHA256 over 32-byte keys.

## Key rotation

Because the CA is derived from the runtime PSKs, you rotate trust by rotating PSKs. Ensure all members trust the new key before promoting it to primary:

1. **Add the new key.** Append the new PSK to the end of `runtimePSKs` on all runtimes and local hosts, keeping the current primary first. Members now trust certificates signed by either key while continuing to sign with the old primary.
2. **Update remote pins.** Connected remote hosts receive the new roots automatically on reconnect or certificate renewal. Also add the new roots from `print-ca` to remote hosts' `WithPinnedCA` configuration so restarting or newly bootstrapping hosts trust them.
3. **Promote the new key.** Move the new PSK to the first position in `runtimePSKs` on all runtimes and local hosts so new certificates are signed with it.
4. **Remove the old key.** Once all workload certificates have rotated (within `workloadCertTTL`), remove the old PSK and drop its roots from remote hosts' pinned CA bundles.

Promoting the new PSK to first position before remote hosts trust its root will cause reconnecting hosts to reject the runtime's certificate.

## What's protected

- **Host-to-runtime** traffic (bootstrap, placement, state, alarms) is mTLS once the host has a certificate.
- **Host-to-host** peer invocations — when a call is forwarded to the host that owns an actor — are mTLS using the cluster CA.
- Hosts reject requests that don't present a valid certificate chain to the cluster CA, so outsiders can't place actors or read/write state.

## Operational guidance

- **Keep PSKs secret and injected at deploy time** — mount the runtime's config file from a secret manager or orchestrator secret, not source control.
- **Always pin the CA in production** (`WithPinnedCA`), especially with JWT bootstrap, and pin the ML-DSA-87 root so the cluster can switch to post-quantum credentials.
- **Prefer JWT bootstrap** where your platform already issues workload identities; it avoids distributing a long-lived shared host secret.
- **Bind to addresses deliberately** — the peer address you advertise (`WithAddress`) must be reachable by other hosts for invocation forwarding to work.
