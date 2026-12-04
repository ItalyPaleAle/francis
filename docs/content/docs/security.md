---
title: "Security model"
weight: 29
---

Francis secures all host-to-host and host-to-runtime communication with **mutual TLS (mTLS)**. Hosts authenticate each other using certificates derived from a shared **cluster key**, so only hosts that belong to your cluster can place actors, forward invocations, or talk to the runtime.

This page explains how trust is established and the knobs you control.

## The cluster CA and runtime PSKs

A Francis cluster has a **certificate authority (CA)** that all members trust. The CA is **derived** from one or more **runtime pre-shared keys (PSKs)** — there is no separate CA file to distribute.

- Every member configured with the same runtime PSK derives the same CA, and therefore trusts the same issuer.
- Each PSK derives two roots: a post-quantum **ML-DSA-87** root, which the cluster uses once it has switched, and the original **Ed25519** root, which it uses until then. See [Post-quantum credentials](#post-quantum-credentials).
- The first PSK is the **primary**, used to sign new certificates. Additional PSKs are trusted too, which enables **rolling key rotation**: let everyone trust a new key, then make it the primary, then retire the old one. See [Key rotation](#key-rotation).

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
# Print the cluster roots derived from the runtime PSKs, ML-DSA-87 first, each labeled with its algorithm
runtime print-ca
```

Pass the PEM to the worker with `remote.WithPinnedCA(caPEM)`. The worker then verifies the runtime from the first byte. The output includes both the ML-DSA-87 and the Ed25519 roots, and the comment lines that label them are ignored when the PEM is parsed. Pin both until your cluster has switched to post-quantum credentials, then pin only the ML-DSA-87 roots, as explained [below](#after-the-switch). A worker that doesn't pin an ML-DSA-87 root keeps the whole cluster on Ed25519.

The alternative, `remote.WithUnsafeNoPinnedCA()`, trusts the runtime's certificate on first use. This is **unsafe**: a meddler-in-the-middle on that first connection could impersonate the runtime — and with JWT bootstrap, capture the bearer token. Use it only for local development. Exactly one of `WithPinnedCA` or `WithUnsafeNoPinnedCA` must be set.

## Post-quantum credentials

Francis authenticates cluster members with **ML-DSA-87** certificates ([FIPS 204](https://csrc.nist.gov/pubs/fips/204/final)), the post-quantum signature parameter set that CNSA 2.0 specifies. Clusters that started on an earlier release used **Ed25519**, and they switch to ML-DSA-87 on their own once every live member can verify it, without restarts and without new host IDs.

Key exchange uses a standardized hybrid of a classical and a post-quantum algorithm, which stays secure as long as either one holds. Before the switch, Go's defaults already negotiate `X25519MLKEM768` between Francis members. From the start of the switch, members require a hybrid group (`SecP384r1MLKEM1024` or `X25519MLKEM768`) and refuse classical-only peers, and after the switch they offer and accept only `SecP384r1MLKEM1024`.

Francis doesn't resume TLS sessions on any internal connection, so every connection authenticates with the credentials the cluster currently allows.

### Feature levels

The switch uses the cluster's [feature levels](/docs/deploying-the-runtime#upgrading): every runtime and host reports a level, and the cluster records the lowest level among its live members as its **feature floor**, which never decreases. Levels 2 and 3 belong to the switch:

| Level | Credentials |
| --- | --- |
| 1 | Presents and trusts Ed25519 only. Releases before this one, members with `forceLegacyCrypto` set, and remote hosts that don't pin an ML-DSA-87 root are at this level. |
| 2 | Trusts the ML-DSA-87 roots and still presents Ed25519. Upgraded runtimes and local hosts, which derive the roots from their PSKs, and remote hosts that pin an ML-DSA-87 root start here. |
| 3 | Presents ML-DSA-87 on every credential. |

The [dashboard](/docs/dashboard) shows each host's and runtime's level and the floor, which the [management API](/docs/management-api) also returns. Runtimes export the floor as the `francis.runtime.feature.floor` metric, and count host sessions by key exchange group, certificate algorithm, and protocol version in `francis.runtime.host.sessions`.

### How the switch happens

When the floor reaches **2**, every member can verify ML-DSA-87, so members start presenting it:

- Runtimes and local hosts switch their own certificates to ML-DSA-87.
- Remote hosts renew their certificate with an ML-DSA-87 key over their existing session, then reconnect with it. They keep their host ID and need no new bootstrap token.
- A remote host that bootstraps from now on enrolls with ML-DSA-87 directly.

When every member presents ML-DSA-87, the floor reaches **3**, and Ed25519 is retired: members stop trusting the Ed25519 roots, close connections still authenticated with Ed25519, and reject Ed25519 credentials from then on. Only members at level 3 can join.

A new cluster has no members at a lower level, so it reaches level 3 as soon as its first runtime or local host starts.

### Upgrading a cluster

1. **Distribute the new pin.** Run `print-ca` and verify the fingerprint of the ML-DSA-87 root through a trusted channel.
2. **Upgrade every member in one rollout.** Upgrade the runtimes, local and remote hosts, and probes, and add the ML-DSA-87 root to the pinned CA of every remote host in the same change. Runtimes, local hosts, and healthchecks derive the roots themselves. The upgraded release interoperates with the previous one while the floor is 1.
3. **Watch the switch.** Members at level 1 hold the floor: hosts and runtimes that still run the previous release, remote hosts missing the ML-DSA-87 pin, and members with `forceLegacyCrypto` set. Once none is left, the floor rises to 2, members convert, and the floor reaches 3.
4. **Harden.** Remove the Ed25519 roots from the pinned CA of your remote hosts, and unset `forceLegacyCrypto` wherever you set it.

The floor rises as soon as every live member is ready, so a member that's offline during the switch can't join afterwards unless it's upgraded and pins the ML-DSA-87 root. If the whole cluster restarts at once, or an old remote host is temporarily offline and must rejoin, set `forceLegacyCrypto` on the runtimes (in their [configuration](/docs/deploying-the-runtime#configuration-reference)) or local hosts (`local.WithForceLegacyCrypto(true)`) for the duration of the upgrade. A member with `forceLegacyCrypto` set reports level 1, which holds the floor at 1 while it runs, and with it every later feature level too. It can't reverse a switch that already happened: once the floor is 2 or higher, a host with the option set is rejected, and a runtime with it set refuses to start. Remote hosts have the same option, `remote.WithForceLegacyCrypto(true)`. `forceLegacyCrypto` is transitional and will be deprecated in a future release.

### After the switch

A remote host drops its Ed25519 trust in memory once the cluster retires Ed25519, but a restart reads its pinned CA again. If the pinned CA still holds an Ed25519 root, someone who can forge that root could pull the host back to Ed25519 after a restart. With PSK bootstrap they still can't complete the PSK proof, but with JWT bootstrap the host would hand over its bearer token. **Remove the Ed25519 roots from the pinned CA after the switch.** Runtimes log a warning for each host that still pins one.

### Downgrades are unsupported

Once the floor reaches 2, you can't downgrade runtimes or hosts to a release without feature levels. Those releases don't follow the floor, so Francis refuses their writes to the data store from then on: a downgraded runtime can't register hosts or renew its membership, and the health checks of its hosts fail, so they drop out within one health check deadline. Before the floor reaches 2, downgrading is safe.

### Bootstrap tokens

The [JWT bootstrap](#host-bootstrap) method accepts the signing algorithms of your token issuer, such as RS256, ES256, or EdDSA, at every feature level, since Francis doesn't control the issuer. Admission with JWT bootstrap is therefore only as strong as your issuer's signature algorithm, even after the switch. The proof that binds a token to the host's TLS session is signed with the host's own ML-DSA-87 key. PSK bootstrap relies only on symmetric cryptography (HMAC-SHA256 over 32-byte keys), which keeps about 128-bit security against quantum search.

## Key rotation

Because the CA is derived from the runtime PSKs, you rotate trust by rotating PSKs. Trust the new key everywhere before any member presents certificates signed with it:

1. **Trust the new key.** Add the new PSK at the end of the list on every runtime and local host, keeping the old one first, and roll the change out. Members now trust certificates from both keys and still sign new ones with the old key.
2. **Distribute the new root.** Remote hosts receive the new roots in-band when they reconnect or renew their certificate. Add the new roots, printed by `print-ca`, to the pinned CA of your remote hosts, so a host that restarts or bootstraps also trusts them.
3. **Promote the new key.** Move the new PSK to the first position on every runtime and local host. Members now sign new certificates with it. Workload certificates are short-lived, so they roll over quickly, with no manual certificate distribution.
4. **Retire the old key.** Once every certificate has been re-issued under the new key, remove the old PSK, and remove its roots from the pinned CA of your remote hosts.

Promoting the new key before every member trusts it breaks remote hosts that reconnect to a runtime presenting certificates from a root they haven't received yet.

## What's protected

- **Host-to-runtime** traffic (bootstrap, placement, state, alarms) is mTLS once the host has a certificate.
- **Host-to-host** peer invocations — when a call is forwarded to the host that owns an actor — are mTLS using the cluster CA.
- Hosts reject requests that don't present a valid certificate chain to the cluster CA, so outsiders can't place actors or read/write state.

## Operational guidance

- **Keep PSKs secret and injected at deploy time** — mount the runtime's config file from a secret manager or orchestrator secret, not source control.
- **Always pin the CA in production** (`WithPinnedCA`), especially with JWT bootstrap, and pin the ML-DSA-87 root so the cluster can switch to post-quantum credentials.
- **Prefer JWT bootstrap** where your platform already issues workload identities; it avoids distributing a long-lived shared host secret.
- **Bind to addresses deliberately** — the peer address you advertise (`WithAddress`) must be reachable by other hosts for invocation forwarding to work.
