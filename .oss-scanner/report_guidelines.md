# How we would like reports written

## Layout and length

- Report one root cause per report. If multiple handlers, protocol messages, or storage providers share the same underlying flaw, cover them together in one report rather than filing separate reports.
- Start the title with the affected package or component and the concrete effect, for example `internal/bootstrapauth: channel-binding signature verified against untrusted public key` or `internal/management: readOnlyTokens permitted to read unredacted workflow input`.
- Keep the explanation before the reproducer under one page, with these sections in order: `Summary`, `Attacker position`, `Configuration`, `Impact`, `Reproduction`, `Root cause`, `Suggested fix`.
- Use standard GitHub-flavored Markdown with fenced code blocks for configs, Go reproducers, HTTP/QUIC transcripts, and command output.

## What every report should state

- The exact commit hash (`git rev-parse HEAD`) tested.
- The attacker's starting position (unauthenticated UDP/QUIC peer, bootstrapping host with or without `hostPSK`/JWT, authenticated worker host, unauthenticated management HTTP client, holder of a `readOnlyTokens` or `managementTokens` bearer token, cross-origin web page, or crafted backup archive).
- The topology (`local`, `remote`, or both), the storage provider (`sqlite`, `postgres`, `standalone`/`memory`), the cluster feature level (`0`, `1`, or `2`), and whether the issue reproduces under default settings or requires non-default configuration (such as `management.enabled: true` or `forceLegacyCrypto: true`).
- The public API, wire message in `protocol/`, CLI subcommand in `cmd/runtime`, or HTTP route in `internal/management` that reaches the bug, with exact file paths and function names.
- Confirmation that you checked `docs/content/docs/` and existing `*_test.go` / `*.test.ts` tests to verify the behavior is not an intentional documented contract.
- A self-contained offline reproducer verified in the scanner image (with `GOWORK=off`): a Go unit test (`GOWORK=off go test -tags unit ...`), an integration test (`GOWORK=off go test -tags integration ...`), a Vitest test (`cd /src/dashboard && pnpm run test`), or a minimal script exercising `/src/.bin/francis`. For resource exhaustion findings, report measured memory or CPU growth across at least two input sizes.

## Style

- Use concise, factual language without alarmist phrasing or unverified speculation; write `not demonstrated` where further impact was not empirically shown.
- Put package paths, Go types and functions, wire message kinds, configuration fields, and management scopes in inline code matching the repository's exact names.
- Use synthetic test PSKs, dummy bearer tokens, and ephemeral test keys in all examples.
- Use ISO dates (`YYYY-MM-DD`).
