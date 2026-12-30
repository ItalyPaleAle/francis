# How we would like patches made

Follow `AGENTS.md`, at the root of the repository. It covers code style, comments, tests, and the generated files, docs, and Helm chart that must change along with the code. The rules below only add what is specific to security patches.

## Size and scope of a fix

- Fix the root cause in the package that owns the invariant, and fix any sibling call sites (for example across the `sqlite`, `postgres`, and `standalone` providers, or across `host/local`, `host/remote`, and `internal/runtime`) in the same patch.
- Keep the diff narrow and focused: no unrelated refactoring, renaming, or reformatting of untouched lines, and no new third-party dependencies unless unavoidable.
- Never include changes under `.oss-scanner/`.

## Code style

- Run `make lint` for Go changes.
- Do not mention the vulnerability report, CVEs, or advisories in comments.

## Tests

- Add a focused regression test in the package that owns the fix, in `tests/integration/suites/` when cross-host or runtime-to-host behavior is involved, or in `dashboard/src/lib/*.test.ts` for dashboard logic. Confirm that it fails before the fix and passes after it.
- Run `make test`, and `CGO_ENABLED=1 go test -race -tags unit` on the affected packages. Also run `make test-integration` when runtime, host, protocol, or provider code changes.
- The scanner image has no Playwright browsers, so `make dashboard-e2e` cannot run there. When a dashboard change needs it, say in the patch description that it was not run.
- Update `docs/content/docs/` in the same patch if a documented security or API contract changes.

## Branch and commit message

- Base patches on `main`.
- Use Conventional Commits in the imperative mood with a lowercase summary and no trailing period, using `fix(sec): <summary>` for security fixes.
- When a commit makes multiple user-visible changes, list them in the body as a numbered list, one line each, without trailing periods, and end with `**Breaking**:` if user-facing compatibility changes.
