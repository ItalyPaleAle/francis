# How we would like patches made

Follow all repository conventions in `AGENTS.md`. Every proposed security patch must satisfy the rules below.

## Size and scope of a fix

- Fix the root cause in the package that owns the invariant, and fix any sibling call sites (for example across `sqlite`, `postgres`, and `standalone` providers, or across `host/local`, `host/remote`, and `internal/runtime`) in the same patch.
- Keep the diff narrow and focused: no unrelated refactoring, renaming, reformatting of untouched lines, or new third-party dependencies unless unavoidable, and never include changes under `.oss-scanner/`.

## Code style

- **Go (`AGENTS.md`)**:
  - Never declare variables inside `if` conditions (`if err := fn(); err != nil` and `if val, ok := x.(T); ok` are forbidden); always assign variables on a separate line before the `if`.
  - In tests, never invoke functions directly inside error-checking assertions (`require.NoError(t, fn())`, `require.Error(t, fn())`, `require.ErrorIs(t, fn(), target)`, `assert.ErrorContains(...)`); always assign `err := fn()` on a separate line first and pass `err`.
  - If you change an interface mocked in `internal/mocks` (listed in `.mockery.yml`), regenerate mocks with `GOWORK=off make mocks` (note in the report if offline tool limitations prevent regeneration).
  - If you change management API handlers, swag annotations, or request/response types in `internal/management`, run `GOWORK=off make gen-openapi` rather than editing `internal/management/openapi/openapi.yaml` by hand, and update `dashboard/src/lib/types.ts` and `dashboard/src/lib/api.ts` to match.
  - If you add, remove, or change options in `cmd/runtime/config.go`, update `docs/content/docs/deploying-the-runtime.md` (and `charts/francis/*` when exposed in the Helm chart).
  - Format Go code with `gofmt` and verify with `GOWORK=off make lint` (`golangci-lint run`).
- **Dashboard (`dashboard/`)**:
  - Use `pnpm` exclusively (never `npm`).
  - Never delete `dashboard/dist/.gitkeep`, and preserve the `francis-dashboard-mode` and `francis-version` meta tags in `dashboard/index.html`.
  - Style UI changes only with Tailwind classes (including `dark:` variants) and colour tokens from `dashboard/src/style.css`.
  - Verify frontend changes with `cd /src/dashboard && pnpm run check:ci && pnpm run svelte-check && pnpm run test`, and rebuild `dashboard/dist` with `pnpm run build`.
- **Comments and Markdown (`AGENTS.md`)**:
  - Write exactly one sentence per comment line with no maximum line width (never wrap a single sentence across multiple comment lines) and omit trailing periods on single-line comments.
  - Place concise one-sentence section comments above major actions inside functions to explain intent and why each step exists, without restating the code or mentioning CVEs/advisories.
  - Do not hard-wrap Markdown prose to a fixed column width.

## Tests

- Add a focused regression test in the owning package (`*_test.go`, obeying the error-assertion rule above), in `tests/integration/suites/` when cross-host or runtime-to-host protocol behavior is involved, or in `dashboard/src/lib/*.test.ts` for dashboard logic. Confirm the test fails before the fix and passes after it.
- Run `GOWORK=off go test -tags unit ./...` and `GOWORK=off CGO_ENABLED=1 go test -race -tags unit` on all affected packages (plus `GOWORK=off go test -tags integration -count=1 ./tests/integration/...` when runtime, host, protocol, or provider code changes).
- Update `docs/content/docs/` in the same patch if a documented security or API contract changes.

## Branch and commit message

- Base patches on `main`.
- Use Conventional Commits in the imperative mood with a lowercase summary and no trailing period, using `fix(sec): <summary>` for security fixes.
- When a commit makes multiple user-visible changes, list them in the body as a numbered list, one line each, without trailing periods, and end with `**Breaking**:` if user-facing compatibility changes.
