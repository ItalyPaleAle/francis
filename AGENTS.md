# Agent Guidelines

## Go

Never define variables inside `if` conditions. Always declare variables on a separate line before the conditional check.

```go
// Wrong
if err := something(); err != nil { ... }

// Wrong
if val, ok := something.(string); ok { ... }

// Right
err := something()
if err != nil { ... }

// Right
val, ok := something.(string)
if ok { ... }
```

In tests, never invoke functions inside assertions that check errors, such as `require.Error`, `require.NoError`, `require.ErrorIs`, `assert.ErrorContains`, and similar.
Always assign the result to an `err` variable on a separate line first, then pass the variable to the assertion.
This does not apply to assertions that do not check errors.

```go
// Wrong
require.Error(t, something())

// Wrong
require.ErrorIs(t, something(), context.Canceled)

// Wrong
require.NoError(t, something())

// Right
err := something()
require.Error(t, err)

// Right
err := something()
require.ErrorIs(t, err, context.Canceled)

// Right
err := something()
require.NoError(t, err)
```

The runtime configuration lives in `cmd/runtime/config.go`, and there is no generated config documentation.
If you add, remove, or change an option in the `config` struct or any struct referenced from it, update the configuration reference in `docs/content/docs/deploying-the-runtime.md` by hand.
If the option is exposed by the Helm chart, also update `charts/francis/values.yaml`, `charts/francis/values.schema.json`, the config file template in `charts/francis/templates/_helpers.tpl`, and the values table in `charts/francis/README.md`.

If you change an interface that is mocked in `internal/mocks` (the list is in `.mockery.yml`), run `make mocks` to regenerate the mocks before finishing the task.

The management API's OpenAPI document in `internal/management/openapi/openapi.yaml` is generated from the swag annotations on the handlers and the request and response types in `internal/management`, plus the overview in `internal/management/openapi/api.md`.
If you change any of them, run `make gen-openapi` before finishing the task, and never edit `openapi.yaml` by hand.

## Dashboard

The management dashboard in `dashboard/` is a Svelte 5 SPA built with Vite and Tailwind 4, and managed with pnpm.

The runtime embeds its build output from `dashboard/dist` through the `dashboard` Go package, and `internal/dashboardserver` serves it in one of two modes: next to the management API at `/` ("embedded"), or on its own with the `francis dashboard` command ("standalone"), where users add the endpoints to connect to.
The server tells the page its mode and the version of Francis serving it by rewriting the `francis-dashboard-mode` and `francis-version` meta tags in `dashboard/index.html`, so keep those tags.
`dashboard/dist/.gitkeep` keeps the directory in the source tree so Go code compiles before the dashboard is built; never delete it.

The TypeScript types in `dashboard/src/lib/types.ts` and the client in `dashboard/src/lib/api.ts` mirror the management API by hand.
If you change a route, a request, or a response of the management API, update them and the pages that use them.

Style the dashboard with Tailwind classes, using `dark:` variants for dark mode, and only the colour tokens defined in `dashboard/src/style.css`.
Before finishing a dashboard change, run `make dashboard-check`, and `make dashboard` to confirm it builds.
Then run the Playwright tests with `make dashboard-e2e`, and add or update tests in `dashboard/e2e` for the behavior you changed.
They run against a real runtime and the fixture host in `dashboard/e2e/fixture`, which seeds the data the tests expect.
A test that changes the cluster creates its own actors, instances, or hosts through the fixture, so the tests don't depend on their order.

`make dashboard-demo` runs a cluster with sample data in one process, for trying the dashboard by hand: see `dashboard/README.md`.
Its code is in `internal/demo`, and the `demo` subcommand only exists in builds with the `demo` build tag.
If a dashboard change shows data the demo doesn't produce, extend `internal/demo` so the demo keeps covering every page.

## Comments (all languages)

- Exactly one sentence per line
- There is NO maximum line width: never wrap a single sentence across multiple comment lines, no matter how long that sentence is
- A new line in a comment means a new sentence; a wrapped line does not exist
- No trailing period on single-line comments
- Prefer comments that explain intent, invariants, or why a branch exists
- Avoid comments that simply restate the next line of code
- For multi-step logic, use short section comments to separate the steps and explain why each step exists
- Inside a function, put a one-sentence comment above each major action; the comments double as visual separators between sections and should say what the step does and why, not how
- Favor a few well-placed section comments over a wall of code; a reader should be able to skim the comments and understand the method's flow

```go
// Wrong — one sentence wrapped across multiple lines
// This function performs the main validation logic. It checks
// the input against the schema and returns an error if the
// input is invalid.

// Wrong — trailing period on single-line comment
// Validate the input.

// Right — one sentence per line, each line as long as it needs to be
// This function performs the main validation logic
// It checks the input against the schema and returns an error if the input is invalid

// Right
// Validate the input

// Right
// Normalize the request host so callers can pass either Host or X-Forwarded-Host values

// Right
// Browsers do not accept a cookie Domain attribute set to an IP address
// Returning an empty domain tells the caller to set a host-only cookie instead

// Wrong — restates the code
// Trim whitespace and lowercase the host
host = strings.TrimSpace(strings.ToLower(host))
```

Section comments inside a function — one sentence per major action, describing what and why, acting as visual separators:

```go
func (rc *runtimeClient) doRequest(ctx context.Context, kind string, payload any, out any) error {
	// Snapshot the live session and identity
	// Without a session there is nowhere to send the request
	session, hostID, sessionID := rc.snapshot()
	if session == nil {
		return errNotConnected
	}

	// Build the request and stamp our identity so the runtime can reject it if our session was superseded
	req, err := protocol.NewRequest(kind, payload)
	if err != nil {
		return err
	}
	req.HostID = hostID
	req.SessionID = sessionID

	// Each request gets its own stream, which WebTransport multiplexes over the connection
	stream, err := session.OpenStreamSync(ctx)
	if err != nil {
		return fmt.Errorf("failed to open stream to runtime: %w", err)
	}
	defer stream.Close()

	// Send the request and wait for the correlated response
	resp, err := protocol.RoundTrip(ctx, stream, req)
	if err != nil {
		return err
	}

	// Surface a structured runtime error as the returned error
	perr, isErr := resp.AsError()
	if isErr {
		return perr
	}
	return resp.DecodePayload(out)
}
```

## Markdown

Do not hard-wrap Markdown prose or limit it to a maximum line length

## Running the Go linter

The Go linter is pinned to a specific version (included in `.golangci-lint-version`), which must be installed from the pre-compiled binary: builds from package managers are compiled with an older Go and refuse this module's Go version.

```sh
VERSION="2.x.x" # From .golangci-lint-version
curl -sSL https://github.com/golangci/golangci-lint/releases/download/v${VERSION}/golangci-lint-${VERSION}-linux-amd64.tar.gz | tar -xz -C /tmp
install /tmp/golangci-lint-${VERSION}-linux-amd64/golangci-lint /usr/local/bin
make lint
```

## Git

Do not stage or unstage changes unless the user explicitly asks you to.

Never use git commands to move, rename, or delete files, such as `git mv` or `git rm`, because they stage the change. Use `mv` and `rm` instead.

### Commit messages

Write the subject line in the imperative mood, without a trailing period, following the conventional commit prefixes. For example:

- `feat:` for new features
- `fix:` for bug fixes
- `fix(sec):` for security-related fixes
- `refactor:` for refactorings
- `docs:` for docs-only changes

The prefix is followed by a lowercase summary.

When a commit does more than one thing, list the changes in the body as a numbered list, one line each, without trailing periods.
Describe what changes for users, and leave out refactors and test-only changes.

If the commit breaks something for users, end the body with a paragraph that starts with `**Breaking**:`, says what breaks, and what users need to do.

```text
fix(sec): harden ssh-agent and published PEM keys

1. ssh-agent signs only SSH logins and git signatures for its key
2. Backups are written with mode 0600

**Breaking**: ssh-agent refuses to sign anything other than SSH logins and git signatures, and its --note is limited to 66 characters
```
