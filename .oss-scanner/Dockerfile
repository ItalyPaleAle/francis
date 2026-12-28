# Anthropic OSS Scanner build image for github.com/italypaleale/francis
# Network access is available only during docker build, so all Go, Node, and pnpm dependencies are fetched here
# GOWORK=off is set because go.work includes ./docs (excluded by the root .dockerignore) and ./tests/e2e (Kind/Kubernetes E2E harness)
# See threat_model.md next to this file for architecture, scope, and offline test commands

FROM golang:1.27.5-trixie AS go-toolchain

FROM node:24.24-trixie
COPY --from=go-toolchain /usr/local/go /usr/local/go

RUN install -d -m 1777 /go /go/bin /go/cache
ENV DEBIAN_FRONTEND=noninteractive \
    GOWORK=off \
    GOPATH=/go \
    GOCACHE=/go/cache \
    PATH="/src/.bin:/go/bin:/usr/local/go/bin:${PATH}"

RUN apt-get update && apt-get install -y --no-install-recommends \
      build-essential ca-certificates curl git make pkg-config python3 \
    && rm -rf /var/lib/apt/lists/*

# Scanner contract: put the repository checkout at /src
COPY . /src
WORKDIR /src

# Install the exact pnpm version pinned by dashboard/package.json
RUN npm install --global "$(node -p "require('./dashboard/package.json').packageManager")"

# Install the pinned golangci-lint release binary so offline patch checks can run make lint
RUN (set -eu; \
      ver="$(tr -d '[:space:]v' < /src/.golangci-lint-version)"; \
      arch="$(dpkg --print-architecture)"; \
      curl -fsSL "https://github.com/golangci/golangci-lint/releases/download/v${ver}/golangci-lint-${ver}-linux-${arch}.tar.gz" | tar -xz -C /tmp; \
      install -m 0755 "/tmp/golangci-lint-${ver}-linux-${arch}/golangci-lint" /usr/local/bin/golangci-lint; \
      rm -rf "/tmp/golangci-lint-${ver}-linux-${arch}") \
    || echo "WARNING: failed to install golangci-lint"

# Build the management dashboard first because dashboard/dashboard.go embeds dashboard/dist
# Preserve dashboard/dist/.gitkeep so the working tree remains clean
RUN cd /src/dashboard \
    && pnpm install --frozen-lockfile \
    && pnpm run build \
    && touch /src/dashboard/dist/.gitkeep

# Download all Go module and tool dependencies with GOWORK=off, then compile the runtime binary with debug symbols preserved
# Do not pass -tags demo or strip symbol tables with -s -w
RUN go mod download \
    && mkdir -p /src/.bin \
    && CGO_ENABLED=0 go build -o /src/.bin/francis ./cmd/runtime

# Pre-compile unit and in-process integration test binaries (plain and with -race) to warm the cache for offline runs
RUN (go test -vet=off -tags unit -run '^$' ./... || echo "WARNING: some Go unit test binaries failed to compile") \
    && (CGO_ENABLED=1 go test -vet=off -race -tags unit -run '^$' ./... || echo "WARNING: some Go race unit test binaries failed to compile") \
    && (go test -vet=off -tags integration -run '^$' ./tests/integration/... || echo "WARNING: integration test binary failed to compile") \
    && (CGO_ENABLED=1 go test -vet=off -race -tags integration -run '^$' ./tests/integration/... || echo "WARNING: race integration test binary failed to compile")

# Lock Go to offline mode so the baseline checks below also confirm no network calls are required
ENV GOPROXY=off \
    GOSUMDB=off \
    GOTOOLCHAIN=local

# Run cheap unit tests non-fatally to verify the built environment
RUN (timeout 900 go test -tags unit -count=1 -timeout 10m ./... || echo "WARNING: Go unit tests reported failures") \
    && (cd /src/dashboard && timeout 300 pnpm run test || echo "WARNING: dashboard unit tests reported failures")
