# Stages (tech.md §15.2): base → tools → dev → deps → test | build → runtime.
# The shared lists server (§22.3): deps → server-build → server-runtime.
# ARG defaults must match .env.example (tech.md §15.6); CI checks this.
ARG GO_VERSION=1.26.10
ARG STATICCHECK_VERSION=v0.8.2
ARG BENCHSTAT_VERSION=v0.0.0-20261009192801-be2c69fb417e
ARG VCS_REF=unknown

FROM golang:${GO_VERSION}-trixie AS base
# CGO off: the binary must be static to run on distroless without libc.
# Caches live under /cache so the gocache volume keeps them between runs.
# HOME=/tmp: containers run as the host UID, which has no home directory here.
# CRDTSIM_CONTAINER lets the Makefile refuse in-* targets on the host.
ENV CGO_ENABLED=0 \
    GOCACHE=/cache/go-build \
    GOMODCACHE=/cache/mod \
    HOME=/tmp \
    CRDTSIM_CONTAINER=1
# A fresh named volume copies these permissions, so any host UID can write.
RUN mkdir -p /cache && chmod 1777 /cache

FROM base AS tools
ARG STATICCHECK_VERSION
ARG BENCHSTAT_VERSION
RUN GOBIN=/usr/local/bin go install honnef.co/go/tools/cmd/staticcheck@${STATICCHECK_VERSION} \
 && GOBIN=/usr/local/bin go install golang.org/x/perf/cmd/benchstat@${BENCHSTAT_VERSION}

# Only the binaries are copied, so the module cache of the tools stays out of dev.
FROM base AS dev
COPY --from=tools /usr/local/bin/staticcheck /usr/local/bin/benchstat /usr/local/bin/
WORKDIR /src

# A separate layer that changes only with go.mod/go.sum. go.sum* tolerates a
# module without dependencies, which has no go.sum.
FROM dev AS deps
COPY go.mod go.sum* ./
RUN go mod download

FROM deps AS test
COPY . .
RUN make in-check in-test

# -buildvcs=false: .git is not in the build context, so the commit comes from VCS_REF.
FROM deps AS build
ARG VCS_REF
COPY . .
RUN go build -trimpath -buildvcs=false -ldflags "-s -w -X main.commit=${VCS_REF}" -o /out/crdtsim ./cmd/crdtsim \
 && GOOS=js GOARCH=wasm go build ./crdt/...

# in-web first: the server embeds app.wasm and wasm_exec.js (tech.md §22.3).
FROM deps AS server-build
ARG VCS_REF
COPY . .
RUN make in-web \
 && go build -trimpath -buildvcs=false -ldflags "-s -w -X main.commit=${VCS_REF}" -o /out/crdtserver ./cmd/crdtserver

# Placed before runtime, so a plain `docker build .` still builds the crdtsim image.
FROM gcr.io/distroless/static-debian13:nonroot AS server-runtime
ARG VCS_REF
LABEL org.opencontainers.image.revision=${VCS_REF}
COPY --from=server-build /out/crdtserver /crdtserver
ENTRYPOINT ["/crdtserver"]

FROM gcr.io/distroless/static-debian13:nonroot AS runtime
ARG VCS_REF
LABEL org.opencontainers.image.revision=${VCS_REF}
COPY --from=build /out/crdtsim /crdtsim
COPY experiments /app/experiments
WORKDIR /app
ENTRYPOINT ["/crdtsim"]
