# Two layers (tech.md §15.4):
#   host targets wrap Docker and need only docker, git and make;
#   in-* targets run inside the crdtsim-dev container and call Go directly.
# deploy-* targets (tech.md §22.11) run the shared lists server on its host;
# they need deploy/.env, not .env.

SHELL := bash
.SHELLFLAGS := -e -o pipefail -c

-include .env

# Short commit hash baked into the crdtsim image; "unknown" outside a git checkout.
VCS_REF := $(shell git rev-parse --short HEAD 2>/dev/null || echo unknown)
# Output root of runs; exp-final points it at results/final.
RESULTS ?= results
# Run by exp-all. E0 is verify, E6 is bench.
EXPERIMENTS := e1 e2 e3 e4 e5 e7 e8
# Runs of every E6 benchmark; bench.csv numbers them like seeds (tech.md §10).
BENCH_COUNT := 10
# tech.md §15.6: the crdtsim image is at most 20 MiB.
IMAGE_MAX_BYTES := 20971520
# tech.md §22.3: the crdtserver image is at most 30 MiB.
SERVER_IMAGE_MAX_BYTES := 31457280
# tech.md §22.10: the WebAssembly client is at most 4 MiB.
WASM_MAX_BYTES := 4194304

COMPOSE := docker compose
DEPLOY_COMPOSE := $(COMPOSE) -f deploy/compose.yaml --env-file deploy/.env
# Only the versions .env sets: a server host has no .env, and the Dockerfile
# ARG defaults, which CI keeps equal to .env.example, apply there.
BUILD_ARGS := $(foreach v,GO_VERSION STATICCHECK_VERSION BENCHSTAT_VERSION,$(if $($(v)),--build-arg $(v)=$($(v))))

# image-size fails if the unpacked root filesystem of image $(1) is larger than
# $(2) bytes; $(3) names the limit. The exported filesystem is measured because
# `docker image inspect .Size` reports the compressed size under the
# containerd image store.
define image-size
	@cid=$$(docker create $(1)); trap 'docker rm "$$cid" >/dev/null' EXIT; \
	size=$$(docker export "$$cid" | wc -c); \
	echo "$(1) unpacked size is $$size bytes (limit $(2))"; \
	test "$$size" -le $(2) || { echo "$(1) exceeds $(3)" >&2; exit 1; }
endef

# The bench service reads RESULTS so exp-final can redirect bench.csv.
export RESULTS

.PHONY: help host-env results-dir image check test shell smoke verify exp exp-all \
        bench report view exp-final meta test-integration \
        deploy-env deploy-secret deploy-image deploy-up deploy-down deploy-ps deploy-logs deploy-admin \
        in-env in-check in-test in-bench in-test-integration in-web

help:
	@echo "host:      image check test shell smoke verify exp E=eN exp-all bench report view exp-final test-integration"
	@echo "deploy:    deploy-secret deploy-image deploy-up deploy-down deploy-ps deploy-logs [SERVICE=name] deploy-admin LOGIN=<login>"
	@echo "container: in-check in-test in-bench in-test-integration in-web (run by the compose services, never on the host)"

# ---- host layer --------------------------------------------------------------

# A UID mismatch is only a warning: on Docker Desktop for macOS it does no harm.
host-env:
	@test -f .env || { echo "missing .env: run cp .env.example .env" >&2; exit 2; }
	@test "$(UID):$(GID)" = "$$(id -u):$$(id -g)" || \
	  echo "warning: .env has UID:GID $(UID):$(GID) but you are $$(id -u):$$(id -g); files in results/ will not be yours" >&2

# Created here so Docker does not create a missing bind-mount source as root.
results-dir:
	@mkdir -p $(RESULTS)

image: host-env
	docker build --target dev $(BUILD_ARGS) -t crdtsim-dev:$(GO_VERSION) .
	docker build --target runtime $(BUILD_ARGS) --build-arg VCS_REF=$(VCS_REF) \
	  -t crdtsim:$(VCS_REF) -t crdtsim:latest .
	$(call image-size,crdtsim:$(VCS_REF),$(IMAGE_MAX_BYTES),20 MiB (tech.md §15.6))

check: host-env
	$(COMPOSE) run --rm check

test: host-env
	$(COMPOSE) run --rm test

shell: host-env
	$(COMPOSE) run --rm dev

smoke: host-env results-dir
	$(COMPOSE) run --rm sim run -config experiments/e0-smoke.yaml -seed 1 -out results/smoke

verify: host-env results-dir
	$(COMPOSE) run --rm sim verify -seeds 200 -out $(RESULTS)/e0 -workers $(SIM_CPUS)

exp: host-env results-dir
	@test -n "$(E)" || { echo "usage: make exp E=eN" >&2; exit 2; }
	$(COMPOSE) run --rm sim sweep -config experiments/$(E).yaml -out $(RESULTS)/$(E) -workers $(SIM_CPUS)

exp-all:
	@for e in $(EXPERIMENTS); do $(MAKE) -C "$(CURDIR)" --no-print-directory exp E=$$e; done

# Other containers would compete for the CPU and skew E6 (tech.md §15.6).
bench: host-env results-dir
	@test -z "$$(docker ps -q)" || { echo "stop all running containers before make bench" >&2; exit 1; }
	$(COMPOSE) --profile bench run --rm bench

report: host-env results-dir
	$(COMPOSE) run --rm sim report -in results/final -html results/report.html -png results/fig

view: host-env
	$(COMPOSE) --profile view up report-view

# Final data must be traceable to one commit and one image (tech.md §11, §15.6).
# Every step runs from the absolute project directory: on a WSL drvfs mount the
# shell of an hours-long run can lose its working directory, and git, which
# needs it, then left the commit and image ID of meta.json empty. The run
# fails if they are empty anyway.
exp-final: host-env
	@test -z "$$(git status --porcelain)" || { echo "exp-final refuses to run on a dirty git tree" >&2; exit 1; }
	$(MAKE) -C "$(CURDIR)" --no-print-directory image
	$(MAKE) -C "$(CURDIR)" --no-print-directory verify exp-all bench RESULTS=results/final
	cd "$(CURDIR)" && for e in e0 $(EXPERIMENTS) e6; do cp experiments/$$e.yaml results/final/$$e/; done
	$(MAKE) -C "$(CURDIR)" --no-print-directory -s meta VCS_REF=$(VCS_REF) > "$(CURDIR)/results/final/meta.json"
	@grep -Eq '"commit": "[0-9a-f]{40}"' "$(CURDIR)/results/final/meta.json" && \
	  grep -Eq '"image_id": "sha256:[0-9a-f]{64}"' "$(CURDIR)/results/final/meta.json" || \
	  { echo "results/final/meta.json lacks the commit or the image ID" >&2; exit 1; }

# Environment of a frozen run as JSON; Linux sources first, macOS fallbacks second.
meta:
	@printf '{\n'
	@printf '  "commit": "%s",\n' "$$(git -C "$(CURDIR)" rev-parse HEAD)"
	@printf '  "image_id": "%s",\n' "$$(docker image inspect -f '{{.Id}}' crdtsim:$(VCS_REF))"
	@printf '  "go_version": "%s",\n' "$(GO_VERSION)"
	@printf '  "cpu_model": "%s",\n' "$$({ grep -m1 'model name' /proc/cpuinfo 2>/dev/null || sysctl -n machdep.cpu.brand_string; } | sed 's/^model name[[:space:]]*:[[:space:]]*//')"
	@printf '  "cpu_cores": %s,\n' "$$(nproc 2>/dev/null || sysctl -n hw.ncpu)"
	@printf '  "ram_bytes": %s,\n' "$$(awk '/^MemTotal:/ {printf "%.0f", $$2 * 1024}' /proc/meminfo 2>/dev/null || sysctl -n hw.memsize)"
	@printf '  "host_os": "%s",\n' "$$(uname -srm)"
	@printf '  "docker_version": "%s",\n' "$$(docker version -f '{{.Server.Version}}')"
	@printf '  "date": "%s"\n' "$$(date -u +%Y-%m-%dT%H:%M:%SZ)"
	@printf '}\n'

# The server tests that need PostgreSQL (T28), against a throwaway one of the
# deploy stack's version (tech.md §22.11); testdb goes away even on failure.
test-integration: export POSTGRES_VERSION := $(shell sed -n 's/^POSTGRES_VERSION=//p' deploy/.env.example)
test-integration: host-env
	@trap '$(COMPOSE) --profile integration rm -sfv testdb >/dev/null 2>&1' EXIT; \
	$(COMPOSE) --profile integration run --rm test-integration

# ---- deploy layer (tech.md §22.11) -------------------------------------------

deploy-env:
	@test -f deploy/.env || { echo "missing deploy/.env: run cp deploy/.env.example deploy/.env and set DOMAIN and ACME_EMAIL" >&2; exit 2; }

# The file is world-readable because the server runs as distroless nonroot and
# compose mounts a secret with its host owner and mode; the 700 directory keeps
# other host users out (tech.md §22.3). An existing secret is never replaced:
# the database keeps the password of its first start.
deploy-secret:
	@mkdir -p deploy/secrets && chmod 700 deploy/secrets
	@if [ -f deploy/secrets/db_password ]; then \
	  echo "deploy/secrets/db_password exists, kept"; \
	else \
	  head -c 32 /dev/urandom | base64 > deploy/secrets/db_password.new && \
	  chmod 644 deploy/secrets/db_password.new && \
	  mv deploy/secrets/db_password.new deploy/secrets/db_password && \
	  echo "created deploy/secrets/db_password"; \
	fi

deploy-image:
	docker build --target server-runtime $(BUILD_ARGS) --build-arg VCS_REF=$(VCS_REF) \
	  -t crdtserver:$(VCS_REF) -t crdtserver:latest .
	$(call image-size,crdtserver:$(VCS_REF),$(SERVER_IMAGE_MAX_BYTES),30 MiB (tech.md §22.3))

deploy-up: deploy-env
	@test -f deploy/secrets/db_password || { echo "missing deploy/secrets/db_password: run make deploy-secret" >&2; exit 2; }
	$(DEPLOY_COMPOSE) up -d

# Keeps the volumes: the database and the certificates survive.
deploy-down: deploy-env
	$(DEPLOY_COMPOSE) down

deploy-ps: deploy-env
	$(DEPLOY_COMPOSE) ps

# SERVICE=db|server|caddy limits the output to one service.
deploy-logs: deploy-env
	$(DEPLOY_COMPOSE) logs -f --tail=200 $(SERVICE)

# Creates an admin in the running stack (tech.md §22.11). The password is read
# without echo into a shell variable and piped by the printf builtin, so it
# never appears in the argv or the environment of any process; crdtserver
# checks the login and the password rules (exit 2) and an existing login
# (exit 1).
deploy-admin: deploy-env
	@test -n "$(LOGIN)" || { echo "usage: make deploy-admin LOGIN=<login>" >&2; exit 2; }
	@read -rs -p "Password for $(LOGIN): " pw; echo >&2; \
	read -rs -p "Repeat the password: " pw2; echo >&2; \
	test "$$pw" = "$$pw2" || { echo "the passwords differ" >&2; exit 2; }; \
	printf '%s\n' "$$pw" | $(DEPLOY_COMPOSE) exec -T server /crdtserver admin create -login '$(LOGIN)' -admin

# ---- container layer ---------------------------------------------------------

# The host Go may differ from GO_VERSION; only the image toolchain is the reference.
in-env:
	@test -n "$${CRDTSIM_CONTAINER:-}" || { echo "in-* targets run only inside crdtsim-dev; use make check, test or bench" >&2; exit 2; }

in-check: in-env
	@unformatted=$$(gofmt -l .); \
	if [ -n "$$unformatted" ]; then echo "gofmt -l reports:" >&2; echo "$$unformatted" >&2; exit 1; fi
	go vet ./...
	staticcheck ./...
	GOOS=js GOARCH=wasm go build ./crdt/... ./repl/hub ./cmd/listwasm
	GOOS=js GOARCH=wasm go vet ./cmd/listwasm
	GOOS=js GOARCH=wasm staticcheck ./cmd/listwasm

in-test: in-env
	go test -short ./...

# The browser client (tech.md §22.10, §22.11): app.wasm and the wasm_exec.js
# of the same Go version go next to the static files that the server
# embeds; both are build outputs, ignored by git.
in-web: in-env
	GOOS=js GOARCH=wasm go build -trimpath -ldflags "-s -w" -o web/static/app.wasm ./cmd/listwasm
	cp "$$(go env GOROOT)/lib/wasm/wasm_exec.js" web/static/wasm_exec.js
	@size=$$(wc -c < web/static/app.wasm); \
	echo "web/static/app.wasm is $$size bytes (limit $(WASM_MAX_BYTES))"; \
	test "$$size" -le $(WASM_MAX_BYTES) || { echo "app.wasm exceeds 4 MiB (tech.md §22.10)" >&2; exit 1; }

# -count=1: the cache cannot see the database, so a cached pass proves nothing.
in-test-integration: in-env
	@test -n "$${TEST_DATABASE_URL:-}" || { echo "TEST_DATABASE_URL is not set; use make test-integration" >&2; exit 2; }
	go test -count=1 -tags integration ./server/...

# E6 (tech.md §10, §15.4): bench.csv in the CSV format of the other
# experiments, benchstat's text summary for reading.
in-bench: in-env
	mkdir -p $(RESULTS)/e6
	go test -run='^$$' -bench=. -benchmem -count=$(BENCH_COUNT) -cpu=1 ./crdt/... ./baseline/... | tee $(RESULTS)/e6/bench.txt
	go run ./cmd/crdtsim benchcsv -in $(RESULTS)/e6/bench.txt -out $(RESULTS)/e6/bench.csv
	benchstat $(RESULTS)/e6/bench.txt > $(RESULTS)/e6/benchstat.txt
	seq 1 $(BENCH_COUNT) > $(RESULTS)/e6/seeds.txt
