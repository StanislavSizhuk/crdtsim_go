# Two layers (tech.md §15.4):
#   host targets wrap Docker and need only docker, git and make;
#   in-* targets run inside the crdtsim-dev container and call Go directly.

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

COMPOSE := docker compose
BUILD_ARGS := --build-arg GO_VERSION=$(GO_VERSION) \
              --build-arg STATICCHECK_VERSION=$(STATICCHECK_VERSION) \
              --build-arg BENCHSTAT_VERSION=$(BENCHSTAT_VERSION)

# The bench service reads RESULTS so exp-final can redirect bench.csv.
export RESULTS

.PHONY: help host-env results-dir image check test shell smoke verify exp exp-all \
        bench report view exp-final meta in-env in-check in-test in-bench

help:
	@echo "host:      image check test shell smoke verify exp E=eN exp-all bench report view exp-final"
	@echo "container: in-check in-test in-bench (run by the compose services, never on the host)"

# ---- host layer --------------------------------------------------------------

# A UID mismatch is only a warning: on Docker Desktop for macOS it does no harm.
host-env:
	@test -f .env || { echo "missing .env: run cp .env.example .env" >&2; exit 2; }
	@test "$(UID):$(GID)" = "$$(id -u):$$(id -g)" || \
	  echo "warning: .env has UID:GID $(UID):$(GID) but you are $$(id -u):$$(id -g); files in results/ will not be yours" >&2

# Created here so Docker does not create a missing bind-mount source as root.
results-dir:
	@mkdir -p $(RESULTS)

# The size check measures the exported root filesystem: `docker image inspect .Size`
# reports the compressed size under the containerd image store.
image: host-env
	docker build --target dev $(BUILD_ARGS) -t crdtsim-dev:$(GO_VERSION) .
	docker build --target runtime $(BUILD_ARGS) --build-arg VCS_REF=$(VCS_REF) \
	  -t crdtsim:$(VCS_REF) -t crdtsim:latest .
	@cid=$$(docker create crdtsim:$(VCS_REF)); trap 'docker rm "$$cid" >/dev/null' EXIT; \
	size=$$(docker export "$$cid" | wc -c); \
	echo "crdtsim:$(VCS_REF) unpacked size is $$size bytes (limit $(IMAGE_MAX_BYTES))"; \
	test "$$size" -le $(IMAGE_MAX_BYTES) || { echo "crdtsim image exceeds 20 MiB (tech.md §15.6)" >&2; exit 1; }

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

# ---- container layer ---------------------------------------------------------

# The host Go may differ from GO_VERSION; only the image toolchain is the reference.
in-env:
	@test -n "$${CRDTSIM_CONTAINER:-}" || { echo "in-* targets run only inside crdtsim-dev; use make check, test or bench" >&2; exit 2; }

in-check: in-env
	@unformatted=$$(gofmt -l .); \
	if [ -n "$$unformatted" ]; then echo "gofmt -l reports:" >&2; echo "$$unformatted" >&2; exit 1; fi
	go vet ./...
	staticcheck ./...
	GOOS=js GOARCH=wasm go build ./crdt/...

in-test: in-env
	go test -short ./...

# E6 (tech.md §10, §15.4): bench.csv in the CSV format of the other
# experiments, benchstat's text summary for reading.
in-bench: in-env
	mkdir -p $(RESULTS)/e6
	go test -run='^$$' -bench=. -benchmem -count=$(BENCH_COUNT) -cpu=1 ./crdt/... ./baseline/... | tee $(RESULTS)/e6/bench.txt
	go run ./cmd/crdtsim benchcsv -in $(RESULTS)/e6/bench.txt -out $(RESULTS)/e6/bench.csv
	benchstat $(RESULTS)/e6/bench.txt > $(RESULTS)/e6/benchstat.txt
	seq 1 $(BENCH_COUNT) > $(RESULTS)/e6/seeds.txt
