# host targets wrap docker, in-* targets run inside the crdtsim-dev container

SHELL := bash
.SHELLFLAGS := -e -o pipefail -c

-include .env

VCS_REF := $(shell git rev-parse --short HEAD 2>/dev/null || echo unknown)
RESULTS ?= results
EXPERIMENTS := e1 e2 e3 e4 e5 e7 e8
BENCH_COUNT := 10
IMAGE_MAX_BYTES := 20971520
SERVER_IMAGE_MAX_BYTES := 31457280
WASM_MAX_BYTES := 4194304

COMPOSE := docker compose
# deploy-smoke overrides these for its own stack
DEPLOY_ENV := deploy/.env
DEPLOY_FILES := -f deploy/compose.yaml
BACKUP_DIR := deploy/backups
DEPLOY_COMPOSE = $(COMPOSE) $(DEPLOY_FILES) --env-file $(DEPLOY_ENV)
BACKUP_KEEP := 14
# own project for the smoke stack, so its down -v never reaches the real crdtlist stack
SMOKE_FILES := -p crdtlist-smoke -f deploy/compose.yaml -f deploy/compose.smoke.yaml
# only what .env sets: a server host has no .env and uses the dockerfile defaults
BUILD_ARGS := $(foreach v,GO_VERSION STATICCHECK_VERSION BENCHSTAT_VERSION,$(if $($(v)),--build-arg $(v)=$($(v))))

# measures the exported filesystem: docker image inspect .Size is the
# compressed size under the containerd image store
define image-size
	@cid=$$(docker create $(1)); trap 'docker rm "$$cid" >/dev/null' EXIT; \
	size=$$(docker export "$$cid" | wc -c); \
	echo "$(1) unpacked size is $$size bytes (limit $(2))"; \
	test "$$size" -le $(2) || { echo "$(1) exceeds $(3)" >&2; exit 1; }
endef

# the dump goes to a .part file renamed only on success, so a failed run
# leaves no backup. mode 600, it holds password and session hashes
define dump
umask 077; mkdir -p "$(BACKUP_DIR)"; chmod 700 "$(BACKUP_DIR)"; \
	$(DEPLOY_COMPOSE) exec -T db pg_dump -U crdt -d crdt -Fc > "$$f.part" || { rm -f "$$f.part"; exit 1; }; \
	mv "$$f.part" "$$f"; echo "wrote $$f"
endef

# pg_restore turns the whole dump into sql first: piped straight into psql
# a truncated dump committed the part that arrived
RESTORE_SH = f=$$(mktemp); trap "rm -f $$f" EXIT; pg_restore -f "$$f"; \
	PGOPTIONS="-c client_min_messages=warning" psql -X -q -U crdt -d crdt -v ON_ERROR_STOP=1 -1 \
	-c "drop schema public cascade" -c "create schema public authorization pg_database_owner" \
	-c "grant usage on schema public to public" -f "$$f" > /dev/null

export RESULTS

.PHONY: help host-env results-dir image check test shell smoke verify exp exp-all \
        bench report view exp-final meta test-integration \
        deploy-env deploy-secret deploy-image deploy-up deploy-down deploy-ps deploy-logs deploy-admin \
        deploy-backup deploy-restore deploy-update deploy-smoke \
        in-env in-check in-test in-bench in-test-integration in-web in-smoke

help:
	@echo "host:      image check test shell smoke verify exp E=eN exp-all bench report view exp-final test-integration"
	@echo "deploy:    deploy-secret deploy-image deploy-up deploy-down deploy-ps deploy-logs [SERVICE=name] deploy-admin LOGIN=<login>"
	@echo "           deploy-backup deploy-restore F=<file> deploy-update deploy-smoke"
	@echo "container: in-check in-test in-bench in-test-integration in-web in-smoke (run by the compose services, never on the host)"

host-env:
	@test -f .env || { echo "missing .env: run cp .env.example .env" >&2; exit 2; }
	@test "$(UID):$(GID)" = "$$(id -u):$$(id -g)" || \
	  echo "warning: .env has UID:GID $(UID):$(GID) but you are $$(id -u):$$(id -g); files in results/ will not be yours" >&2

# created here so docker doesn't create a missing bind mount source as root
results-dir:
	@mkdir -p $(RESULTS)

image: host-env
	docker build --target dev $(BUILD_ARGS) -t crdtsim-dev:$(GO_VERSION) .
	docker build --target runtime $(BUILD_ARGS) --build-arg VCS_REF=$(VCS_REF) \
	  -t crdtsim:$(VCS_REF) -t crdtsim:latest .
	$(call image-size,crdtsim:$(VCS_REF),$(IMAGE_MAX_BYTES),20 MiB)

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

# other containers would compete for the cpu and skew the benchmarks
bench: host-env results-dir
	@test -z "$$(docker ps -q)" || { echo "stop all running containers before make bench" >&2; exit 1; }
	$(COMPOSE) --profile bench run --rm bench

report: host-env results-dir
	$(COMPOSE) run --rm sim report -in results/final -html results/report.html -png results/fig

view: host-env
	$(COMPOSE) --profile view up report-view

# every step runs from the absolute project dir: on a wsl drvfs mount the
# shell of a long run can lose its cwd, and git then left commit and image
# id empty in meta.json
exp-final: host-env
	@test -z "$$(git status --porcelain)" || { echo "exp-final refuses to run on a dirty git tree" >&2; exit 1; }
	$(MAKE) -C "$(CURDIR)" --no-print-directory image
	$(MAKE) -C "$(CURDIR)" --no-print-directory verify exp-all bench RESULTS=results/final
	cd "$(CURDIR)" && for e in e0 $(EXPERIMENTS) e6; do cp experiments/$$e.yaml results/final/$$e/; done
	$(MAKE) -C "$(CURDIR)" --no-print-directory -s meta VCS_REF=$(VCS_REF) > "$(CURDIR)/results/final/meta.json"
	@grep -Eq '"commit": "[0-9a-f]{40}"' "$(CURDIR)/results/final/meta.json" && \
	  grep -Eq '"image_id": "sha256:[0-9a-f]{64}"' "$(CURDIR)/results/final/meta.json" || \
	  { echo "results/final/meta.json lacks the commit or the image ID" >&2; exit 1; }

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

test-integration: export POSTGRES_VERSION := $(shell sed -n 's/^POSTGRES_VERSION=//p' deploy/.env.example)
test-integration: host-env
	@trap '$(COMPOSE) --profile integration rm -sfv testdb >/dev/null 2>&1' EXIT; \
	$(COMPOSE) --profile integration run --rm test-integration

deploy-env:
	@test -f "$(DEPLOY_ENV)" || { echo "missing $(DEPLOY_ENV): run cp deploy/.env.example deploy/.env and set DOMAIN and ACME_EMAIL" >&2; exit 2; }

# world-readable since the server runs as distroless nonroot and compose
# mounts secrets with the host mode, the 700 dir keeps other users out.
# never replaced: the db keeps the password of its first start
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
	$(call image-size,crdtserver:$(VCS_REF),$(SERVER_IMAGE_MAX_BYTES),30 MiB)

deploy-up: deploy-env
	@test -f deploy/secrets/db_password || { echo "missing deploy/secrets/db_password: run make deploy-secret" >&2; exit 2; }
	$(DEPLOY_COMPOSE) up -d --wait

deploy-down: deploy-env
	$(DEPLOY_COMPOSE) down

deploy-ps: deploy-env
	$(DEPLOY_COMPOSE) ps

deploy-logs: deploy-env
	$(DEPLOY_COMPOSE) logs -f --tail=200 $(SERVICE)

# the password goes through a shell variable and printf, so it never shows
# up in argv or the environment
deploy-admin: deploy-env
	@test -n "$(LOGIN)" || { echo "usage: make deploy-admin LOGIN=<login>" >&2; exit 2; }
	@read -rs -p "Password for $(LOGIN): " pw; echo >&2; \
	read -rs -p "Repeat the password: " pw2; echo >&2; \
	test "$$pw" = "$$pw2" || { echo "the passwords differ" >&2; exit 2; }; \
	printf '%s\n' "$$pw" | $(DEPLOY_COMPOSE) exec -T server /crdtserver admin create -login '$(LOGIN)' -admin

# keeps the newest crdt-*.dump files, pre-restore dumps are never deleted
deploy-backup: deploy-env
	@f="$(BACKUP_DIR)/crdt-$$(date -u +%Y%m%dT%H%M%SZ).dump"; $(dump)
	@ls -1 "$(BACKUP_DIR)"/crdt-*.dump | sort -r | tail -n +$$(($(BACKUP_KEEP) + 1)) | xargs -r rm -f --

# a failed rotate-epochs leaves the server stopped: with the old epochs a
# client at the restored position would get an empty update and keep edits
# the server lost
deploy-restore: deploy-env
	@test -n "$(F)" || { echo "usage: make deploy-restore F=$(BACKUP_DIR)/<file>.dump" >&2; exit 2; }
	@test -f "$(F)" && test -r "$(F)" || { echo "$(F) is not a readable file" >&2; exit 2; }
	@$(DEPLOY_COMPOSE) exec -T db pg_restore --list < "$(F)" > /dev/null || \
	  { echo "pg_restore cannot read $(F); nothing changed" >&2; exit 1; }
	@f="$(BACKUP_DIR)/pre-restore-$$(date -u +%Y%m%dT%H%M%SZ).dump"; $(dump)
	$(DEPLOY_COMPOSE) stop server
	@echo "restoring $(F)"; \
	$(DEPLOY_COMPOSE) exec -T db sh -ec '$(RESTORE_SH)' < "$(F)" || { \
	  echo "the restore failed and changed nothing; starting the server again" >&2; \
	  $(DEPLOY_COMPOSE) up -d --wait server; exit 1; }
	@$(DEPLOY_COMPOSE) run --rm --no-deps server rotate-epochs || { \
	  echo "rotate-epochs failed; the server stays stopped. Finish with:" >&2; \
	  echo "  $(DEPLOY_COMPOSE) run --rm --no-deps server rotate-epochs" >&2; \
	  echo "  $(DEPLOY_COMPOSE) up -d --wait server" >&2; exit 1; }
	$(DEPLOY_COMPOSE) up -d --wait server

# a pinned VCS_REF would keep the old image. image and start run in a new
# make, which reads the pulled makefile
deploy-update: deploy-env
	@ref=$$(sed -n 's/^VCS_REF=//p' "$(DEPLOY_ENV)" | tail -n 1); \
	test -z "$$ref" || { echo "$(DEPLOY_ENV) pins VCS_REF=$$ref, so the stack would keep that image; empty it first" >&2; exit 2; }
	@if [ -n "$$($(DEPLOY_COMPOSE) ps -q --status running db)" ]; then \
	  $(MAKE) -C "$(CURDIR)" --no-print-directory deploy-backup; \
	else echo "db is not running: no backup before the update"; fi
	git pull --ff-only
	$(MAKE) -C "$(CURDIR)" --no-print-directory deploy-image deploy-up

# own project, dir and image tag and no published port, so it can run on a
# server host next to the real stack. cd to the absolute dir first, see
# exp-final
deploy-smoke: host-env
	docker build --target dev $(BUILD_ARGS) -t crdtsim-dev:$(GO_VERSION) .
	docker build --target server-runtime $(BUILD_ARGS) --build-arg VCS_REF=$(VCS_REF) -t crdtserver:$(VCS_REF) .
	$(call image-size,crdtserver:$(VCS_REF),$(SERVER_IMAGE_MAX_BYTES),30 MiB)
	@dir=$$(mktemp -d); env="$$dir/.env"; \
	smoke() { cd "$(CURDIR)"; $(COMPOSE) $(SMOKE_FILES) --env-file "$$env" "$$@"; }; \
	sub() { cd "$(CURDIR)"; $(MAKE) --no-print-directory DEPLOY_ENV="$$env" DEPLOY_FILES="$(SMOKE_FILES)" BACKUP_DIR="$$dir/backups" "$$@"; }; \
	phase() { cd "$(CURDIR)"; echo "deploy-smoke: $$1"; SMOKE_DIR="$$dir" SMOKE_CADDY="$$caddy" SMOKE_TEST="$$1" $(COMPOSE) --profile smoke run --rm smoke; }; \
	cleanup() { status=$$?; \
	  if [ $$status -ne 0 ]; then echo "deploy-smoke failed; the last server logs:" >&2; smoke logs --no-color --tail=100 server >&2 || true; fi; \
	  smoke down -v --remove-orphans > /dev/null 2>&1 || echo "could not remove the crdtlist-smoke stack" >&2; \
	  rm -rf "$$dir"; exit $$status; }; \
	trap cleanup EXIT; \
	printf '%s\n' DOMAIN=localhost ACME_EMAIL=smoke@example.org \
	  "$$(grep -E '^(POSTGRES|CADDY)_VERSION=' deploy/.env.example)" VCS_REF=$(VCS_REF) "SMOKE_DIR=$$dir" > "$$env"; \
	head -c 32 /dev/urandom | base64 > "$$dir/db_password"; chmod 644 "$$dir/db_password"; \
	head -c 24 /dev/urandom | base64 | tr -d '/+=' > "$$dir/admin_password"; \
	smoke up -d --wait; \
	smoke exec -T server /crdtserver admin create -login smoke -admin < "$$dir/admin_password"; \
	for i in $$(seq 30); do \
	  smoke cp caddy:/data/caddy/pki/authorities/local/root.crt "$$dir/root.crt" > /dev/null 2>&1 && break; sleep 1; \
	done; \
	test -s "$$dir/root.crt" || { echo "Caddy has no local root certificate" >&2; exit 1; }; \
	caddy=$$(smoke ps -q caddy); \
	phase TestSmokeSync; \
	smoke restart server; smoke up -d --wait server; \
	phase TestSmokeRestarted; \
	sub deploy-backup; \
	backup=$$(ls -1 "$$dir"/backups/crdt-*.dump | tail -n 1); \
	phase TestSmokeAfterBackup; \
	sub deploy-restore F="$$backup"; \
	phase TestSmokeRestored; \
	echo "deploy-smoke passed"

in-env:
	@test -n "$${CRDTSIM_CONTAINER:-}" || { echo "in-* targets run only inside crdtsim-dev; use make check, test or bench" >&2; exit 2; }

in-check: in-env
	@unformatted=$$(gofmt -l .); \
	if [ -n "$$unformatted" ]; then echo "gofmt -l reports:" >&2; echo "$$unformatted" >&2; exit 1; fi
	go vet ./...
	staticcheck ./...
	go vet -tags integration,smoke ./server/...
	staticcheck -tags integration,smoke ./server/...
	GOOS=js GOARCH=wasm go build ./crdt/... ./repl/hub ./cmd/listwasm
	GOOS=js GOARCH=wasm go vet ./cmd/listwasm
	GOOS=js GOARCH=wasm staticcheck ./cmd/listwasm

in-test: in-env
	go test -short ./...

in-web: in-env
	GOOS=js GOARCH=wasm go build -trimpath -ldflags "-s -w" -o web/static/app.wasm ./cmd/listwasm
	cp "$$(go env GOROOT)/lib/wasm/wasm_exec.js" web/static/wasm_exec.js
	@size=$$(wc -c < web/static/app.wasm); \
	echo "web/static/app.wasm is $$size bytes (limit $(WASM_MAX_BYTES))"; \
	test "$$size" -le $(WASM_MAX_BYTES) || { echo "app.wasm exceeds 4 MiB" >&2; exit 1; }

# -count=1, the stack changes between runs
in-smoke: in-env
	@test -n "$${SMOKE_DIR:-}" && test -n "$${SMOKE_TEST:-}" || { echo "SMOKE_DIR or SMOKE_TEST is not set; use make deploy-smoke" >&2; exit 2; }
	go test -count=1 -tags smoke -run '^$(SMOKE_TEST)$$' ./server/smoke

# -count=1: the cache can't see the database
in-test-integration: in-env
	@test -n "$${TEST_DATABASE_URL:-}" || { echo "TEST_DATABASE_URL is not set; use make test-integration" >&2; exit 2; }
	go test -count=1 -tags integration ./server/...

in-bench: in-env
	mkdir -p $(RESULTS)/e6
	go test -run='^$$' -bench=. -benchmem -count=$(BENCH_COUNT) -cpu=1 ./crdt/... ./baseline/... | tee $(RESULTS)/e6/bench.txt
	go run ./cmd/crdtsim benchcsv -in $(RESULTS)/e6/bench.txt -out $(RESULTS)/e6/bench.csv
	benchstat $(RESULTS)/e6/bench.txt > $(RESULTS)/e6/benchstat.txt
	seq 1 $(BENCH_COUNT) > $(RESULTS)/e6/seeds.txt
