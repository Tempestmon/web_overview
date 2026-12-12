HAS_DOCKER := $(shell command -v docker >/dev/null 2>&1 && echo 1)
UID        := $(shell id -u)
PODMAN_USER_SOCK := $(or $(XDG_RUNTIME_DIR),/run/user/$(UID))/podman/podman.sock

ifeq ($(HAS_DOCKER),1)
DOCKER_SOCK ?= /var/run/docker.sock
define compose_cmd
docker compose --project-directory . -f deploy/compose.yaml -f $(1) $(2)
endef
define ensure_sock
	@:
endef
else
ifeq ($(UID),0)
DOCKER_SOCK ?= $(shell [ -S /run/podman/podman.sock ] && echo /run/podman/podman.sock || echo /var/run/docker.sock)
PODMAN_EXTRA_FILES :=
define ensure_sock
	@:
endef
else
DOCKER_SOCK ?= $(PODMAN_USER_SOCK)
PODMAN_EXTRA_FILES := -f deploy/compose.rootless.yaml
define ensure_sock
	@if [ "$(DOCKER_SOCK)" = "$(PODMAN_USER_SOCK)" ] && ! curl -sf --unix-socket "$(PODMAN_USER_SOCK)" http://d/_ping >/dev/null 2>&1; then \
		mkdir -p "$$(dirname "$(PODMAN_USER_SOCK)")"; \
		rm -f "$(PODMAN_USER_SOCK)"; \
		nohup podman system service --time=0 "unix://$(PODMAN_USER_SOCK)" >/tmp/podman-service-$(UID).log 2>&1 </dev/null & \
		for _ in 1 2 3 4 5 6 7 8 9 10; do \
			[ -S "$(PODMAN_USER_SOCK)" ] && break; \
			sleep 0.5; \
		done; \
		[ -S "$(PODMAN_USER_SOCK)" ] || { echo "failed to start podman.sock (see /tmp/podman-service-$(UID).log)" >&2; exit 1; }; \
	fi
endef
endif
PODMAN_ENV := PODMAN_COMPOSE_DOCKER_COMPOSE_COMPAT=true DOCKER_SOCK="$(DOCKER_SOCK)"
define compose_cmd
$(PODMAN_ENV) podman-compose -f - -f $(1) $(PODMAN_EXTRA_FILES) $(2) < deploy/compose.yaml
endef
endif

.PHONY: up down restart rebuild logs ps build test smoke web fmt lint dashboards prod-up prod-down

up: ## build images and start the whole stack locally
	$(ensure_sock)
	$(call compose_cmd,deploy/compose.dev.yaml,up -d --build)

down: ## stop and remove containers (keeps images)
	$(call compose_cmd,deploy/compose.dev.yaml,down --remove-orphans)

restart: down up

rebuild: ## stop the stack first: a release build next to a running stack swaps a 4 GB VM to death
	$(call compose_cmd,deploy/compose.dev.yaml,down --remove-orphans)
	$(call compose_cmd,deploy/compose.dev.yaml,build)
	$(ensure_sock)
	$(call compose_cmd,deploy/compose.dev.yaml,up -d)

logs:
	$(call compose_cmd,deploy/compose.dev.yaml,logs -f --tail=100 $(S))

ps:
	$(call compose_cmd,deploy/compose.dev.yaml,ps)

build:
	$(call compose_cmd,deploy/compose.dev.yaml,build)

test: ## unit tests
	cargo test --workspace

smoke: ## integration tests against a running stack (BASE_URL, ADMIN_TOKEN)
	cargo test -p smoke -- --ignored --test-threads=1 --nocapture

web:
	cd web && npm ci && npm run check && npm test && npm run build

fmt:
	cargo fmt --all

lint:
	cargo clippy --workspace --all-targets -- -D warnings

dashboards:
	python3 deploy/grafana/gen_dashboards.py

prod-up:
	$(call compose_cmd,deploy/compose.prod.yaml,up -d --build)

prod-down:
	$(call compose_cmd,deploy/compose.prod.yaml,down --remove-orphans)
