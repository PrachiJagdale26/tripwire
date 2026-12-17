# Tripwire — run `make help` for targets.
SHELL := /bin/bash
COMPOSE := docker compose
# Behind a TLS-intercepting proxy: make up EXTRA_CA_CERT=/path/to/ca.crt
EXTRA_CA_CERT ?=

.PHONY: help env certs build up down clean ps logs check lint fmt test test-integration verify backfill batch-profile attack traffic dashboards

help: ## List targets
	@grep -E '^[a-z-]+:.*## ' $(MAKEFILE_LIST) | awk -F':.*## ' '{printf "  %-18s %s\n", $$1, $$2}'

env: ## Create .env from .env.example if missing
	@test -f .env || (cp .env.example .env && echo "created .env from .env.example — change the passwords")

certs:
	@if [ -n "$(EXTRA_CA_CERT)" ]; then cp "$(EXTRA_CA_CERT)" docker/certs/extra-ca.crt; fi

build: env certs ## Build the shared Python image
	$(COMPOSE) build

up: build ## Start the stack and wait until every service is healthy
	$(COMPOSE) up -d --wait
	@curl -sf -X POST localhost:9090/-/reload || echo "prometheus reload failed"
	@echo "Grafana http://localhost:3000  Prometheus http://localhost:9090"

down: ## Stop the stack (keeps volumes)
	$(COMPOSE) down

clean: ## Stop the stack, delete volumes and generated data (full reset)
	$(COMPOSE) down -v
	find data -mindepth 1 ! -name .gitkeep -delete

ps: ## Show service status
	$(COMPOSE) ps

logs: ## Follow logs (S=service to filter)
	$(COMPOSE) logs -f $(S)

lint: ## ruff lint + format check
	uv run ruff check .
	uv run ruff format --check .

fmt: ## Auto-format
	uv run ruff format .
	uv run ruff check --fix .

test: ## Unit tests
	uv run pytest

check: lint test ## Lint + unit tests (what CI runs)

test-integration: ## Integration tests against the running stack
	TRIPWIRE__KAFKA__BOOTSTRAP=localhost:9094 TRIPWIRE__REDIS__HOST=localhost \
	TRIPWIRE__POSTGRES__HOST=localhost TRIPWIRE__GRAFANA__URL=http://localhost:3000 \
	uv run --env-file .env pytest -m integration -v $(ARGS)

verify: up test-integration ## Bring the stack up and run the integration checks

backfill: ## Generate 30 days of history + a training window, seed online store (FORCE=1 to rebuild)
	$(COMPOSE) run --rm --no-deps init python -m tripwire.simulator.backfill $(if $(FORCE),--force,)

batch-profile: ## Recompute the 30-day card profiles from the offline store and materialise
	$(COMPOSE) run --rm --no-deps init python -m tripwire.stream.batch_profile

attack: ## Launch an attack: make attack TYPE=card_testing [DURATION=60]
	@curl -s -X POST localhost:8001/attacks/$(TYPE) -H 'content-type: application/json' \
	  -d '{$(if $(DURATION),"duration_s": $(DURATION),)}' | python3 -m json.tool

traffic: ## Set normal traffic rate: make traffic TPS=500
	@curl -s -X POST localhost:8001/traffic -H 'content-type: application/json' -d '{"tps": $(TPS)}'

dashboards: ## Regenerate provisioned dashboard JSON from scripts/build_dashboards.py
	uv run python scripts/build_dashboards.py
