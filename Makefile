# Tripwire — run `make help` for targets.
SHELL := /bin/bash
COMPOSE := docker compose
# Behind a TLS-intercepting proxy: make up EXTRA_CA_CERT=/path/to/ca.crt
EXTRA_CA_CERT ?=

.PHONY: help env certs build up down clean ps logs check lint fmt test test-integration verify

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
	@echo "Grafana http://localhost:3000  Prometheus http://localhost:9090"

down: ## Stop the stack (keeps volumes)
	$(COMPOSE) down

clean: ## Stop the stack and delete volumes
	$(COMPOSE) down -v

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
	uv run --env-file .env pytest -m integration -v

verify: up test-integration ## Bring the stack up and run the integration checks
