# Tripwire — run `make help` for targets.
SHELL := /bin/bash
COMPOSE := docker compose
# Behind a TLS-intercepting proxy: make up EXTRA_CA_CERT=/path/to/ca.crt
EXTRA_CA_CERT ?=

.PHONY: help env certs build up down clean ps logs check lint fmt test test-integration verify backfill batch-profile attack traffic dashboards train loadtest bench-feast retrain replay chaos chaos-off embeddings demo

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

train: ## Train, pick thresholds, evaluate, register (PROMOTE=1 makes it champion, EMBEDDINGS=1 adds sequence features)
	$(COMPOSE) run --rm --no-deps -v ./models:/app/models init \
	  python -m tripwire.training.train $(if $(PROMOTE),--promote,) $(if $(EMBEDDINGS),--embeddings,)

bench-feast: ## D4: Feast online fetch latency with/without ODFVs -> results/phase3-feast-bench.json
	$(COMPOSE) run --rm --no-deps -v ./scripts:/app/scripts -v ./results:/app/results init \
	  python scripts/bench_online.py

embeddings: ## Phase 6: train the GRU on the host (torch CPU), write offline rows, seed online, restart the pusher
	$(COMPOSE) stop embedding-pusher
	TRIPWIRE__REDIS__HOST=localhost uv run --group torch --env-file .env \
	  python -m tripwire.embeddings.train $(if $(EPOCHS),--epochs $(EPOCHS),)
	$(COMPOSE) up -d embedding-pusher

retrain: ## Ask the retrainer to retrain now (skips the drift + label wait) [UNTIL=ISO end of live window]
	curl -s -XPOST localhost:8003/retrain -H 'content-type: application/json' \
	  -d '{"live_until": $(if $(UNTIL),"$(UNTIL)",null)}'; echo

replay: ## Backtest: make replay FROM=2026-12-18T06:00:00Z [MINUTES=10] [MODEL=m...]
	$(COMPOSE) run --rm --no-deps -v ./models:/app/models init \
	  python -m tripwire.replay.replay --from $(FROM) --minutes $(or $(MINUTES),10) \
	  $(if $(MODEL),--model $(MODEL),)

chaos: ## Chaos run: scorer via the Redis latency proxy, then latency + processor pause
	SCORER_FEAST_REDIS=redis-chaos:6380 $(COMPOSE) --profile chaos up -d --wait redis-chaos scorer
	uv run --env-file .env python scripts/chaos.py
	$(MAKE) chaos-off

chaos-off: ## Scorer back on Redis directly; stop the proxy
	$(COMPOSE) up -d --wait scorer
	$(COMPOSE) --profile chaos stop redis-chaos

loadtest: ## Scoring latency per stage at 200/500/1000 TPS -> results/phase3-loadtest.json
	TRIPWIRE__GRAFANA__URL=http://localhost:3000 uv run --env-file .env \
	  python scripts/loadtest.py $(or $(LEVELS),200 500 1000)

attack: ## Launch an attack: make attack TYPE=card_testing [DURATION=60]
	@curl -s -X POST localhost:8001/attacks/$(TYPE) -H 'content-type: application/json' \
	  -d '{$(if $(DURATION),"duration_s": $(DURATION),)}' | python3 -m json.tool

traffic: ## Set normal traffic rate: make traffic TPS=500
	@curl -s -X POST localhost:8001/traffic -H 'content-type: application/json' -d '{"tps": $(TPS)}'

dashboards: ## Regenerate provisioned dashboard JSON from scripts/build_dashboards.py
	uv run python scripts/build_dashboards.py

demo: ## The 10-minute storyline: normal -> card testing -> adaptive evades -> drift -> retrain -> recovery
	TRIPWIRE__KAFKA__BOOTSTRAP=localhost:9094 TRIPWIRE__REDIS__HOST=localhost \
	TRIPWIRE__POSTGRES__HOST=localhost TRIPWIRE__GRAFANA__URL=http://localhost:3000 \
	uv run --env-file .env python scripts/demo.py
