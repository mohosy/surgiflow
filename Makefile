SHELL := /bin/bash
PROJECT := surgiflow
COMPOSE := docker compose

.PHONY: bootstrap up down seed test demo launch logs ps fmt

bootstrap:
	$(COMPOSE) build

up:
	$(COMPOSE) up -d redpanda postgres flink-jobmanager flink-taskmanager api-python alert-java prometheus grafana
	$(COMPOSE) up -d telemetry-sim
	$(COMPOSE) up -d flink-submit

down:
	$(COMPOSE) down -v

seed:
	$(COMPOSE) run --rm telemetry-sim --bootstrap-servers redpanda:9092 --mode seed --count 1000 --interval 0

test:
	python3 -m pip install --quiet -r requirements-dev.txt
	python3 -m pip install --quiet -r services/api-python/requirements.txt
	PYTHONPATH=services/api-python python3 -m pytest -q tests services/api-python/tests

demo: bootstrap up
	@echo "Waiting for pipeline warmup..."
	@sleep 20
	@$(MAKE) seed
	@bash scripts/smoke.sh

launch: demo
	@echo ""
	@echo "SurgiFlow demo console:"
	@echo "  http://localhost:8001/demo"
	@if command -v open >/dev/null 2>&1; then \
		open http://localhost:8001/demo; \
	fi

logs:
	$(COMPOSE) logs -f --tail=150

ps:
	$(COMPOSE) ps
