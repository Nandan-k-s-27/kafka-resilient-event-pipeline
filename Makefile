.PHONY: schema-check schema-register chaos chaos-live benchmark dlq-inspect freshness test docker-up docker-observability docker-down

ifeq ($(OS),Windows_NT)
	PYTHON := .venv/Scripts/python.exe
else
	PYTHON := $(shell if [ -x .venv/bin/python ]; then echo .venv/bin/python; else echo python3; fi)
endif

schema-check:
	$(PYTHON) scripts/check_schema_compatibility.py --baseline schemas/order_event_v1.avsc --candidate schemas/order_event_v2_compatible.avsc --compatibility BACKWARD
	$(PYTHON) scripts/check_schema_compatibility.py --baseline-ref origin/main --baseline schemas/order_event_v1.avsc --baseline schemas/order_event_v2_compatible.avsc --candidate schemas/order_event_v2_compatible.avsc --compatibility BACKWARD_TRANSITIVE

schema-register:
	$(PYTHON) scripts/register_schemas.py --registry-url http://127.0.0.1:8081 --subject orders.events.v1-value --schema schemas/order_event_v1.avsc

chaos:
	$(PYTHON) scripts/run_chaos_suite.py --write-log

# Needs the live cluster: make docker-up. One at a time, because drills break shared services.
chaos-live:
	$(PYTHON) -m chaos.drill_1_kill_sinks
	$(PYTHON) -m chaos.drill_2_lose_broker
	$(PYTHON) -m chaos.drill_3_destination_down
	$(PYTHON) -m chaos.drill_4_poison_event
	$(PYTHON) -m chaos.drill_5_replay_dlq
	$(PYTHON) -m chaos.drill_6_registry_down
	$(PYTHON) -m chaos.report

benchmark:
	$(PYTHON) -m chaos.benchmark
	$(PYTHON) -m chaos.report

dlq-inspect:
	$(PYTHON) src/cli/dlq_replay.py inspect --broker-dir .local_broker/chaos_runs/chaos3_malformed_dlq/broker --db-path .local_broker/chaos_runs/chaos3_malformed_dlq/events_sink.db

freshness:
	$(PYTHON) src/monitoring/freshness_check.py --broker-dir .local_broker/chaos_runs/chaos4_10x_burst/broker --db-path .local_broker/chaos_runs/chaos4_10x_burst/events_sink.db

test:
	$(PYTHON) -m pytest

docker-up:
	docker compose up -d

docker-observability:
	docker compose --profile observability up -d

docker-down:
	docker compose --profile app --profile registry --profile observability down -v
