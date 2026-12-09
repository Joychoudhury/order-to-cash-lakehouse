.PHONY: setup up down connector status generate generate-hostile bronze silver gold test test-spark lint clean

PY ?= .venv/bin/python
CHAOS ?= mild
DURATION ?= 300

setup:            ## create venv and install everything
	python3.11 -m venv .venv
	$(PY) -m pip install -U pip
	$(PY) -m pip install -e ".[spark,dbt,dev]"
	cd dbt && ../.venv/bin/dbt deps

up:               ## start Postgres, Redpanda, Debezium, console
	docker compose up -d --wait

down:             ## stop the stack (keeps data); use `make clean` to wipe
	docker compose down

connector:        ## register the Debezium Postgres connector
	curl -sf -X POST -H "Content-Type: application/json" \
	  --data @infra/connect/shop-postgres-cdc.json http://localhost:8083/connectors | python3 -m json.tool

status:           ## connector health
	curl -s http://localhost:8083/connectors/shop-postgres-cdc/status | python3 -m json.tool

generate:         ## first run: make generate ARGS=--seed-data
	$(PY) -m generator.main --chaos $(CHAOS) --duration $(DURATION) $(ARGS)

generate-hostile:
	$(MAKE) generate CHAOS=hostile

bronze:
	$(PY) -m pipelines.bronze_ingest --once

silver:
	$(PY) -m pipelines.silver_jobs --once

gold:
	cd dbt && ../.venv/bin/dbt build --profiles-dir .

test:             ## fast tests (no Spark)
	$(PY) -m pytest tests/unit

test-spark:       ## needs Java 17
	$(PY) -m pytest tests/spark

lint:            ## run `ruff format .` once to auto-format
	$(PY) -m ruff check .

clean:            ## wipe containers, volumes and the local lake
	docker compose down -v
	rm -rf data dbt/target dbt/logs spark-warehouse metastore_db
