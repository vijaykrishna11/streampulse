.PHONY: setup up down capture benchmark report test lint

PYTHON := .venv/bin/python
JAR_URL := https://repo1.maven.org/maven2/org/apache/flink/flink-sql-connector-kafka/3.3.0-1.20/flink-sql-connector-kafka-3.3.0-1.20.jar
JAR_PATH := docker/jars/flink-sql-connector-kafka-3.3.0-1.20.jar

setup:
	mkdir -p docker/jars
	test -f $(JAR_PATH) || curl -sSL $(JAR_URL) -o $(JAR_PATH)
	uv venv .venv --python 3.12
	uv pip install --python $(PYTHON) -e ".[dev]"

up:
	docker compose -f docker/docker-compose.yml up -d --wait

down:
	docker compose -f docker/docker-compose.yml down -v

capture:
	$(PYTHON) -m streampulse.cli capture

benchmark:
	$(PYTHON) -m streampulse.cli benchmark

report:
	$(PYTHON) -m streampulse.cli report

test:
	$(PYTHON) -m pytest -v

lint:
	$(PYTHON) -m ruff check src tests
