.PHONY: setup generate build export-gold audit bq-plan run-local test lint clean

PYTHON ?= python3

setup:
	$(PYTHON) -m pip install -e ".[dev]"

generate:
	$(PYTHON) -m src.cli generate

build:
	$(PYTHON) -m src.cli build

export-gold:
	$(PYTHON) -m src.cli export-gold

audit:
	$(PYTHON) -m src.cli audit

bq-plan:
	$(PYTHON) -m src.cli bq-plan

run-local:
	$(PYTHON) -m src.cli run-all

test:
	$(PYTHON) -m pytest tests -q

lint:
	ruff check src tests

clean:
	rm -rf data/bronze/*.csv data/bronze/*.parquet data/gold/*.csv data/gold/*.parquet data/gold/manifest.json data/warehouse/*.db .pytest_cache .ruff_cache
