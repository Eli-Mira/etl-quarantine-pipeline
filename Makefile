PYTHON ?= .venv/bin/python
PYTEST ?= $(PYTHON) -m pytest
RUFF ?= $(PYTHON) -m ruff

.PHONY: install test lint demo run clean

install:
	python3 -m venv .venv
	$(PYTHON) -m pip install --upgrade pip
	$(PYTHON) -m pip install -e ".[dev]"

test:
	$(PYTEST) -q

lint:
	$(RUFF) check .

demo:
	bash scripts/demo.sh

run:
	$(PYTHON) -m pipeline run --source $(or $(SOURCE),orders_csv) --input $(or $(INPUT),data/fixtures/orders.csv)

clean:
	rm -rf .pytest_cache .ruff_cache artifacts data/demo.duckdb data/demo.duckdb.wal
