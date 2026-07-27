PYTHON ?= python

BENCHMARK_RESULT ?= benchmarks/results/m1-arm64-8x256.json

.PHONY: install format lint typecheck test check audit demo benchmark \
	benchmark-save docker-test compose-demo compose-clean clean distclean

install:
	$(PYTHON) -m pip install -e ".[dev]"

format:
	$(PYTHON) -m ruff format .
	$(PYTHON) -m ruff check . --fix

lint:
	$(PYTHON) -m ruff check .

typecheck:
	$(PYTHON) -m mypy src

test:
	$(PYTHON) -m pytest

check: lint typecheck test

audit:
	$(PYTHON) -m pip_audit --skip-editable

demo:
	iq-demo --frames 200 --rate 300 --event-every 20

benchmark:
	iq-benchmark --frames 2000 --channels 8 --samples 256

benchmark-save:
	mkdir -p $(dir $(BENCHMARK_RESULT))
	iq-benchmark \
		--frames 2000 \
		--channels 8 \
		--samples 256 \
		--output $(BENCHMARK_RESULT)

docker-test:
	docker build \
		--target test \
		--tag streaming-iq-dsp-demo:test \
		.

compose-demo:
	./scripts/compose_smoke.sh

compose-clean:
	docker compose down --volumes --remove-orphans

clean:
	rm -rf .local .mypy_cache .pytest_cache .ruff_cache \
		.hypothesis build dist htmlcov test-results
	find . -type d -name __pycache__ -prune -exec rm -rf {} +
	find . -type f \( -name '*.pyc' -o -name '*.pyo' \) -delete
	rm -f .coverage coverage.xml junit.xml \
		demo.db demo.db-shm demo.db-wal

distclean: clean
	rm -rf .venv