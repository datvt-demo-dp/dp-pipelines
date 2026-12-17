# Developer entry points. Everything CI does, you can do here first.
SHELL := /bin/bash
.DEFAULT_GOAL := help

COMPOSE := docker compose -f compose/docker-compose.yml
VENV    := .venv
DAGVENV := .venv-dags
PY      := $(VENV)/bin/python
APPDB_DSN ?= postgresql://postgres:postgres@localhost:55432/appdb

.PHONY: help
help: ## Show this help
	@grep -hE '^[a-zA-Z0-9_-]+:.*?## ' $(MAKEFILE_LIST) \
		| awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-22s\033[0m %s\n", $$1, $$2}'

# --- environments ----------------------------------------------------------
$(VENV): pyproject.toml
	uv venv -p 3.12 $(VENV)
	uv sync --all-extras --group dev
	@touch $(VENV)

.PHONY: install
install: $(VENV) ## Create the development virtualenv

$(DAGVENV): pyproject.toml
	uv venv -p 3.12 $(DAGVENV)
	VIRTUAL_ENV=$(PWD)/$(DAGVENV) uv pip install --group dags requests pydantic pydantic-settings
	VIRTUAL_ENV=$(PWD)/$(DAGVENV) uv pip install --no-deps -e .
	@touch $(DAGVENV)

.PHONY: dags-venv
dags-venv: $(DAGVENV) ## Create the Airflow virtualenv used to check the DAGs
	@echo "Airflow lives in its own virtualenv: when dlt and Airflow share one,"
	@echo "dlt resolves its configuration through Airflow's Variable store."

# --- quality ---------------------------------------------------------------
.PHONY: lint
lint: $(VENV) ## Ruff and mypy
	$(VENV)/bin/ruff check .
	$(VENV)/bin/ruff format --check .
	$(VENV)/bin/mypy src

.PHONY: format
format: $(VENV) ## Apply Ruff formatting and import order
	$(VENV)/bin/ruff check --fix .
	$(VENV)/bin/ruff format .

.PHONY: test
test: $(VENV) ## Unit tests and the tests that need nothing external
	$(PY) -m pytest -m "not integration" -q

.PHONY: test-integration
test-integration: $(VENV) ## Every test, including CDC against a live Postgres
	APPDB_DSN="$(APPDB_DSN)" $(PY) -m pytest -q

.PHONY: check-dags
check-dags: $(DAGVENV) ## Fail if any DAG cannot be imported
	$(DAGVENV)/bin/python scripts/check_dags.py

.PHONY: check
check: lint test check-dags ## Everything CI runs, bar the integration tests

# --- local stack -----------------------------------------------------------
.PHONY: up
up: ## Build and start the local stack (Postgres, Floci, simulators, Airflow, Metabase)
	$(COMPOSE) pull --quiet --ignore-buildable
	$(COMPOSE) up -d --build
	@echo
	@echo "  Airflow   http://localhost:$${AIRFLOW_PORT:-8081}"
	@echo "  Metabase  http://localhost:$${METABASE_PORT:-3000}"
	@echo "  Ads API   http://localhost:$${ADS_API_PORT:-8000}/docs"
	@echo "  Floci     http://localhost:$${FLOCI_PORT:-4566}/_floci/ui"
	@echo "  Postgres  $(APPDB_DSN)"

.PHONY: down
down: ## Stop the local stack
	$(COMPOSE) down

.PHONY: clean
clean: ## Stop the local stack and delete its volumes
	$(COMPOSE) down -v
	rm -rf .local .pytest_cache .ruff_cache .mypy_cache

.PHONY: logs
logs: ## Follow the local stack's logs
	$(COMPOSE) logs -f

.PHONY: ps
ps: ## Show the local stack's containers
	$(COMPOSE) ps

# --- running the pipelines by hand ------------------------------------------
.PHONY: ingest-app-db
ingest-app-db: $(VENV) ## Run the CDC pipeline against the local stack, into DuckDB
	DP_ENVIRONMENT=local DP_DESTINATION=duckdb DP_APPDB_DSN="$(APPDB_DSN)" \
		$(VENV)/bin/dataplatform ingest-app-db -v

.PHONY: ingest-ads
ingest-ads: $(VENV) ## Run the advertising pipeline against the local stack, into DuckDB
	DP_ENVIRONMENT=local DP_DESTINATION=duckdb \
		DP_ADS_API_BASE_URL=http://localhost:$${ADS_API_PORT:-8000} \
		DP_ADS_API_KEY=$${ADS_API_KEY:-local-dev-key} \
		$(VENV)/bin/dataplatform ingest-ads -v

.PHONY: landing
landing: $(VENV) ## Show what is in the local DuckDB landing zone
	$(PY) scripts/show_landing.py

.PHONY: evolve-schema
evolve-schema: ## Add a column to the source database, to demo schema evolution
	@# The seeder lives in vuthanhdatt/data-platform-simulators; the next
	@# `make ingest-app-db` adopts the column without any change here, which is
	@# the whole demonstration.
	docker compose -f compose/docker-compose.yml run --rm --no-deps \
		-e APPDB_DSN=postgresql://postgres:postgres@postgres:5432/appdb \
		appdb-seeder add-column --table users --column marketing_opt_in --type text

.PHONY: seed
seed: ## Generate one more round of source activity by hand
	docker compose -f compose/docker-compose.yml run --rm --no-deps \
		-e APPDB_DSN=postgresql://postgres:postgres@postgres:5432/appdb \
		appdb-seeder run --rounds 1 --signups 40
